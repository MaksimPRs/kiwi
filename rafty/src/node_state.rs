use crate::cluster::{ClusterConfiguration, ConfigChange};
use crate::job::runtime::NodeRuntime;
use crate::log::{AppendOutcome, CommandLog, LogError, LogSnapshot};
use crate::node_state::states::{Candidate, Follower, Leader, StateOption};
use crate::remote_node::{ClusterClient, ClusterClientError, ResponseTermObserver};
use crate::storage::{Storage, StorageError};
use crate::transport::model::command::Command;
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::membership::{
    ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse,
};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Metadata, NodeAware, Term};
use futures::future::BoxFuture;
use log::warn;
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;

#[derive(Debug, Default, Clone, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeId(Arc<str>);

impl NodeId {
    pub fn new(value: &str) -> Self {
        NodeId(Arc::from(value))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_ref()
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl std::str::FromStr for NodeId {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Ok(Self::new(value))
    }
}

pub mod states {
    use crate::node_state::NodeId;
    use crate::transport::model::Term;
    use std::fmt::Debug;

    pub(crate) trait StateOption: Debug + Clone + Send + Sync + 'static {}

    #[derive(Debug, Clone, Default)]
    pub struct Follower {
        pub(super) leader_id: Option<NodeId>,
    }

    impl Follower {
        pub(super) fn new(leader_id: NodeId) -> Self {
            Self {
                leader_id: Some(leader_id),
            }
        }
    }
    impl StateOption for Follower {}

    #[derive(Debug, Clone)]
    pub struct Candidate;
    impl StateOption for Candidate {}

    #[derive(Debug, Clone)]
    pub struct Leader {
        /// The term this leader won its election in. Entries and messages it
        /// originates must carry this term, never a term learned later from
        /// another node while the supervisor is still transitioning the role.
        pub(super) elected_term: Term,
    }
    impl StateOption for Leader {}
}

/// A failure in a node state operation.
#[derive(Debug, Error)]
pub enum NodeStateError {
    #[error("node [{candidate_id}] not found")]
    UnknownCandidate { candidate_id: NodeId },
    #[error("node's term [{local_term}] is greater than request's [{request_term}]")]
    HeartbeatTermTooLow {
        local_term: Term,
        request_term: Term,
    },
    // FIXME get rid of it
    #[error("command [{command}] is not supported")]
    UnsupportedCommand { command: &'static str },
    #[error("node [{node_id}] is not the leader")]
    NotLeader { node_id: NodeId },
    #[error("term changed from [{expected}] to [{current}] while the write was in flight")]
    TermChanged { expected: Term, current: Term },
    #[error("log entry at index [{index}] is missing")]
    MissingLogEntry { index: LogIndex },
    #[error("the leader is already a voter")]
    LeaderAlreadyVoter,
    #[error("node [{node_id}] is not a learner")]
    NotALearner { node_id: NodeId },
    #[error("the leader must step down before removing itself")]
    LeaderCannotRemoveItself,
    #[error("heartbeat request timed out")]
    HeartbeatTimedOut(#[source] tokio::time::error::Elapsed),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Cluster(#[from] ClusterClientError),
}

#[derive(Debug)]
pub enum Node {
    Follower(State<Follower>),
    Candidate(State<Candidate>),
    Leader(State<Leader>),
}

impl Node {
    /// Handles a join request in any state: the leader admits, followers redirect.
    pub async fn handle_join(
        &self,
        request: ClusterMessage<JoinRequest>,
    ) -> Result<ClusterMessage<JoinResponse>, NodeStateError> {
        match self {
            Node::Follower(state) => Ok(state.handle_join(request)),
            Node::Candidate(state) => Ok(state.handle_join(request)),
            Node::Leader(state) => state.handle_join(request).await,
        }
    }

    pub async fn apply_configuration(
        &self,
        request: &ClusterMessage<ConfigurationBroadcast>,
    ) -> ClusterMessage<ConfigurationAck> {
        match self {
            Node::Follower(state) => state.apply_configuration(request).await,
            Node::Candidate(state) => state.apply_configuration(request).await,
            Node::Leader(state) => state.apply_configuration(request).await,
        }
    }

    pub(crate) fn attach_runtime(&self, runtime: Weak<NodeRuntime>) {
        match self {
            Node::Follower(state) => state.attach_runtime(runtime),
            Node::Candidate(state) => state.attach_runtime(runtime),
            Node::Leader(state) => state.attach_runtime(runtime),
        }
    }

    /// Locks the leader-write mutex shared by every state of this node.
    ///
    /// The election countdown takes this lock before the transition lock so
    /// its no-op uses the same write path without inverting the documented
    /// `writes -> transition` lock order.
    pub(crate) async fn lock_leader_writes(&self) -> tokio::sync::MutexGuard<'_, LeaderWrite> {
        match self {
            Node::Follower(state) => state.lock_leader_writes().await,
            Node::Candidate(state) => state.lock_leader_writes().await,
            Node::Leader(state) => state.lock_leader_writes().await,
        }
    }

    pub(crate) fn node_id(&self) -> &NodeId {
        match self {
            Node::Follower(state) => state.node_id(),
            Node::Candidate(state) => state.node_id(),
            Node::Leader(state) => state.node_id(),
        }
    }

    pub(crate) fn term(&self) -> Term {
        match self {
            Node::Follower(state) => state.term(),
            Node::Candidate(state) => state.term(),
            Node::Leader(state) => state.term(),
        }
    }

    /// Takes a snapshot at `last_applied` when the applied prefix has advanced
    /// beyond the stored snapshot (and reached `threshold`, when supplied).
    pub(crate) fn take_snapshot(
        &self,
        threshold: Option<u64>,
    ) -> Result<Option<LogIndex>, NodeStateError> {
        match self {
            Node::Follower(state) => state.take_snapshot(threshold),
            Node::Candidate(state) => state.take_snapshot(threshold),
            Node::Leader(state) => state.take_snapshot(threshold),
        }
    }
}

/// Marker payload for the mutex that serializes applying and snapshots.
#[derive(Debug, Default)]
pub struct ApplySnapshot;

/// Marker payload for the mutex that serializes leader writes.
#[derive(Debug, Default)]
pub struct LeaderWrite;

#[derive(Debug, Default)]
struct RuntimeBinding {
    runtime: Option<Weak<NodeRuntime>>,
}

/// Connects states derived from one node to the runtime that owns its shared
/// `Node` handle and transition lock.
#[derive(Debug, Default)]
pub struct StateControl {
    runtime: StdMutex<RuntimeBinding>,
}

impl StateControl {
    fn bind(&self, runtime: Weak<NodeRuntime>) {
        self.runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .runtime = Some(runtime);
    }

    fn runtime(&self) -> Option<Arc<NodeRuntime>> {
        self.runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .runtime
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

#[allow(private_bounds)]
#[derive(Debug, Clone)]
pub struct State<S: StateOption> {
    node_id: NodeId,
    cluster_nodes: Arc<ClusterClient>,
    log: Arc<dyn CommandLog>,
    storage: Arc<dyn Storage>,
    term: Arc<AtomicU64>,
    /// Serializes applying committed entries with snapshot capture/installation.
    apply: Arc<StdMutex<ApplySnapshot>>,
    /// Serializes leader writes so appends cannot be replicated out of order.
    writes: Arc<AsyncMutex<LeaderWrite>>,
    /// Shared across every state derived from this node so outbound responses
    /// can reach the supervisor runtime once it is attached.
    control: Arc<StateControl>,
    state: S,
}

#[allow(private_bounds)]
impl<S: StateOption> State<S> {
    pub fn new(
        node_id: NodeId,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
        storage: Arc<dyn Storage>,
        apply: Arc<StdMutex<ApplySnapshot>>,
        writes: Arc<AsyncMutex<LeaderWrite>>,
        control: Arc<StateControl>,
    ) -> State<Follower> {
        State {
            node_id,
            cluster_nodes,
            log,
            storage,
            term: Default::default(),
            apply,
            writes,
            control,
            state: Follower::default(),
        }
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn term(&self) -> Term {
        Term::new(self.term.load(Ordering::Relaxed))
    }

    /// Raises the shared term to at least `term`, returning the previous value.
    pub(crate) fn raise_term(&self, term: Term) -> Term {
        // Term changes and the leader-write fence share the apply mutex. A
        // demotion therefore cannot land between `push`'s term check and the
        // log mutation protected by that check.
        let _guard = self.lock_apply();
        Term::new(self.term.fetch_max(term.get(), Ordering::Relaxed))
    }

    fn _into<IntoState: StateOption>(self, state: IntoState) -> State<IntoState> {
        State {
            node_id: self.node_id,
            cluster_nodes: self.cluster_nodes,
            log: self.log,
            storage: self.storage,
            term: self.term,
            apply: self.apply,
            writes: self.writes,
            control: self.control,
            state,
        }
    }

    pub(crate) fn attach_runtime(&self, runtime: Weak<NodeRuntime>) {
        self.control.bind(runtime);
    }

    /// Observes a higher term reported by an outbound response.
    ///
    /// With a supervisor/runtime attached the role transition and the term
    /// update happen under the shared transition lock. A standalone state has
    /// no installed node to replace, so it only raises the shared term.
    async fn observe_response_term(&self, response_term: Option<Term>) {
        let Some(response_term) = response_term else {
            return;
        };
        if response_term <= self.term() {
            return;
        }
        if let Some(runtime) = self.control.runtime() {
            runtime.observe_higher_term(response_term).await;
        } else {
            self.raise_term(response_term);
        }
    }

    /// Builds the callback used for peer responses that arrive after an
    /// outbound quorum call has already returned.
    fn response_term_observer(&self) -> ResponseTermObserver {
        let state = self.clone();
        Arc::new(move |response_term| {
            let state = state.clone();
            Box::pin(async move {
                state.observe_response_term(Some(response_term)).await;
            }) as BoxFuture<'static, ()>
        })
    }

    fn lock_apply(&self) -> std::sync::MutexGuard<'_, ApplySnapshot> {
        self.apply
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Locks the leader-write mutex shared by every state of this node.
    pub(crate) async fn lock_leader_writes(&self) -> tokio::sync::MutexGuard<'_, LeaderWrite> {
        self.writes.lock().await
    }

    /// Applies committed entries in index order, stopping at the first failure.
    ///
    /// Serialized with snapshot capture and installation through the shared
    /// apply lock. The lock is not held across an `await`; nothing in this
    /// method suspends.
    pub(crate) fn apply_committed(&self) -> Result<(), NodeStateError> {
        let _guard = self.lock_apply();
        self.apply_committed_locked(&_guard)
    }

    /// Applies committed entries while the caller already holds the shared
    /// apply lock. Never call this without holding that lock.
    fn apply_committed_locked(
        &self,
        _guard: &std::sync::MutexGuard<'_, ApplySnapshot>,
    ) -> Result<(), NodeStateError> {
        loop {
            let applied = self.log.last_applied();
            let commit = self.log.commit_index();
            if applied >= commit {
                return Ok(());
            }
            let index = applied
                .next()
                .ok_or(LogError::IndexOverflow { index: applied })?;
            let Some(entry) = self.log.entry(index) else {
                return Err(NodeStateError::MissingLogEntry { index });
            };
            self.storage.apply(&entry.command)?;
            self.log.advance_applied(index);
        }
    }

    /// Installs a leader snapshot after restoring storage from its bytes.
    ///
    /// The storage restore and log installation happen under the shared apply
    /// lock. If installation fails, the previous storage bytes are restored
    /// best-effort so the node is not left with storage ahead of its log.
    pub(crate) fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), NodeStateError> {
        let _guard = self.lock_apply();
        let current_snapshot = self
            .log
            .snapshot()
            .map_or_default(|current| current.last_included_index);
        let commit_index = self.log.commit_index();
        if snapshot.last_included_index < commit_index {
            return Err(NodeStateError::Log(LogError::SnapshotBehindCommit {
                snapshot_index: snapshot.last_included_index,
                commit_index,
            }));
        }
        if snapshot.last_included_index < current_snapshot {
            return Err(NodeStateError::Log(LogError::StaleSnapshot {
                snapshot_index: snapshot.last_included_index,
                current_snapshot_index: current_snapshot,
            }));
        }
        let previous = self.storage.snapshot()?;
        self.storage.restore(&snapshot.data)?;
        if let Err(error) = self.log.install_snapshot(snapshot) {
            let _ = self.storage.restore(&previous);
            return Err(NodeStateError::Log(error));
        }
        Ok(())
    }

    /// Captures a snapshot when the applied prefix has advanced.
    ///
    /// With `threshold`, the snapshot is only taken when
    /// `last_applied - snapshot_index >= threshold`. The old snapshot and log
    /// stay intact when storage capture or compaction fails.
    pub(crate) fn take_snapshot(
        &self,
        threshold: Option<u64>,
    ) -> Result<Option<LogIndex>, NodeStateError> {
        let _guard = self.lock_apply();
        let current_snapshot = self
            .log
            .snapshot()
            .map_or_default(|current| current.last_included_index);
        let applied = self.log.last_applied();
        if applied <= current_snapshot || applied.distance_from(current_snapshot) < threshold {
            return Ok(None);
        }
        let Some(term) = self.log.term_at(applied) else {
            return Err(NodeStateError::MissingLogEntry { index: applied });
        };
        let snapshot = LogSnapshot {
            last_included_index: applied,
            last_included_term: term,
            data: self.storage.snapshot()?,
        };
        self.log.compact(snapshot)?;
        Ok(Some(applied))
    }

    /// Builds the leader response to a follower catch-up request from the
    /// current log and stored snapshot. Holds the shared apply lock across the
    /// snapshot/log/entries reads, so a concurrent leader write cannot produce a
    /// response that mixes log states.
    pub(crate) fn serve_log_request(
        &self,
        request: &LogReplicationRequest,
    ) -> LogReplicationResponse {
        let _guard = self.lock_apply();
        let snapshot = self.log.snapshot();
        let snapshot_term = snapshot
            .as_ref()
            .map(|stored| stored.last_included_term)
            .unwrap_or_default();
        let leader_last_index = self.log.last_index();
        let leader_last_term = self.log.last_term();
        let prev_index = request.prev_index;
        let prev_term = request.prev_term;
        let mut response = LogReplicationResponse {
            leader_commit: self.log.commit_index(),
            leader_last_index,
            leader_last_term,
            ..Default::default()
        };

        if let Some(stored) = &snapshot
            && (prev_index < stored.last_included_index
                || (prev_index == stored.last_included_index && prev_term != snapshot_term))
        {
            response.snapshot = Some(stored.clone());
            return response;
        }

        if prev_index > leader_last_index {
            response.conflict_index = Some(leader_last_index);
            response.conflict_term = Some(leader_last_term);
            return response;
        }

        let Some(local_term) = self.log.term_at(prev_index) else {
            response.conflict_index = Some(prev_index);
            return response;
        };
        if local_term != prev_term {
            response.conflict_index = Some(prev_index);
            response.conflict_term = Some(local_term);
            return response;
        }

        let entries = self.log.entries_after(prev_index, request.chunk_size);
        response.success = true;
        response.entries = entries;
        response
    }

    fn _process_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        let candidate_id = request.node_id();
        if !self.cluster_nodes.exists(candidate_id) {
            return Err(NodeStateError::UnknownCandidate {
                candidate_id: candidate_id.clone(),
            });
        }
        let _guard = self.lock_apply();
        let proposed_term = request.metadata.term;
        let current_term = Term::new(self.term.fetch_max(proposed_term.get(), Ordering::Relaxed));
        let local_last_term = self.log.last_term();
        let local_last_index = self.log.last_index();
        let candidate_last_term = request.payload.last_term;
        let candidate_last_index = request.payload.last_index;
        let up_to_date = candidate_last_term > local_last_term
            || (candidate_last_term == local_last_term && candidate_last_index >= local_last_index);
        let payload = VoteResponse {
            voted: proposed_term > current_term && up_to_date,
        };
        Ok(self._construct_msg(payload))
    }

    fn _construct_msg<T>(&self, payload: T) -> ClusterMessage<T> {
        ClusterMessage::new(self.node_id.clone(), self.term(), payload)
    }

    pub fn cluster_nodes(&self) -> Arc<ClusterClient> {
        Arc::clone(&self.cluster_nodes)
    }

    pub fn configuration(&self) -> Arc<ClusterConfiguration> {
        self.cluster_nodes.configuration()
    }

    /// Applies a configuration entry received from the leader.
    ///
    /// Stale-term messages are rejected; the configuration itself is applied atomically
    /// and is idempotent under retries (see [`ClusterClient::install_configuration`]).
    pub async fn apply_configuration(
        &self,
        request: &ClusterMessage<ConfigurationBroadcast>,
    ) -> ClusterMessage<ConfigurationAck> {
        let current_term = self.term();
        let ack = if request.metadata.term < current_term {
            ConfigurationAck::rejected(
                self.configuration().index,
                format!(
                    "stale term: message term {} < local term {current_term}",
                    request.metadata.term
                ),
            )
        } else {
            self.raise_term(request.metadata.term);
            self.cluster_nodes.install_configuration(request).await
        };
        self._construct_msg(ack)
    }

    fn _join_response(&self, payload: JoinResponse) -> ClusterMessage<JoinResponse> {
        self._construct_msg(payload)
    }
}

impl State<Follower> {
    pub fn into_candidate(self) -> State<Candidate> {
        self._into(Candidate)
    }

    pub fn set_leader(&mut self, leader_id: NodeId) {
        self.state.leader_id = Some(leader_id);
    }

    pub fn leader_id(&self) -> Option<&NodeId> {
        self.state.leader_id.as_ref()
    }

    /// A follower cannot admit nodes; it redirects the joiner to the leader it knows.
    pub fn handle_join(
        &self,
        request: ClusterMessage<JoinRequest>,
    ) -> ClusterMessage<JoinResponse> {
        let payload = &request.payload;
        if payload.cluster_id != self.configuration().cluster_id {
            return self._join_response(JoinResponse::Rejected {
                reason: format!(
                    "cluster [{}] does not match local cluster [{}]",
                    payload.cluster_id,
                    self.configuration().cluster_id
                ),
            });
        }
        let response = self
            .state
            .leader_id
            .as_ref()
            .and_then(|leader_id| {
                self.cluster_nodes
                    .address_of(leader_id)
                    .map(|address| JoinResponse::Redirect {
                        leader_id: leader_id.clone(),
                        address,
                    })
            })
            .unwrap_or_else(|| JoinResponse::Rejected {
                reason: "this node does not know a leader; retry another seed".to_owned(),
            });
        self._join_response(response)
    }

    /// A follower does not accept client writes.
    ///
    /// `Get` remains a no-op in the write path; reserved `Update` and the
    /// internal election `Noop` are unsupported; write commands are rejected
    /// because only the leader may append them.
    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        match command {
            Command::Get(_) => Ok(()),
            Command::Update(_, _) => Err(NodeStateError::UnsupportedCommand { command: "Update" }),
            Command::Noop => Err(NodeStateError::UnsupportedCommand { command: "Noop" }),
            Command::Set(_, _, _) | Command::Delete(_, _) => Err(NodeStateError::NotLeader {
                node_id: self.node_id.clone(),
            }),
        }
    }

    pub fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        self._process_vote(&request)
    }

    /// Merges the request term and records its sender as the leader.
    ///
    /// Any non-stale request (request term at least the local term) records its
    /// sender as the leader for the current term, even when another leader was
    /// recorded for that term. Only a lower-term request is rejected.
    fn apply_leader_message(
        &mut self,
        sender: NodeId,
        proposed_term: Term,
    ) -> Result<(), NodeStateError> {
        let previous_term = self.raise_term(proposed_term);
        if previous_term > proposed_term {
            return Err(NodeStateError::HeartbeatTermTooLow {
                local_term: previous_term,
                request_term: proposed_term,
            });
        }
        self.set_leader(sender);
        Ok(())
    }

    /// Applies a leader heartbeat: term/leader bookkeeping plus commit
    /// advancement and apply when the heartbeat's log position matches.
    ///
    /// A heartbeat whose `(last_index, last_term)` differs leaves the commit
    /// index alone; the supervisor decides whether to start the catch-up round.
    pub fn process_heartbeat(
        &mut self,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), NodeStateError> {
        let Metadata { node_id, term } = request.metadata;
        self.apply_leader_message(node_id, term)?;

        let payload = request.payload;
        if self.log.last_index() == payload.last_index && self.log.last_term() == payload.last_term
        {
            let target = payload.commit_index.min(payload.last_index);
            self.log.advance_commit(target);
            self.apply_committed()?;
        }
        Ok(())
    }

    /// Applies a leader `AppendEntries` push: term/leader bookkeeping and the
    /// prefix-checked log append. A non-stale request (request term at least the
    /// local term) records its sender as leader; only a lower term is rejected.
    pub fn process_append_entries(
        &mut self,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, NodeStateError> {
        let Metadata { node_id, term } = request.metadata;
        self.apply_leader_message(node_id, term)?;

        let payload = request.payload;
        let outcome =
            self.log
                .append_entries(payload.prev_index, payload.prev_term, payload.entries);
        match outcome {
            AppendOutcome::Accepted { last_matched_index } => {
                let target = payload.leader_commit.min(last_matched_index);
                self.log.advance_commit(target);
                self.apply_committed()?;
                Ok(self._construct_msg(AppendEntriesResponse {
                    success: true,
                    conflict_index: None,
                    conflict_term: None,
                }))
            }
            AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            } => Ok(self._construct_msg(AppendEntriesResponse {
                success: false,
                conflict_index: Some(conflict_index),
                conflict_term: Some(conflict_term),
            })),
        }
    }
}

const MAX_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) struct ElectionOutcome {
    pub(crate) state: Result<State<Leader>, State<Follower>>,
    pub(crate) highest_response_term: Option<Term>,
}

/// Result of one leader append/replication attempt, including any higher
/// response term that the caller still has to observe.
pub(crate) struct ReplicationResult {
    pub(crate) result: Result<(), NodeStateError>,
    pub(crate) highest_response_term: Option<Term>,
}

impl State<Candidate> {
    pub fn into_leader(self) -> State<Leader> {
        let elected_term = self.term();
        self._into(Leader { elected_term })
    }

    pub fn into_follower(self, leader_id: NodeId) -> State<Follower> {
        self._into(Follower::new(leader_id))
    }

    pub fn into_follower_without_leader(self) -> State<Follower> {
        self._into(Follower { leader_id: None })
    }

    pub fn handle_join(
        &self,
        _request: ClusterMessage<JoinRequest>,
    ) -> ClusterMessage<JoinResponse> {
        self._join_response(JoinResponse::Rejected {
            reason: "election in progress; retry another seed".to_owned(),
        })
    }

    pub async fn start_election(self) -> Result<State<Leader>, State<Follower>> {
        let control = Arc::clone(&self.control);
        let writes = Arc::clone(&self.writes);
        let _write = writes.lock().await;
        let outcome = self.start_election_observed(&_write).await;
        if let Some(response_term) = outcome.highest_response_term {
            if let Some(runtime) = control.runtime() {
                runtime.observe_higher_term(response_term).await;
            } else {
                match &outcome.state {
                    Ok(leader) => {
                        leader.raise_term(response_term);
                    }
                    Err(follower) => {
                        follower.raise_term(response_term);
                    }
                }
            }
        }
        outcome.state
    }

    /// Runs one election without committing a response-driven role change.
    ///
    /// The election countdown job calls this while it already holds the
    /// transition lock and the shared leader-write lock, so it commits the
    /// returned follower (after raising `highest_response_term`, when present)
    /// itself. A higher response term from the no-op append is returned to the
    /// caller instead of being observed here: the caller owns the transition
    /// lock and must not try to take it again.
    pub(crate) async fn start_election_observed(
        self,
        _write: &tokio::sync::MutexGuard<'_, LeaderWrite>,
    ) -> ElectionOutcome {
        let election_term = {
            let _guard = self.lock_apply();
            Term::new(self.term.fetch_add(1, Ordering::Relaxed).wrapping_add(1))
        };
        let request = self._construct_msg(VoteRequest {
            last_index: self.log.last_index(),
            last_term: self.log.last_term(),
        });
        let observer = self.response_term_observer();
        let result = timeout(
            MAX_TIMEOUT,
            self.cluster_nodes
                .ask_for_vote_observed(&self.term, request, Some(observer)),
        )
        .await;
        let (transport_result, highest_response_term) = match result {
            Ok(observed) => (Some(observed.result), observed.highest_term),
            Err(_) => (None, None),
        };
        let higher_response_term = highest_response_term.filter(|term| *term > election_term);
        if higher_response_term.is_some() {
            return ElectionOutcome {
                state: Err(self._into(Follower { leader_id: None })),
                highest_response_term: higher_response_term,
            };
        }
        let state = match transport_result {
            Some(Ok(())) => {
                // The replies were counted against `election_term`. A vote
                // request for a higher term may have been handled concurrently;
                // let it land before committing, then refuse a win that the
                // node no longer holds.
                tokio::task::yield_now().await;
                if self.term() == election_term {
                    let leader = self.into_leader();
                    let noop = leader.append_noop(_write).await;
                    if let Some(response_term) = noop
                        .highest_response_term
                        .filter(|term| *term > election_term)
                    {
                        return ElectionOutcome {
                            state: Err(leader.into_follower_without_leader()),
                            highest_response_term: Some(response_term),
                        };
                    }
                    if let Err(error) = noop.result {
                        if leader.term() != election_term {
                            return ElectionOutcome {
                                state: Err(leader.into_follower_without_leader()),
                                highest_response_term: None,
                            };
                        }
                        warn!("[election] unable to append the leader no-op: {error}");
                    } else if leader.term() != election_term {
                        return ElectionOutcome {
                            state: Err(leader.into_follower_without_leader()),
                            highest_response_term: None,
                        };
                    }
                    Ok(leader)
                } else {
                    Err(self._into(Follower { leader_id: None }))
                }
            }
            Some(Err(_)) | None => Err(self._into(Follower { leader_id: None })),
        };
        ElectionOutcome {
            state,
            highest_response_term: None,
        }
    }

    pub fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        self._process_vote(&request)
    }
}

impl State<Leader> {
    pub fn into_follower(self, leader_id: NodeId) -> State<Follower> {
        self._into(Follower::new(leader_id))
    }

    /// Steps down to a follower that does not know a leader yet.
    ///
    /// Used when a higher term is observed from a candidate rather than from a
    /// heartbeat: the sender is not a leader, so there is nobody to follow until
    /// the next heartbeat arrives.
    pub fn into_follower_without_leader(self) -> State<Follower> {
        self._into(Follower { leader_id: None })
    }

    /// Appends, replicates, commits, and applies one client write.
    ///
    /// `Get` is a no-op; reserved `Update` and the internal `Noop` are rejected
    /// with a typed error. Writes are serialized so appends cannot be replicated
    /// out of order. The entry is appended with the term this leader was elected
    /// in; if the shared term has already moved on, the call fails before
    /// appending. Log mutations are serialized with `serve_log_request` and
    /// snapshot capture through the shared apply lock, which is released before
    /// the network await. The entry is committed only after a quorum accepts it
    /// and the node is still the installed leader at the elected term; otherwise
    /// it stays in the log uncommitted and unapplied. A leader demotion always
    /// advances the shared term, so the term check also fences an in-flight
    /// write after a step-down.
    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        match &command {
            Command::Get(_) => return Ok(()),
            Command::Update(_, _) => {
                return Err(NodeStateError::UnsupportedCommand { command: "Update" });
            }
            Command::Noop => {
                return Err(NodeStateError::UnsupportedCommand { command: "Noop" });
            }
            Command::Set(_, _, _) | Command::Delete(_, _) => {}
        }

        let _write = self.writes.lock().await;
        let elected_term = self.state.elected_term;
        self.replicate_locked(&_write, elected_term, command, false)
            .await
            .result
    }

    /// Appends, replicates, commits, and applies the one internal no-op entry
    /// that starts this leader's term.
    ///
    /// The no-op goes through the same write path and term/quorum fence as a
    /// client write. Serialization with client writes through the write mutex
    /// also makes the append idempotent: if the log already ends in the elected
    /// term, the no-op has already been appended (or a later entry from that
    /// term superseded it), so a retry appends nothing.
    pub(crate) async fn append_noop(
        &self,
        _write: &tokio::sync::MutexGuard<'_, LeaderWrite>,
    ) -> ReplicationResult {
        let elected_term = self.state.elected_term;
        let has_current_term_entry = {
            let _apply = self.lock_apply();
            if let Err(error) = self.ensure_writable_leader(elected_term) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term: None,
                };
            }
            self.log.last_term() >= elected_term
        };
        if has_current_term_entry {
            return ReplicationResult {
                result: Ok(()),
                highest_response_term: None,
            };
        }
        self.replicate_locked(_write, elected_term, Command::Noop, true)
            .await
    }

    /// One append/replicate/commit/apply attempt.
    ///
    /// With `defer_response_terms`, a higher term reported by an append
    /// response is returned to the caller instead of being sent to the runtime
    /// here. The election path uses this because it already holds the
    /// transition lock; it must handle the returned term without re-locking.
    /// A higher response term must still prevent the commit in both modes.
    async fn replicate_locked(
        &self,
        _write: &tokio::sync::MutexGuard<'_, LeaderWrite>,
        elected_term: Term,
        command: Command,
        defer_response_terms: bool,
    ) -> ReplicationResult {
        let prepared = (|| -> Result<(LogIndex, AppendEntriesRequest), NodeStateError> {
            let _apply = self.lock_apply();
            self.ensure_writable_leader(elected_term)?;
            let index = self.log.append(elected_term, command)?;
            let prev_index = index
                .checked_sub(1)
                .ok_or(LogError::IndexOverflow { index })?;
            let prev_term = self
                .log
                .term_at(prev_index)
                .ok_or(NodeStateError::MissingLogEntry { index: prev_index })?;
            let entry = self
                .log
                .entry(index)
                .ok_or(NodeStateError::MissingLogEntry { index })?;
            let request = AppendEntriesRequest {
                prev_index,
                prev_term,
                entries: vec![entry],
                leader_commit: self.log.commit_index(),
            };
            Ok((index, request))
        })();
        let (index, request) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term: None,
                };
            }
        };
        let message = ClusterMessage::new(self.node_id.clone(), elected_term, request);
        let observer = self.response_term_observer();
        let observed = self
            .cluster_nodes
            .append_entries_observed(message, Some(observer))
            .await;
        let highest_response_term = observed.highest_term;
        if defer_response_terms {
            if let Some(response_term) = highest_response_term.filter(|term| *term > elected_term) {
                return ReplicationResult {
                    result: Err(NodeStateError::TermChanged {
                        expected: elected_term,
                        current: response_term,
                    }),
                    highest_response_term: Some(response_term),
                };
            }
        } else {
            self.observe_response_term(highest_response_term).await;
        }
        {
            let _apply = self.lock_apply();
            if let Err(error) = self.ensure_writable_leader(elected_term) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term,
                };
            }
        }
        if let Err(error) = observed.result {
            return ReplicationResult {
                result: Err(error.into()),
                highest_response_term,
            };
        }
        {
            let _apply = self.lock_apply();
            if let Err(error) = self.ensure_writable_leader(elected_term) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term,
                };
            }
            self.log.advance_commit(index);
            if let Err(error) = self.apply_committed_locked(&_apply) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term,
                };
            }
        }
        ReplicationResult {
            result: Ok(()),
            highest_response_term,
        }
    }

    /// Rejects a write unless the shared term still equals the term this leader
    /// was elected in. Every leader demotion advances the term.
    fn ensure_writable_leader(&self, elected_term: Term) -> Result<(), NodeStateError> {
        let current = self.term();
        if current != elected_term {
            return Err(NodeStateError::TermChanged {
                expected: elected_term,
                current,
            });
        }
        Ok(())
    }

    /// Sends one heartbeat carrying this leader's elected term and its current
    /// log position/commit index. The log snapshot is read under the shared
    /// apply lock and the lock is released before the network await.
    pub async fn send_heartbeat(&self) -> Result<(), NodeStateError> {
        let (result, highest_response_term) = self.send_heartbeat_observed().await;
        self.observe_response_term(highest_response_term).await;
        result
    }

    /// Sends one heartbeat and returns the highest term reported by a response.
    ///
    /// The heartbeat polling job handles that term under the transition lock
    /// without stopping its own driver task; other callers use
    /// [`State::<Leader>::send_heartbeat`], which routes it through the runtime.
    pub(crate) async fn send_heartbeat_observed(
        &self,
    ) -> (Result<(), NodeStateError>, Option<Term>) {
        let elected_term = self.state.elected_term;
        let request = {
            let _apply = self.lock_apply();
            HeartbeatRequest {
                last_index: self.log.last_index(),
                last_term: self.log.last_term(),
                commit_index: self.log.commit_index(),
            }
        };
        let message = ClusterMessage::new(self.node_id.clone(), elected_term, request);
        let observer = self.response_term_observer();
        let result = timeout(
            Duration::from_secs(2),
            self.cluster_nodes
                .heartbeat_observed(message, Some(observer)),
        )
        .await;
        match result {
            Ok(observed) => (
                observed.result.map_err(NodeStateError::from),
                observed.highest_term,
            ),
            Err(error) => (Err(NodeStateError::HeartbeatTimedOut(error)), None),
        }
    }

    async fn change_configuration(
        &self,
        change: ConfigChange,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        let observed = self
            .cluster_nodes
            .change_configuration_observed(change, self.term())
            .await;
        self.observe_response_term(observed.highest_term).await;
        Ok(observed.result?)
    }

    /// Admits a node as a learner and replicates the new configuration.
    ///
    /// The learner starts receiving log entries immediately, but it does not vote until
    /// [`State::<Leader>::promote_member`] is called after it has caught up.
    pub async fn handle_join(
        &self,
        request: ClusterMessage<JoinRequest>,
    ) -> Result<ClusterMessage<JoinResponse>, NodeStateError> {
        let payload = &request.payload;
        let current = self.configuration();

        if payload.cluster_id != current.cluster_id {
            return Ok(self._join_response(JoinResponse::Rejected {
                reason: format!(
                    "cluster [{}] does not match local cluster [{}]",
                    payload.cluster_id, current.cluster_id
                ),
            }));
        }
        if payload.node_id == self.node_id {
            return Ok(self._join_response(JoinResponse::Rejected {
                reason: "a node cannot join itself".to_owned(),
            }));
        }

        match current.get(&payload.node_id) {
            Some(member) if member.address != payload.address => {
                Ok(self._join_response(JoinResponse::Rejected {
                    reason: format!(
                        "node [{}] is already a member at [{}]; address changes require remove + add",
                        payload.node_id, member.address
                    ),
                }))
            }
            Some(member) => Ok(self._join_response(JoinResponse::Accepted {
                leader_id: self.node_id.clone(),
                configuration: (*current).clone(),
                voter: member.is_voter(),
            })),
            None => {
                let next = self
                    .change_configuration(ConfigChange::AddLearner {
                        node_id: payload.node_id.clone(),
                        address: payload.address.clone(),
                    })
                    .await?;

                Ok(self._join_response(JoinResponse::Accepted {
                    leader_id: self.node_id.clone(),
                    configuration: (*next).clone(),
                    voter: false,
                }))
            }
        }
    }

    /// Promotes a caught-up learner to a voter.
    pub async fn promote_member(
        &self,
        node_id: NodeId,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        if node_id == self.node_id {
            return Err(NodeStateError::LeaderAlreadyVoter);
        }
        if !self.configuration().is_learner(&node_id) {
            return Err(NodeStateError::NotALearner { node_id });
        }
        self.change_configuration(ConfigChange::Promote { node_id })
            .await
    }

    /// Removes a member and replicates the new configuration.
    pub async fn remove_member(
        &self,
        node_id: NodeId,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        if node_id == self.node_id {
            return Err(NodeStateError::LeaderCannotRemoveItself);
        }
        self.change_configuration(ConfigChange::Remove { node_id })
            .await
    }
}
