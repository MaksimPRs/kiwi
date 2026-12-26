//! The crate-private consensus operation owner for one node.
//!
//! `NodeRuntime` is the single place that holds the node-scoped consensus
//! handles and locks, implements the Raft workflows, and commits role changes.
//! [`State`] values hold one shared `NodeContext`
//! pointing at the same runtime and delegate their public operations here. A
//! state constructed before a supervisor exists runs in the explicit standalone
//! mode: it can apply messages and run operations on the shared handles, but it
//! has no installed node slot and therefore never installs or transitions a
//! node.

use crate::cluster::{ClusterConfiguration, ConfigChange};
use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobContext, JobKey, JobRegistry};
use crate::job::snapshot::SnapshotJob;
use crate::log::{AppendOutcome, CommandLog, LogError, LogSnapshot};
use crate::node_state::{
    ApplySnapshot, LeaderWrite, Node, NodeId, NodeStateError, State,
    states::{Candidate, Follower, Leader},
};
use crate::remote_node::{ClusterClient, ResponseTermObserver};
use crate::storage::Storage;
use crate::supervisor::{NodeConfig, SupervisorError, Transition};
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
use arc_swap::ArcSwap;
use futures::future::BoxFuture;
use log::warn;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::MutexGuard;
use tokio::time::timeout;

const MAX_TIMEOUT: Duration = Duration::from_millis(500);

/// The node-scoped handles and locks shared by every state derived from one
/// node, plus the single attachment through which they reach the runtime.
///
/// The handles are caller-owned `Arc`s. `NodeRuntime` owns this core while it is
/// installed; a standalone state shares the same core without an installed
/// node slot. The attachment is established when a supervisor is constructed
/// and shared by every state of the node. Once that supervisor's runtime is
/// gone, a new supervisor may attach to the same shared context.
#[derive(Debug)]
pub(crate) struct NodeContext {
    pub(crate) node_id: NodeId,
    pub(crate) cluster_nodes: Arc<ClusterClient>,
    pub(crate) log: Arc<dyn CommandLog>,
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) term: Arc<AtomicU64>,
    /// Serializes applying committed entries with snapshot capture/installation.
    pub(crate) apply: Arc<StdMutex<ApplySnapshot>>,
    /// Serializes leader writes so appends cannot be replicated out of order.
    pub(crate) writes: Arc<AsyncMutex<LeaderWrite>>,
    /// The one shared attachment to the installed owner. It is established by
    /// `NodeSupervisor::new` and may be replaced after that supervisor (and its
    /// runtime) has been dropped, while every state keeps sharing this same
    /// context.
    runtime: StdMutex<Option<Weak<NodeRuntime>>>,
}

impl NodeContext {
    pub(crate) fn new(
        node_id: NodeId,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
        storage: Arc<dyn Storage>,
        apply: Arc<StdMutex<ApplySnapshot>>,
        writes: Arc<AsyncMutex<LeaderWrite>>,
    ) -> Self {
        Self {
            node_id,
            cluster_nodes,
            log,
            storage,
            term: Default::default(),
            apply,
            writes,
            runtime: StdMutex::new(None),
        }
    }

    pub(crate) fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub(crate) fn term(&self) -> Term {
        Term::new(self.term.load(Ordering::Relaxed))
    }

    /// Raises the shared term to at least `term`, returning the previous value.
    ///
    /// Term changes and the leader-write fence share the apply mutex, so a
    /// demotion cannot land between a leader write's term check and its log
    /// mutation protected by that check.
    pub(crate) fn raise_term(&self, term: Term) -> Term {
        let _guard = self.lock_apply();
        Term::new(self.term.fetch_max(term.get(), Ordering::Relaxed))
    }

    pub(crate) fn lock_apply(&self) -> std::sync::MutexGuard<'_, ApplySnapshot> {
        self.apply
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn attach(&self, runtime: Weak<NodeRuntime>) {
        let mut slot = self
            .runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.as_ref().and_then(Weak::upgrade).is_some() {
            panic!("a NodeSupervisor is already attached to this node");
        }
        *slot = Some(runtime);
    }

    pub(crate) fn runtime(&self) -> Option<Arc<NodeRuntime>> {
        let runtime = self
            .runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        runtime.and_then(|runtime| runtime.upgrade())
    }
}

/// A crate-private role-job name for the single owner's reconciliation path.
/// `Snapshot` is valid in every role and is therefore never stopped by a role
/// transition.
const ROLE_JOB_KEYS: [JobKey; 3] = [
    JobKey::HeartbeatPooling,
    JobKey::LogReplication,
    JobKey::ElectionCountdown,
];

#[derive(Debug)]
struct InstalledRuntime {
    node: Arc<ArcSwap<Node>>,
    /// Serializes writes to `node`.
    transition: Arc<AsyncMutex<Transition>>,
    job_registry: Arc<JobRegistry>,
    config: Arc<NodeConfig>,
}

/// The single consensus operation owner for one node.
///
/// The same type serves an installed node (created by `NodeSupervisor::new`)
/// and the standalone mode used by public [`State`] operations without a
/// supervisor. Only an installed runtime has a node slot, transition lock, job
/// registry, and runtime configuration; standalone operations use only the
/// shared `NodeContext` handles and locks.
#[derive(Debug)]
pub(crate) struct NodeRuntime {
    context: Arc<NodeContext>,
    installed: Option<InstalledRuntime>,
}

/// The result of one election attempt inside the owner.
///
/// Response-term handling is deliberately not part of this value: the owner
/// that already holds the transition lock applies it directly, and the public
/// `State` facade applies it through the same higher-term rule.
struct ElectionAttempt {
    state: Result<State<Leader>, State<Follower>>,
    highest_response_term: Option<Term>,
}

/// Result of one leader append/replication attempt inside the owner.
struct ReplicationResult {
    result: Result<(), NodeStateError>,
    highest_response_term: Option<Term>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElectionResult {
    Won,
    Lost,
    NotFollower,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatchUpOutcome {
    Continue,
    Done,
}

#[derive(Default)]
struct CatchUpState {
    probe: Option<LogPosition>,
    last_request: Option<LogPosition>,
}

type LogPosition = (LogIndex, Term);

impl CatchUpState {
    fn next_request(
        &mut self,
        log: &dyn CommandLog,
    ) -> Result<Option<LogPosition>, NodeStateError> {
        let position = match self.probe {
            Some(position) => position,
            None => {
                let index = log.last_index();
                let term = log
                    .term_at(index)
                    .ok_or(NodeStateError::MissingLogEntry { index })?;
                (index, term)
            }
        };
        if self.last_request == Some(position) {
            // The same request without any local progress would loop forever.
            Ok(None)
        } else {
            self.last_request = Some(position);
            Ok(Some(position))
        }
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

impl NodeRuntime {
    /// Returns the owner for a state context.
    ///
    /// With a supervisor attached this is the installed runtime. Otherwise a
    /// fresh standalone-mode runtime is created over the shared context; it has
    /// no node slot, transition lock, or job registry, so it only performs the
    /// documented standalone behavior (raise the shared term, never install or
    /// transition a node).
    pub(crate) fn owner(context: Arc<NodeContext>) -> Arc<Self> {
        if let Some(runtime) = context.runtime() {
            return runtime;
        }
        Arc::new(Self {
            context,
            installed: None,
        })
    }

    /// Constructs the installed runtime and binds every state of this node to
    /// it through the shared context.
    pub(crate) fn attach(
        context: Arc<NodeContext>,
        node: Arc<ArcSwap<Node>>,
        job_registry: Arc<JobRegistry>,
        config: Arc<NodeConfig>,
        transition: Arc<AsyncMutex<Transition>>,
    ) -> Arc<Self> {
        let runtime = Arc::new(Self {
            context,
            installed: Some(InstalledRuntime {
                node,
                transition,
                job_registry,
                config,
            }),
        });
        runtime.context.attach(Arc::downgrade(&runtime));
        runtime
    }

    fn installed(&self) -> &InstalledRuntime {
        self.installed
            .as_ref()
            .expect("operation requires an installed node runtime")
    }

    pub(crate) fn load(&self) -> Arc<Node> {
        self.installed().node.load_full()
    }

    pub(crate) fn snapshot_threshold(&self) -> u64 {
        self.installed().config.snapshot_threshold
    }

    /// Applies committed entries in index order, stopping at the first failure.
    ///
    /// Serialized with snapshot capture and installation through the shared
    /// apply lock. The lock is not held across an `await`; nothing in this
    /// method suspends.
    pub(crate) fn apply_committed(&self) -> Result<(), NodeStateError> {
        let guard = self.context.lock_apply();
        self.apply_committed_locked(&guard)
    }

    /// Applies committed entries while the caller already holds the shared
    /// apply lock. Never call this without holding that lock.
    fn apply_committed_locked(
        &self,
        _guard: &std::sync::MutexGuard<'_, ApplySnapshot>,
    ) -> Result<(), NodeStateError> {
        loop {
            let applied = self.context.log.last_applied();
            let commit = self.context.log.commit_index();
            if applied >= commit {
                return Ok(());
            }
            let index = applied
                .next()
                .ok_or(LogError::IndexOverflow { index: applied })?;
            let Some(entry) = self.context.log.entry(index) else {
                return Err(NodeStateError::MissingLogEntry { index });
            };
            self.context.storage.apply(&entry.command)?;
            self.context.log.advance_applied(index);
        }
    }

    /// Installs a leader snapshot after restoring storage from its bytes.
    ///
    /// The storage restore and log installation happen under the shared apply
    /// lock. If installation fails, the previous storage bytes are restored
    /// best-effort so the node is not left with storage ahead of its log.
    fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), NodeStateError> {
        let _guard = self.context.lock_apply();
        let current_snapshot = self
            .context
            .log
            .snapshot()
            .map_or_default(|current| current.last_included_index);
        let commit_index = self.context.log.commit_index();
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
        let previous = self.context.storage.snapshot()?;
        self.context.storage.restore(&snapshot.data)?;
        if let Err(error) = self.context.log.install_snapshot(snapshot) {
            let _ = self.context.storage.restore(&previous);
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
        let _guard = self.context.lock_apply();
        let current_snapshot = self
            .context
            .log
            .snapshot()
            .map_or_default(|current| current.last_included_index);
        let applied = self.context.log.last_applied();
        if applied <= current_snapshot || applied.distance_from(current_snapshot) < threshold {
            return Ok(None);
        }
        let Some(term) = self.context.log.term_at(applied) else {
            return Err(NodeStateError::MissingLogEntry { index: applied });
        };
        let snapshot = LogSnapshot {
            last_included_index: applied,
            last_included_term: term,
            data: self.context.storage.snapshot()?,
        };
        self.context.log.compact(snapshot)?;
        Ok(Some(applied))
    }

    /// Builds the leader response to a follower catch-up request from the
    /// current log and stored snapshot. Holds the shared apply lock across the
    /// snapshot/log/entries reads, so a concurrent leader write cannot produce a
    /// response that mixes log states.
    fn serve_log_request(&self, request: &LogReplicationRequest) -> LogReplicationResponse {
        let _guard = self.context.lock_apply();
        let snapshot = self.context.log.snapshot();
        let snapshot_term = snapshot
            .as_ref()
            .map(|stored| stored.last_included_term)
            .unwrap_or_default();
        let leader_last_index = self.context.log.last_index();
        let leader_last_term = self.context.log.last_term();
        let prev_index = request.prev_index;
        let prev_term = request.prev_term;
        let mut response = LogReplicationResponse {
            leader_commit: self.context.log.commit_index(),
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

        let Some(local_term) = self.context.log.term_at(prev_index) else {
            response.conflict_index = Some(prev_index);
            return response;
        };
        if local_term != prev_term {
            response.conflict_index = Some(prev_index);
            response.conflict_term = Some(local_term);
            return response;
        }

        let entries = self
            .context
            .log
            .entries_after(prev_index, request.chunk_size);
        response.success = true;
        response.entries = entries;
        response
    }

    fn construct_msg<T>(&self, payload: T) -> ClusterMessage<T> {
        ClusterMessage::new(self.context.node_id.clone(), self.context.term(), payload)
    }

    // ------------------------------------------------------------------
    // Pure message application / standalone state facades
    // ------------------------------------------------------------------

    /// Answers a vote request against the local log.
    pub(crate) fn process_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        let candidate_id = request.node_id();
        if !self.context.cluster_nodes.exists(candidate_id) {
            return Err(NodeStateError::UnknownCandidate {
                candidate_id: candidate_id.clone(),
            });
        }
        let _guard = self.context.lock_apply();
        let proposed_term = request.metadata.term;
        let current_term = Term::new(
            self.context
                .term
                .fetch_max(proposed_term.get(), Ordering::Relaxed),
        );
        let local_last_term = self.context.log.last_term();
        let local_last_index = self.context.log.last_index();
        let candidate_last_term = request.payload.last_term;
        let candidate_last_index = request.payload.last_index;
        let up_to_date = candidate_last_term > local_last_term
            || (candidate_last_term == local_last_term && candidate_last_index >= local_last_index);
        let payload = VoteResponse {
            voted: proposed_term > current_term && up_to_date,
        };
        Ok(self.construct_msg(payload))
    }

    fn apply_leader_message(
        &self,
        follower: &mut State<Follower>,
        sender: NodeId,
        proposed_term: Term,
    ) -> Result<(), NodeStateError> {
        let previous_term = self.context.raise_term(proposed_term);
        if previous_term > proposed_term {
            return Err(NodeStateError::HeartbeatTermTooLow {
                local_term: previous_term,
                request_term: proposed_term,
            });
        }
        follower.set_leader(sender);
        Ok(())
    }

    /// Applies the follower side of a leader heartbeat: term/leader bookkeeping
    /// plus commit advancement and apply when the heartbeat's log position
    /// matches. The caller decides whether to start or keep catch-up.
    pub(crate) fn apply_follower_heartbeat(
        &self,
        follower: &mut State<Follower>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), NodeStateError> {
        let Metadata { node_id, term } = request.metadata;
        self.apply_leader_message(follower, node_id, term)?;

        let payload = request.payload;
        if self.context.log.last_index() == payload.last_index
            && self.context.log.last_term() == payload.last_term
        {
            let target = payload.commit_index.min(payload.last_index);
            self.context.log.advance_commit(target);
            self.apply_committed()?;
        }
        Ok(())
    }

    /// Applies the follower side of a leader `AppendEntries` push.
    pub(crate) fn apply_follower_append_entries(
        &self,
        follower: &mut State<Follower>,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, NodeStateError> {
        let Metadata { node_id, term } = request.metadata;
        self.apply_leader_message(follower, node_id, term)?;

        let payload = request.payload;
        let outcome =
            self.context
                .log
                .append_entries(payload.prev_index, payload.prev_term, payload.entries);
        match outcome {
            AppendOutcome::Accepted { last_matched_index } => {
                let target = payload.leader_commit.min(last_matched_index);
                self.context.log.advance_commit(target);
                self.apply_committed()?;
                Ok(self.construct_msg(AppendEntriesResponse {
                    success: true,
                    conflict_index: None,
                    conflict_term: None,
                }))
            }
            AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            } => Ok(self.construct_msg(AppendEntriesResponse {
                success: false,
                conflict_index: Some(conflict_index),
                conflict_term: Some(conflict_term),
            })),
        }
    }

    pub(crate) fn follower_push(&self, command: Command) -> Result<(), NodeStateError> {
        match command {
            Command::Get(_) => Ok(()),
            Command::Update(_, _) => Err(NodeStateError::UnsupportedCommand { command: "Update" }),
            Command::Noop => Err(NodeStateError::UnsupportedCommand { command: "Noop" }),
            Command::Set(_, _, _) | Command::Delete(_, _) => Err(NodeStateError::NotLeader {
                node_id: self.context.node_id.clone(),
            }),
        }
    }

    pub(crate) async fn apply_configuration(
        &self,
        request: &ClusterMessage<ConfigurationBroadcast>,
    ) -> ClusterMessage<ConfigurationAck> {
        let current_term = self.context.term();
        let ack = if request.metadata.term < current_term {
            ConfigurationAck::rejected(
                self.configuration().index,
                format!(
                    "stale term: message term {} < local term {current_term}",
                    request.metadata.term
                ),
            )
        } else {
            self.context.raise_term(request.metadata.term);
            self.context
                .cluster_nodes
                .install_configuration(request)
                .await
        };
        self.construct_msg(ack)
    }

    fn configuration(&self) -> Arc<ClusterConfiguration> {
        self.context.cluster_nodes.configuration()
    }

    pub(crate) fn follower_handle_join(
        &self,
        follower: &State<Follower>,
        request: ClusterMessage<JoinRequest>,
    ) -> ClusterMessage<JoinResponse> {
        let payload = &request.payload;
        let configuration = self.configuration();
        if payload.cluster_id != configuration.cluster_id {
            return self.construct_msg(JoinResponse::Rejected {
                reason: format!(
                    "cluster [{}] does not match local cluster [{}]",
                    payload.cluster_id, configuration.cluster_id
                ),
            });
        }
        let response = follower
            .leader_id()
            .and_then(|leader_id| {
                self.context
                    .cluster_nodes
                    .address_of(leader_id)
                    .map(|address| JoinResponse::Redirect {
                        leader_id: leader_id.clone(),
                        address,
                    })
            })
            .unwrap_or_else(|| JoinResponse::Rejected {
                reason: "this node does not know a leader; retry another seed".to_owned(),
            });
        self.construct_msg(response)
    }

    pub(crate) fn candidate_handle_join(&self) -> ClusterMessage<JoinResponse> {
        self.construct_msg(JoinResponse::Rejected {
            reason: "election in progress; retry another seed".to_owned(),
        })
    }

    pub(crate) async fn leader_handle_join(
        self: &Arc<Self>,
        request: ClusterMessage<JoinRequest>,
    ) -> Result<ClusterMessage<JoinResponse>, NodeStateError> {
        let payload = &request.payload;
        let current = self.configuration();

        if payload.cluster_id != current.cluster_id {
            return Ok(self.construct_msg(JoinResponse::Rejected {
                reason: format!(
                    "cluster [{}] does not match local cluster [{}]",
                    payload.cluster_id, current.cluster_id
                ),
            }));
        }
        if payload.node_id == self.context.node_id {
            return Ok(self.construct_msg(JoinResponse::Rejected {
                reason: "a node cannot join itself".to_owned(),
            }));
        }

        match current.get(&payload.node_id) {
            Some(member) if member.address != payload.address => {
                Ok(self.construct_msg(JoinResponse::Rejected {
                    reason: format!(
                        "node [{}] is already a member at [{}]; address changes require remove + add",
                        payload.node_id, member.address
                    ),
                }))
            }
            Some(member) => Ok(self.construct_msg(JoinResponse::Accepted {
                leader_id: self.context.node_id.clone(),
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

                Ok(self.construct_msg(JoinResponse::Accepted {
                    leader_id: self.context.node_id.clone(),
                    configuration: (*next).clone(),
                    voter: false,
                }))
            }
        }
    }

    pub(crate) async fn promote_member(
        self: &Arc<Self>,
        node_id: NodeId,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        if node_id == self.context.node_id {
            return Err(NodeStateError::LeaderAlreadyVoter);
        }
        if !self.configuration().is_learner(&node_id) {
            return Err(NodeStateError::NotALearner { node_id });
        }
        self.change_configuration(ConfigChange::Promote { node_id })
            .await
    }

    pub(crate) async fn remove_member(
        self: &Arc<Self>,
        node_id: NodeId,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        if node_id == self.context.node_id {
            return Err(NodeStateError::LeaderCannotRemoveItself);
        }
        self.change_configuration(ConfigChange::Remove { node_id })
            .await
    }

    async fn change_configuration(
        self: &Arc<Self>,
        change: ConfigChange,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        let observed = self
            .context
            .cluster_nodes
            .change_configuration_observed(change, self.context.term())
            .await;
        self.observe_response_term(observed.highest_term).await;
        Ok(observed.result?)
    }

    // ------------------------------------------------------------------
    // Outbound RPCs and the single higher-response-term rule
    // ------------------------------------------------------------------

    /// Builds the callback used for peer responses that arrive after an
    /// outbound quorum call has already returned.
    fn response_term_observer(self: &Arc<Self>) -> ResponseTermObserver {
        let runtime = Arc::downgrade(self);
        let context = Arc::clone(&self.context);
        Arc::new(move |response_term| {
            let runtime = runtime.clone();
            let context = context.clone();
            Box::pin(async move {
                if let Some(runtime) = context.runtime() {
                    runtime.observe_higher_term(response_term).await;
                } else if let Some(runtime) = runtime.upgrade() {
                    runtime.observe_higher_term(response_term).await;
                } else {
                    // A standalone state has no installed node to replace; a
                    // late response may only raise the shared term.
                    context.raise_term(response_term);
                }
            }) as BoxFuture<'static, ()>
        })
    }

    /// Applies a higher term reported by an outbound response.
    ///
    /// A standalone runtime only raises the shared term. An installed runtime
    /// takes the shared transition lock and applies the single higher-term
    /// rule: a follower only raises its term, while a candidate or leader
    /// installs a leaderless follower at the reported term and reconciles its
    /// jobs in one transition.
    async fn observe_higher_term(self: &Arc<Self>, response_term: Term) {
        let Some(_installed) = &self.installed else {
            self.context.raise_term(response_term);
            return;
        };
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        self.apply_higher_term_locked(response_term, &_guard, None)
            .await;
    }

    /// Applies the single higher-term rule while the caller already holds the
    /// transition lock.
    ///
    /// `self_job` is only used inside the owner: a job whose own transition
    /// stops the job would await its own handle, so the owner skips that one
    /// key. Returns whether the installed node changed term.
    async fn apply_higher_term_locked(
        self: &Arc<Self>,
        response_term: Term,
        _guard: &MutexGuard<'_, Transition>,
        self_job: Option<JobKey>,
    ) -> bool {
        let current = self.load();
        if response_term <= current.term() {
            return false;
        }
        match &*current {
            Node::Follower(_) => {
                self.context.raise_term(response_term);
            }
            Node::Candidate(candidate) => {
                let follower = candidate.clone().into_follower_without_leader();
                self.context.raise_term(response_term);
                self.commit_role_locked(Node::Follower(follower), _guard, self_job)
                    .await;
            }
            Node::Leader(leader) => {
                let follower = leader.clone().into_follower_without_leader();
                self.context.raise_term(response_term);
                self.commit_role_locked(Node::Follower(follower), _guard, self_job)
                    .await;
            }
        }
        true
    }

    /// Applies a response term returned by an outbound operation.
    ///
    /// This is the only entry used by the public state facades and the
    /// supervisor: the installed runtime takes the transition lock here;
    /// standalone states only raise the shared term.
    async fn observe_response_term(self: &Arc<Self>, response_term: Option<Term>) {
        let Some(response_term) = response_term else {
            return;
        };
        if response_term <= self.context.term() {
            return;
        }
        // Resolve the owner at response time rather than trusting the runtime
        // captured when the operation started. A standalone operation that was
        // in flight when a supervisor attached must still reach that installed
        // owner for the higher-term transition.
        if let Some(runtime) = self.context.runtime() {
            runtime.observe_higher_term(response_term).await;
        } else {
            self.context.raise_term(response_term);
        }
    }

    // ------------------------------------------------------------------
    // Leader writes, heartbeat, and election
    // ------------------------------------------------------------------

    pub(crate) async fn leader_push(
        self: &Arc<Self>,
        leader: &State<Leader>,
        command: Command,
    ) -> Result<(), NodeStateError> {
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

        let write = self.context.writes.lock().await;
        let elected_term = leader.elected_term();
        self.replicate_locked(&write, elected_term, command, false)
            .await
            .result
    }

    /// Appends, replicates, commits, and applies the one internal no-op entry
    /// that starts this leader's term.
    async fn append_noop(
        self: &Arc<Self>,
        leader: &State<Leader>,
        write: &MutexGuard<'_, LeaderWrite>,
    ) -> ReplicationResult {
        let elected_term = leader.elected_term();
        let has_current_term_entry = {
            let _apply = self.context.lock_apply();
            if let Err(error) = self.ensure_writable_leader(elected_term) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term: None,
                };
            }
            self.context.log.last_term() >= elected_term
        };
        if has_current_term_entry {
            return ReplicationResult {
                result: Ok(()),
                highest_response_term: None,
            };
        }
        self.replicate_locked(write, elected_term, Command::Noop, true)
            .await
    }

    /// One append/replicate/commit/apply attempt.
    ///
    /// With `defer_response_terms`, a higher term reported by an append
    /// response is returned to the owning election operation instead of being
    /// applied here; the operation controls both callers and applies it once,
    /// without re-locking the transition it already holds. A higher response
    /// term still prevents the commit in both modes.
    async fn replicate_locked(
        self: &Arc<Self>,
        _write: &MutexGuard<'_, LeaderWrite>,
        elected_term: Term,
        command: Command,
        defer_response_terms: bool,
    ) -> ReplicationResult {
        let prepared = (|| -> Result<(LogIndex, AppendEntriesRequest), NodeStateError> {
            let _apply = self.context.lock_apply();
            self.ensure_writable_leader(elected_term)?;
            let index = self.context.log.append(elected_term, command)?;
            let prev_index = index
                .checked_sub(1)
                .ok_or(LogError::IndexOverflow { index })?;
            let prev_term = self
                .context
                .log
                .term_at(prev_index)
                .ok_or(NodeStateError::MissingLogEntry { index: prev_index })?;
            let entry = self
                .context
                .log
                .entry(index)
                .ok_or(NodeStateError::MissingLogEntry { index })?;
            let request = AppendEntriesRequest {
                prev_index,
                prev_term,
                entries: vec![entry],
                leader_commit: self.context.log.commit_index(),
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
        let message = ClusterMessage::new(self.context.node_id.clone(), elected_term, request);
        let observer = self.response_term_observer();
        let observed = self
            .context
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
            let _apply = self.context.lock_apply();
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
            let _apply = self.context.lock_apply();
            if let Err(error) = self.ensure_writable_leader(elected_term) {
                return ReplicationResult {
                    result: Err(error),
                    highest_response_term,
                };
            }
            self.context.log.advance_commit(index);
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
        let current = self.context.term();
        if current != elected_term {
            return Err(NodeStateError::TermChanged {
                expected: elected_term,
                current,
            });
        }
        Ok(())
    }

    /// Sends one heartbeat and returns the result plus the highest term reported
    /// by any response. The caller applies the higher-term rule.
    async fn send_heartbeat_observed(
        self: &Arc<Self>,
        leader: &State<Leader>,
    ) -> (Result<(), NodeStateError>, Option<Term>) {
        let elected_term = leader.elected_term();
        let request = {
            let _apply = self.context.lock_apply();
            HeartbeatRequest {
                last_index: self.context.log.last_index(),
                last_term: self.context.log.last_term(),
                commit_index: self.context.log.commit_index(),
            }
        };
        let message = ClusterMessage::new(self.context.node_id.clone(), elected_term, request);
        let observer = self.response_term_observer();
        let result = timeout(
            Duration::from_secs(2),
            self.context
                .cluster_nodes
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

    pub(crate) async fn leader_send_heartbeat(
        self: &Arc<Self>,
        leader: &State<Leader>,
    ) -> Result<(), NodeStateError> {
        let (result, highest_response_term) = self.send_heartbeat_observed(leader).await;
        self.observe_response_term(highest_response_term).await;
        result
    }

    /// Runs the public `State<Candidate>::start_election` operation.
    pub(crate) async fn start_election(
        self: &Arc<Self>,
        candidate: State<Candidate>,
    ) -> Result<State<Leader>, State<Follower>> {
        let write = self.context.writes.lock().await;
        let attempt = self.run_election_attempt(&candidate, &write).await;
        self.observe_response_term(attempt.highest_response_term)
            .await;
        attempt.state
    }

    /// Runs one election without applying response-term transitions.
    ///
    /// The public `State` facade observes the returned response term through
    /// the same owner rule. The countdown operation calls
    /// [`Self::run_election`] instead; it owns the write and transition locks
    /// and applies the response term directly without re-locking.
    async fn run_election_attempt(
        self: &Arc<Self>,
        candidate: &State<Candidate>,
        write: &MutexGuard<'_, LeaderWrite>,
    ) -> ElectionAttempt {
        let election_term = {
            let _guard = self.context.lock_apply();
            Term::new(
                self.context
                    .term
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_add(1),
            )
        };
        let request = self.construct_msg(VoteRequest {
            last_index: self.context.log.last_index(),
            last_term: self.context.log.last_term(),
        });
        let observer = self.response_term_observer();
        let result = timeout(
            MAX_TIMEOUT,
            self.context.cluster_nodes.ask_for_vote_observed(
                &self.context.term,
                request,
                Some(observer),
            ),
        )
        .await;
        let (transport_result, highest_response_term) = match result {
            Ok(observed) => (Some(observed.result), observed.highest_term),
            Err(_) => (None, None),
        };
        let higher_response_term = highest_response_term.filter(|term| *term > election_term);
        if higher_response_term.is_some() {
            return ElectionAttempt {
                state: Err(candidate.clone().into_follower_without_leader()),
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
                if self.context.term() == election_term {
                    let leader = candidate.clone().into_leader();
                    let noop = self.append_noop(&leader, write).await;
                    if let Some(response_term) = noop
                        .highest_response_term
                        .filter(|term| *term > election_term)
                    {
                        return ElectionAttempt {
                            state: Err(leader.into_follower_without_leader()),
                            highest_response_term: Some(response_term),
                        };
                    }
                    if let Err(error) = noop.result {
                        if leader.term() != election_term {
                            return ElectionAttempt {
                                state: Err(leader.into_follower_without_leader()),
                                highest_response_term: None,
                            };
                        }
                        warn!("[election] unable to append the leader no-op: {error}");
                    } else if leader.term() != election_term {
                        return ElectionAttempt {
                            state: Err(leader.into_follower_without_leader()),
                            highest_response_term: None,
                        };
                    }
                    Ok(leader)
                } else {
                    Err(candidate.clone().into_follower_without_leader())
                }
            }
            Some(Err(_)) | None => Err(candidate.clone().into_follower_without_leader()),
        };
        ElectionAttempt {
            state,
            highest_response_term: None,
        }
    }

    // ------------------------------------------------------------------
    // Role installation and job reconciliation
    // ------------------------------------------------------------------

    fn role_jobs(node: &Node) -> &'static [JobKey] {
        match node {
            Node::Follower(_) => &[JobKey::ElectionCountdown, JobKey::LogReplication],
            Node::Candidate(_) => &[],
            Node::Leader(_) => &[JobKey::HeartbeatPooling],
        }
    }

    /// Commits one role and reconciles the role jobs in a single place.
    ///
    /// Jobs that are not valid in the new role are stopped before the new
    /// `Node` is stored; the new role's jobs are started after it. The snapshot
    /// job is valid in every role and is never stopped here. `self_job` is the
    /// job currently executing this transition (if any): stopping it would
    /// await its own handle, so the owner skips that key. The caller returns
    /// `Control::Done` where required.
    ///
    /// A follower normally owns a countdown, but a countdown left over from a
    /// candidate/leader role may already be unwinding after a won election.
    /// Reusing that exiting driver would leave the committed follower with no
    /// live countdown once it returns `Control::Done`, so an old-role countdown
    /// is stopped before the follower commit unless the countdown itself is
    /// the job transitioning on a lost election and must continue.
    async fn commit_role_locked(
        self: &Arc<Self>,
        next: Node,
        _guard: &MutexGuard<'_, Transition>,
        self_job: Option<JobKey>,
    ) {
        let previous = self.load();
        if matches!(&*previous, Node::Candidate(_) | Node::Leader(_))
            && matches!(&next, Node::Follower(_))
            && self_job != Some(JobKey::ElectionCountdown)
        {
            self.installed()
                .job_registry
                .stop(JobKey::ElectionCountdown)
                .await;
        }
        let next_jobs = Self::role_jobs(&next);
        for key in ROLE_JOB_KEYS {
            if !next_jobs.contains(&key) && Some(key) != self_job {
                self.installed().job_registry.stop(key).await;
            }
        }
        self.installed().node.store(Arc::new(next));
        self.ensure_snapshot_job();
        let committed = self.load();
        match &*committed {
            Node::Follower(follower) => {
                self.reset_or_start_countdown();
                self.start_replication(follower);
            }
            Node::Leader(_) => {
                self.start_heartbeat();
            }
            Node::Candidate(_) => {}
        }
    }

    /// Starts the jobs for the current role.
    ///
    /// This replaces the role's running job set (and the snapshot job when it
    /// is missing), matching the supervisor's explicit start entry point.
    pub(crate) async fn start(self: &Arc<Self>) {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let current = self.load();
        match &*current {
            Node::Follower(_) => {
                for key in [JobKey::HeartbeatPooling, JobKey::LogReplication] {
                    self.installed().job_registry.stop(key).await;
                }
                self.start_countdown();
            }
            Node::Leader(_) => {
                for key in [JobKey::ElectionCountdown, JobKey::LogReplication] {
                    self.installed().job_registry.stop(key).await;
                }
                self.start_heartbeat();
            }
            Node::Candidate(_) => {}
        }
        self.ensure_snapshot_job();
    }

    fn start_replication(self: &Arc<Self>, follower: &State<Follower>) {
        let Some(leader_id) = follower.leader_id().cloned() else {
            return;
        };
        let replication = LogReplicationJob::new(Arc::downgrade(self), leader_id);
        self.installed()
            .job_registry
            .register_and_start(Arc::new(replication));
    }

    fn start_replication_if_idle(self: &Arc<Self>, follower: &State<Follower>) {
        if self
            .installed()
            .job_registry
            .is_running(JobKey::LogReplication)
        {
            return;
        }
        self.start_replication(follower);
    }

    fn reset_or_start_countdown(self: &Arc<Self>) {
        if !self.reset_countdown_if_running() {
            self.start_countdown();
        }
    }

    /// Resets the countdown only when this role already has one.
    ///
    /// Returns `false` when the caller must take the transition lock to decide
    /// whether starting a countdown is still appropriate for the installed role.
    fn reset_countdown_if_running(&self) -> bool {
        if self
            .installed()
            .job_registry
            .is_running(JobKey::ElectionCountdown)
        {
            self.installed()
                .job_registry
                .reset(JobKey::ElectionCountdown);
            true
        } else {
            false
        }
    }

    fn start_countdown(self: &Arc<Self>) {
        let job = Arc::new(ElectionCountdownJob::new(
            self.installed().config.election_timeout,
            Arc::downgrade(self),
        ));
        self.installed().job_registry.register_and_start(job);
    }

    fn start_heartbeat(self: &Arc<Self>) {
        let job = Arc::new(HeartbeatPollingJob::new(
            self.installed().config.heartbeat_period,
            Arc::downgrade(self),
        ));
        self.installed().job_registry.register_and_start(job);
    }

    fn ensure_snapshot_job(self: &Arc<Self>) {
        if self.installed().job_registry.is_running(JobKey::Snapshot) {
            return;
        }
        let job = Arc::new(SnapshotJob::new(
            self.installed().config.snapshot_interval,
            self.installed().config.snapshot_threshold,
            Arc::downgrade(self),
        ));
        self.installed().job_registry.register_and_start(job);
    }

    // ------------------------------------------------------------------
    // Supervisor operations
    // ------------------------------------------------------------------

    /// Steps down to a follower of `leader_id`.
    pub(crate) async fn step_down(
        self: &Arc<Self>,
        leader_id: NodeId,
    ) -> Result<(), SupervisorError> {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let current = self.load();
        match &*current {
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.set_leader(leader_id);
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
            Node::Candidate(candidate) => {
                let follower = candidate.clone().into_follower(leader_id);
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
            Node::Leader(leader) => {
                let next_term = Self::next_term(leader.term());
                let follower = leader.clone().into_follower(leader_id);
                self.context.raise_term(next_term);
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
        }
        Ok(())
    }

    /// Handles an inbound vote request under the transition lock.
    pub(crate) async fn process_vote_inbound(
        self: &Arc<Self>,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, SupervisorError> {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let node = self.load();
        let request_term = request.metadata.term;

        match &*node {
            Node::Follower(_) => Ok(self.process_vote(&request)?),
            Node::Candidate(candidate) if request_term > candidate.term() => {
                let follower = candidate.clone().into_follower_without_leader();
                let response = self.process_vote(&request)?;
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
                Ok(response)
            }
            Node::Candidate(_) => Ok(self.process_vote(&request)?),
            Node::Leader(leader) if request_term > leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                let response = self.process_vote(&request)?;
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
                Ok(response)
            }
            Node::Leader(leader) => Ok(ClusterMessage::new(
                leader.node_id().clone(),
                leader.term(),
                VoteResponse { voted: false },
            )),
        }
    }

    /// Handles an inbound heartbeat, including the lock-free steady-state path.
    pub(crate) async fn process_heartbeat_inbound(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;

        if let Node::Follower(follower) = &*node
            && self.heartbeat_is_steady(follower, &request)
            && Arc::ptr_eq(&node, &self.load())
            && self.reset_countdown_if_running()
        {
            return Ok(());
        }

        self.process_heartbeat_locked(request).await
    }

    async fn process_heartbeat_locked(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;
        let Metadata {
            node_id: sender,
            term: request_term,
        } = request.metadata.clone();

        let mut follower = match &*node {
            Node::Follower(follower) => {
                let before_term = follower.term();
                let before_leader = follower.leader_id();
                let mut updated = follower.clone();
                let outcome = self.apply_follower_heartbeat(&mut updated, request.clone());
                let stale_term =
                    matches!(&outcome, Err(NodeStateError::HeartbeatTermTooLow { .. }));
                let changed = updated.term() != before_term
                    || updated.leader_id().as_ref() != before_leader.as_ref();
                if changed {
                    self.commit_role_locked(Node::Follower(updated), &_guard, None)
                        .await;
                } else if !stale_term {
                    self.reset_or_start_countdown();
                    let mismatch = self.context.log.last_index() != request.last_index
                        || self.context.log.last_term() != request.last_term;
                    if mismatch {
                        self.start_replication_if_idle(&updated);
                    }
                }
                outcome?;
                return Ok(());
            }
            Node::Candidate(candidate) => candidate.clone().into_follower(sender),
            Node::Leader(leader) if request_term == leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                self.context.raise_term(Self::next_term(request_term));
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
                return Ok(());
            }
            Node::Leader(leader) => leader.clone().into_follower(sender),
        };
        let outcome = self.apply_follower_heartbeat(&mut follower, request);
        self.commit_role_locked(Node::Follower(follower), &_guard, None)
            .await;
        Ok(outcome?)
    }

    /// Handles an inbound `AppendEntries` push under the transition lock.
    pub(crate) async fn process_append_entries_inbound(
        self: &Arc<Self>,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> ClusterMessage<AppendEntriesResponse> {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let node = self.load();
        let local_id = node.node_id().clone();
        let local_term = node.term();
        if request.metadata.term < local_term {
            return ClusterMessage::new(local_id, local_term, AppendEntriesResponse::default());
        }

        let sender = request.metadata.node_id.clone();
        let request_term = request.metadata.term;

        if let Node::Leader(leader) = &*node
            && request_term == leader.term()
        {
            let follower = leader.clone().into_follower_without_leader();
            self.context.raise_term(Self::next_term(request_term));
            let response = ClusterMessage::new(
                follower.node_id().clone(),
                follower.term(),
                AppendEntriesResponse::default(),
            );
            self.commit_role_locked(Node::Follower(follower), &_guard, None)
                .await;
            return response;
        }

        let (mut follower, before) = match &*node {
            Node::Follower(follower) => (
                follower.clone(),
                Some((follower.term(), follower.leader_id().cloned())),
            ),
            Node::Candidate(candidate) => (candidate.clone().into_follower(sender.clone()), None),
            Node::Leader(leader) => (leader.clone().into_follower(sender.clone()), None),
        };
        let outcome = self.apply_follower_append_entries(&mut follower, request);
        let stale_term = matches!(&outcome, Err(NodeStateError::HeartbeatTermTooLow { .. }));
        let response = match outcome {
            Ok(response) => response,
            Err(error) => {
                if before.is_some() {
                    warn!("[append entries] request from [{sender}] rejected: {error}");
                } else {
                    warn!("[append entries] request rejected while stepping down: {error}");
                }
                ClusterMessage::new(
                    follower.node_id().clone(),
                    follower.term(),
                    AppendEntriesResponse::default(),
                )
            }
        };

        match before {
            Some((before_term, before_leader)) => {
                let changed = follower.term() != before_term
                    || follower.leader_id() != before_leader.as_ref();
                if changed {
                    self.commit_role_locked(Node::Follower(follower), &_guard, None)
                        .await;
                } else if !stale_term {
                    self.reset_or_start_countdown();
                    if !response.success && follower.leader_id() == Some(&sender) {
                        self.start_replication_if_idle(&follower);
                    }
                }
            }
            None => {
                self.commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
        }
        response
    }

    /// Serves a follower catch-up request under the transition lock.
    pub(crate) async fn handle_log_request(
        self: &Arc<Self>,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> ClusterMessage<LogReplicationResponse> {
        let transition = Arc::clone(&self.installed().transition);
        let _guard = transition.lock().await;
        let node = self.load();
        let local_id = node.node_id().clone();
        let local_term = node.term();
        let request_term = request.metadata.term;

        if request_term < local_term {
            return self.log_failure_response(local_id, local_term);
        }

        if request_term > local_term {
            let follower = match &*node {
                Node::Follower(follower) => {
                    let raised = follower.clone();
                    self.context.raise_term(request_term);
                    self.reset_or_start_countdown();
                    return self.log_failure_response(raised.node_id().clone(), raised.term());
                }
                Node::Candidate(candidate) => candidate.clone().into_follower_without_leader(),
                Node::Leader(leader) => leader.clone().into_follower_without_leader(),
            };
            self.context.raise_term(request_term);
            let response = self.log_failure_response(follower.node_id().clone(), follower.term());
            self.commit_role_locked(Node::Follower(follower), &_guard, None)
                .await;
            return response;
        }

        match &*node {
            Node::Leader(leader) => ClusterMessage::new(
                leader.node_id().clone(),
                leader.term(),
                self.serve_log_request(&request.payload),
            ),
            _ => self.log_failure_response(local_id, local_term),
        }
    }

    fn log_failure_response(
        &self,
        node_id: NodeId,
        term: Term,
    ) -> ClusterMessage<LogReplicationResponse> {
        ClusterMessage::new(
            node_id,
            term,
            LogReplicationResponse {
                success: false,
                entries: Vec::new(),
                leader_commit: self.context.log.commit_index(),
                conflict_index: None,
                conflict_term: None,
                leader_last_index: self.context.log.last_index(),
                leader_last_term: self.context.log.last_term(),
                snapshot: None,
            },
        )
    }

    fn heartbeat_is_steady(
        &self,
        follower: &State<Follower>,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> bool {
        request.metadata.term == follower.term()
            && follower.leader_id() == Some(&request.metadata.node_id)
            && self.context.log.last_index() == request.last_index
            && self.context.log.last_term() == request.last_term
            && {
                let commit = self.context.log.commit_index();
                request.commit_index.min(request.last_index) <= commit
                    && self.context.log.last_applied() >= commit
            }
    }

    fn reject_stale(node: &Node, request_metadata: &Metadata) -> Result<(), SupervisorError> {
        if request_metadata.term < node.term() {
            Err(SupervisorError::StaleHeartbeat {
                request_term: request_metadata.term,
                local_term: node.term(),
            })
        } else {
            Ok(())
        }
    }

    fn next_term(term: Term) -> Term {
        Term::new(term.get().wrapping_add(1))
    }

    // ------------------------------------------------------------------
    // Job operations: each job is a thin driver around one owner call
    // ------------------------------------------------------------------

    /// Runs one bounded election attempt for the countdown job.
    ///
    /// The owner takes the write lock before the transition lock and keeps both
    /// through the vote and the election no-op. The countdown is the job
    /// currently executing, so job reconciliation never stops it: the job
    /// returns `Control::Done` on a win and `Control::Continue` on a loss.
    pub(crate) async fn run_election(self: &Arc<Self>, context: &JobContext) -> ElectionResult {
        let write = self.context.writes.lock().await;
        if !context.is_current() {
            return ElectionResult::NotFollower;
        }
        let transition = Arc::clone(&self.installed().transition);
        let guard = transition.lock().await;
        if !context.is_current() {
            return ElectionResult::NotFollower;
        }
        let current = self.load();
        let Node::Follower(follower) = &*current else {
            return ElectionResult::NotFollower;
        };
        let follower = follower.clone();

        let candidate = follower.into_candidate();
        self.commit_role_locked(
            Node::Candidate(candidate.clone()),
            &guard,
            Some(JobKey::ElectionCountdown),
        )
        .await;

        let attempt = self.run_election_attempt(&candidate, &write).await;
        match attempt.state {
            Ok(leader) => {
                if let Err(error) = self.apply_committed() {
                    warn!("[election] unable to apply committed prefix: {error}");
                }
                self.commit_role_locked(
                    Node::Leader(leader),
                    &guard,
                    Some(JobKey::ElectionCountdown),
                )
                .await;
                ElectionResult::Won
            }
            Err(follower) => {
                if let Some(response_term) = attempt.highest_response_term {
                    let applied = self
                        .apply_higher_term_locked(
                            response_term,
                            &guard,
                            Some(JobKey::ElectionCountdown),
                        )
                        .await;
                    if !applied {
                        self.commit_role_locked(
                            Node::Follower(follower),
                            &guard,
                            Some(JobKey::ElectionCountdown),
                        )
                        .await;
                    }
                } else {
                    self.commit_role_locked(
                        Node::Follower(follower),
                        &guard,
                        Some(JobKey::ElectionCountdown),
                    )
                    .await;
                }
                ElectionResult::Lost
            }
        }
    }

    /// Sends one heartbeat for the heartbeat polling job and applies any higher
    /// response term under the transition lock.
    ///
    /// The polling job is the currently executing job, so its own
    /// response-driven step-down does not stop its driver: the owner skips it
    /// and the job returns `Control::Done`.
    pub(crate) async fn poll_heartbeat(self: &Arc<Self>, context: &JobContext) -> bool {
        if !context.is_current() {
            return true;
        }
        let node = self.load();
        let Node::Leader(leader) = &*node else {
            return true;
        };
        let (_result, highest_response_term) = self.send_heartbeat_observed(leader).await;
        if !context.is_current() {
            return true;
        }
        if let Some(response_term) = highest_response_term {
            let transition = Arc::clone(&self.installed().transition);
            let guard = transition.lock().await;
            if !context.is_current() {
                return true;
            }
            if self
                .apply_higher_term_locked(response_term, &guard, Some(JobKey::HeartbeatPooling))
                .await
            {
                return true;
            }
        }
        false
    }

    /// Runs one bounded follower catch-up round against `leader_id`.
    ///
    /// The loop is bounded by progress; liveness is checked around every
    /// network await, and the transition lock covers only the local response
    /// application after the await.
    pub(crate) async fn catch_up(
        self: &Arc<Self>,
        context: &JobContext,
        leader_id: &NodeId,
    ) -> Result<(), SupervisorError> {
        let mut state = CatchUpState::default();

        while context.is_current() {
            let Some(follower) = self.current_follower(leader_id) else {
                return Ok(());
            };
            let Some(position) = state.next_request(self.context.log.as_ref())? else {
                return Ok(());
            };
            let local_version = log_version(self.context.log.as_ref());
            let Some(response) = self.request_log(&follower, leader_id, position).await else {
                return Ok(());
            };
            if !context.is_current() {
                return Ok(());
            }

            let transition = Arc::clone(&self.installed().transition);
            let guard = transition.lock().await;
            if !context.is_current() {
                return Ok(());
            }
            let Some(follower) = self.current_follower(leader_id) else {
                return Ok(());
            };
            if response.metadata.node_id != *leader_id {
                return Ok(());
            }
            if log_version(self.context.log.as_ref()) != local_version {
                // The log changed in flight; discard the response and retry.
                state.reset();
                continue;
            }
            if self
                .apply_replication_response(&follower, position, response, &mut state, &guard)
                .await?
                == CatchUpOutcome::Done
            {
                return Ok(());
            }
        }
        Ok(())
    }

    fn current_follower(&self, leader_id: &NodeId) -> Option<State<Follower>> {
        let node = self.load();
        let Node::Follower(follower) = &*node else {
            return None;
        };
        (follower.leader_id() == Some(leader_id)).then(|| follower.clone())
    }

    async fn request_log(
        &self,
        follower: &State<Follower>,
        leader_id: &NodeId,
        (prev_index, prev_term): LogPosition,
    ) -> Option<ClusterMessage<LogReplicationResponse>> {
        let request = LogReplicationRequest {
            prev_index,
            prev_term,
            chunk_size: self.installed().config.replication_chunk_size,
        };
        let message = ClusterMessage::new(follower.node_id().clone(), follower.term(), request);
        match self
            .context
            .cluster_nodes
            .ask_for_log(leader_id.clone(), message)
            .await
        {
            Ok(response) => Some(response),
            Err(error) => {
                warn!("[log replication] request to [{leader_id}] failed: {error}");
                None
            }
        }
    }

    async fn apply_replication_response(
        self: &Arc<Self>,
        follower: &State<Follower>,
        position: LogPosition,
        response: ClusterMessage<LogReplicationResponse>,
        state: &mut CatchUpState,
        guard: &MutexGuard<'_, Transition>,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let response_term = response.metadata.term;
        if response_term < follower.term() {
            return Ok(CatchUpOutcome::Done);
        }
        // The installed node is the follower we re-checked under the lock, so
        // the single higher-term rule only raises its shared term here.
        if response_term > self.context.term() {
            self.apply_higher_term_locked(response_term, guard, None)
                .await;
        }
        let mut payload = response.payload;

        if let Some(snapshot) = payload.snapshot.take() {
            self.install_snapshot(snapshot)?;
            self.reset_or_start_countdown();
            state.reset();
            return Ok(CatchUpOutcome::Continue);
        }

        if payload.success {
            let outcome = self.apply_success(follower, position, payload)?;
            state.probe = None;
            return Ok(outcome);
        }

        self.apply_conflict(&payload, state)
    }

    fn apply_success(
        self: &Arc<Self>,
        _follower: &State<Follower>,
        (prev_index, prev_term): LogPosition,
        payload: LogReplicationResponse,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let outcome = self
            .context
            .log
            .append_entries(prev_index, prev_term, payload.entries);
        let last_matched = match outcome {
            AppendOutcome::Accepted { last_matched_index } => last_matched_index,
            AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            } => {
                return Err(SupervisorError::UnexpectedAppendRejection {
                    conflict_index,
                    conflict_term,
                });
            }
        };
        self.context
            .log
            .advance_commit(payload.leader_commit.min(last_matched));
        if payload.leader_last_index < self.context.log.last_index() {
            self.context.log.truncate_after(payload.leader_last_index)?;
        }
        self.apply_committed()?;
        self.reset_or_start_countdown();
        let caught_up = self.context.log.last_index() == payload.leader_last_index
            && self.context.log.last_term() == payload.leader_last_term;
        Ok(if caught_up {
            CatchUpOutcome::Done
        } else {
            CatchUpOutcome::Continue
        })
    }

    fn apply_conflict(
        &self,
        payload: &LogReplicationResponse,
        state: &mut CatchUpState,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let local_last = self.context.log.last_index();
        let commit = self.context.log.commit_index();
        if payload.leader_last_index < local_last {
            if payload.leader_last_index < commit {
                return Err(LogError::CommittedTruncation {
                    index: payload.leader_last_index,
                    commit_index: commit,
                }
                .into());
            }
            self.context.log.truncate_after(payload.leader_last_index)?;
            state.reset();
            return Ok(CatchUpOutcome::Continue);
        }

        let Some(conflict_index) = payload.conflict_index else {
            return Ok(CatchUpOutcome::Done);
        };
        let next_index = conflict_index.saturating_sub(1);
        if conflict_index <= commit {
            return Err(LogError::CommittedTruncation {
                index: next_index,
                commit_index: commit,
            }
            .into());
        }
        let next_term = self
            .context
            .log
            .term_at(next_index)
            .ok_or(NodeStateError::MissingLogEntry { index: next_index })?;
        state.probe = Some((next_index, next_term));
        Ok(CatchUpOutcome::Continue)
    }
}

fn log_version(log: &dyn CommandLog) -> (LogIndex, Term, LogIndex) {
    let last_index = log.last_index();
    let last_term = log.last_term();
    let snapshot_index = log
        .snapshot()
        .map_or_default(|snapshot| snapshot.last_included_index);
    (last_index, last_term, snapshot_index)
}
