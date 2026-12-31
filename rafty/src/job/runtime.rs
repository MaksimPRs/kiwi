//! The shared handles and consensus operations for one node.
//!
//! `NodeRuntime` holds the node-scoped consensus handles and locks and owns the
//! operation logic. It also provides the single role-commit path. The election,
//! heartbeat, catch-up, and snapshot workflows remain in their jobs; inbound
//! RPC orchestration remains in `NodeSupervisor`.
//! [`State`] values hold one shared `NodeContext` pointing at the same runtime
//! and delegate their public operations here. A state constructed before a
//! supervisor exists runs in the explicit standalone mode: it can apply messages
//! and run operations on the shared handles, but it  has no installed node slot
//! and therefore never installs or transitions a node.

use crate::cluster::{ClusterConfiguration, ConfigChange};
use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobKey, JobRegistry};
use crate::job::snapshot::SnapshotJob;
use crate::log::{AppendOutcome, CommandLog, LogError, LogSnapshot};
use crate::node_state::{
    ApplySnapshot, LeaderWrite, Node, NodeId, NodeStateError, State,
    states::{Candidate, Follower, Leader},
};
use crate::remote_node::{ClusterClient, ResponseTermObserver};
use crate::storage::Storage;
use crate::supervisor::{NodeConfig, Transition};
use crate::transport::model::Key;
use crate::transport::model::command::{Command, Payload};
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Metadata, NodeAware, Term};
use arc_swap::ArcSwap;
use futures::future::BoxFuture;
use log::warn;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, OnceLock, Weak};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::MutexGuard;
use tokio::time::timeout;

const MAX_TIMEOUT: Duration = Duration::from_millis(500);

/// The node-scoped handles and locks shared by every state derived from one
/// node, plus the single attachment through which they reach the runtime.
///
/// `NodeRuntime` owns this core while it is installed; a standalone state
/// shares the same core without an installed node slot. The attachment is
/// established once, when the supervisor is constructed, and is shared by
/// every state of the node. There is one supervisor attachment for the node's
/// lifetime: constructing a second supervisor for the same node panics.
#[derive(Debug)]
pub struct NodeContext {
    pub(crate) node_id: NodeId,
    pub(crate) cluster_nodes: Arc<ClusterClient>,
    pub(crate) log: Arc<dyn CommandLog>,
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) term: Arc<AtomicU64>,
    /// Serializes applying committed entries with snapshot capture/installation.
    pub(crate) apply: Arc<StdMutex<ApplySnapshot>>,
    /// Serializes leader writes so appends cannot be replicated out of order.
    pub(crate) writes: Arc<AsyncMutex<LeaderWrite>>,
    /// The one shared, one-shot attachment to the installed owner. It is
    /// established by `NodeRuntime::new` and shared by every state of the
    /// node; a second supervisor for the same node panics even after the first
    /// supervisor is dropped.
    runtime: OnceLock<Weak<NodeRuntime>>,
}

impl NodeContext {
    pub fn new(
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
            runtime: OnceLock::new(),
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

    pub(crate) fn lock_apply(&self) -> StdMutexGuard<'_, ApplySnapshot> {
        self.apply
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn attach(&self, runtime: Weak<NodeRuntime>) {
        self.runtime
            .set(runtime)
            .expect("a runtime is already attached to this node");
    }

    pub(crate) fn runtime(&self) -> Option<Arc<NodeRuntime>> {
        self.runtime.get().and_then(Weak::upgrade)
    }

    /// Returns the attached owner, or a fresh standalone-mode runtime over
    /// this context when no supervisor has been attached.
    pub(crate) fn runtime_or_standalone(self: &Arc<Self>) -> Arc<NodeRuntime> {
        if let Some(runtime) = self.runtime() {
            return runtime;
        }
        Arc::new(NodeRuntime {
            context: Arc::clone(self),
            installed: None,
        })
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
pub(crate) struct InstalledRuntime {
    pub(crate) node: Arc<ArcSwap<Node>>,
    /// Serializes writes to `node`.
    pub(crate) transition: Arc<AsyncMutex<Transition>>,
    pub(crate) job_registry: Arc<JobRegistry>,
    pub(crate) config: Arc<NodeConfig>,
}

/// The node runtime: shared consensus handles and operations over one node.
///
/// The same type serves an installed node (created by [`NodeRuntime::new`])
/// and the standalone mode used by public [`State`] operations without a
/// supervisor. Only an installed runtime has a node slot, transition lock, job
/// registry, and runtime configuration; standalone operations use only the
/// shared `NodeContext` handles and locks. The supervisor and built-in jobs own
/// their workflows; the runtime provides the operations and single role-commit
/// path they use.
#[derive(Debug)]
pub struct NodeRuntime {
    context: Arc<NodeContext>,
    installed: Option<InstalledRuntime>,
}

/// The result of one election attempt inside the owner.
///
/// The public `State` facade observes the reported response term through the
/// runtime's ordinary higher-term path. The election countdown already holds
/// the write and transition locks, so it applies the term through the
/// runtime's already-locked higher-term rule before committing the result.
pub(crate) struct ElectionAttempt {
    pub(crate) state: Result<State<Leader>, State<Follower>>,
    pub(crate) highest_response_term: Option<Term>,
}

/// Result of one leader append/replication attempt inside the owner.
struct ReplicationResult {
    result: Result<(), NodeStateError>,
    highest_response_term: Option<Term>,
}

impl NodeRuntime {
    /// Constructs the installed runtime for `node`.
    ///
    /// Creating the runtime binds every state of this node to it through the
    /// shared context.
    ///
    /// # Panics
    ///
    /// Panics when a runtime has already been attached to the node, or when
    /// the supplied cluster client/log are not the handles the state was built
    /// with.
    // FIXME remove Weak reference from Context, or even get rid of NodeContext
    // completely
    pub fn new(
        node: Arc<ArcSwap<Node>>,
        job_registry: Arc<JobRegistry>,
        config: Arc<NodeConfig>,
        transition: Arc<AsyncMutex<Transition>>,
    ) -> Arc<Self> {
        let context = Arc::clone(node.load_full().context());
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

    pub(crate) fn context(&self) -> &Arc<NodeContext> {
        &self.context
    }

    pub(crate) fn config(&self) -> &Arc<NodeConfig> {
        &self.installed().config
    }

    pub(crate) fn transition(&self) -> &Arc<AsyncMutex<Transition>> {
        &self.installed().transition
    }

    pub(crate) async fn lock_leader_writes(&self) -> MutexGuard<'_, LeaderWrite> {
        self.context.writes.lock().await
    }

    pub(crate) fn raise_term(&self, term: Term) -> Term {
        self.context.raise_term(term)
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
    fn apply_committed_locked(&self, _guard: &StdMutexGuard<'_, ApplySnapshot>) -> Result<(), NodeStateError> {
        let command_log = self.context.log.as_ref();
        loop {
            let applied = command_log.last_applied();
            let commit = command_log.commit_index();
            if applied >= commit {
                return Ok(());
            }
            let index = applied
                .next()
                .ok_or(LogError::IndexOverflow { index: applied })?;
            let Some(entry) = command_log.entry(index) else {
                return Err(NodeStateError::MissingLogEntry { index });
            };
            self.context.storage.apply(&entry.command)?;
            command_log.advance_applied(index);
        }
    }

    /// Installs a leader snapshot after restoring storage from its bytes.
    ///
    /// The storage restore and log installation happen under the shared apply
    /// lock. If installation fails, the previous storage bytes are restored
    /// best-effort so the node is not left with storage ahead of its log.
    pub(crate) fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), NodeStateError> {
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
    pub(crate) fn take_snapshot(&self, threshold: Option<u64>) -> Result<Option<LogIndex>, NodeStateError> {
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
    pub(crate) fn serve_log_request(&self, request: &LogReplicationRequest) -> LogReplicationResponse {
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
        if self.context.log.last_index() == payload.last_index && self.context.log.last_term() == payload.last_term {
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
        let outcome = self
            .context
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

    pub(crate) fn apply_configuration(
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
            self.context.cluster_nodes.install_configuration(request)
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
            Some(member) if member.address != payload.address => Ok(self.construct_msg(JoinResponse::Rejected {
                reason: format!(
                    "node [{}] is already a member at [{}]; address changes require remove + add",
                    payload.node_id, member.address
                ),
            })),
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
                if let Some(runtime) = context.runtime().or_else(|| runtime.upgrade()) {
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
        let Some(installed) = &self.installed else {
            self.context.raise_term(response_term);
            return;
        };
        let transition = Arc::clone(&installed.transition);
        let _guard = transition.lock().await;
        self.apply_higher_term_locked(response_term, &_guard, None)
            .await;
    }

    /// Applies the single higher-term rule while the caller already holds the
    /// transition lock.
    ///
    /// `self_job` identifies the job currently executing this transition: a
    /// job whose own transition would stop it must not await its own handle,
    /// so the owner skips that one key. Returns whether the installed node
    /// changed term.
    pub(crate) async fn apply_higher_term_locked(
        self: &Arc<Self>,
        response_term: Term,
        _guard: &MutexGuard<'_, Transition>,
        self_job: Option<JobKey>,
    ) -> bool {
        let current = self.load();
        if response_term <= current.term() {
            return false;
        }
        self.context.raise_term(response_term);
        let new_follower = match &*current {
            Node::Follower(_) => None,
            Node::Candidate(candidate) => Some(candidate.clone().into_follower_without_leader()),
            Node::Leader(leader) => Some(leader.clone().into_follower_without_leader()),
        };
        if let Some(follower) = new_follower {
            self.commit_role_locked(Node::Follower(follower), _guard, self_job)
                .await;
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

    /// Runs the public `State<Leader>::read_index` operation.
    ///
    /// A linearizable read has to observe every write acknowledged before it
    /// started. The leader therefore:
    ///
    /// 1. requires a committed entry from its elected term. The election no-op
    ///    guarantees that such an entry exists; without it an inherited commit
    ///    index does not prove that this leader knows about all committed
    ///    entries.
    /// 2. captures the current commit index as the read index.
    /// 3. confirms with a quorum of voters, using a heartbeat round carrying
    ///    the elected term, that it is still the leader for that term. A voter
    ///    answering with another term does not count, and a higher response
    ///    term is applied through the runtime's single higher-term rule.
    /// 4. re-checks the elected term, applies committed entries under the
    ///    shared apply lock, and returns the read index only after local apply
    ///    covers it.
    ///
    /// No write mutex is taken: commit and apply are monotonic, and a read
    /// only needs to cover writes that completed before it started. A write
    /// that overlaps the read may or may not be observed; either order is
    /// linearizable. The apply lock is never held across the heartbeat await.
    pub(crate) async fn leader_read_index(
        self: &Arc<Self>,
        leader: &State<Leader>,
    ) -> Result<LogIndex, NodeStateError> {
        let elected_term = leader.elected_term();
        let (read_index, request) = {
            let _apply = self.context.lock_apply();
            self.ensure_writable_leader(elected_term)?;
            let commit_index = self.context.log.commit_index();
            if self.context.log.term_at(commit_index) != Some(elected_term) {
                return Err(NodeStateError::ReadIndexNotReady {
                    term: elected_term,
                    commit_index,
                });
            }
            let request = HeartbeatRequest {
                last_index: self.context.log.last_index(),
                last_term: self.context.log.last_term(),
                commit_index,
            };
            (commit_index, request)
        };

        let message = ClusterMessage::new(self.context.node_id.clone(), elected_term, request);
        let observer = self.response_term_observer();
        let observed = self
            .context
            .cluster_nodes
            .confirm_leadership_observed(message, elected_term, Some(observer))
            .await;
        self.observe_response_term(observed.highest_term).await;
        if let Err(error) = observed.result {
            // Report a leadership change ahead of the bare quorum failure: the
            // round may have discovered a higher term, in which case the node
            // has already stepped down and a retry must go to the new leader.
            let _apply = self.context.lock_apply();
            self.ensure_writable_leader(elected_term)?;
            return Err(error.into());
        }

        let _apply = self.context.lock_apply();
        self.ensure_writable_leader(elected_term)?;
        self.apply_committed_locked(&_apply)?;
        if self.context.log.last_applied() < read_index {
            return Err(NodeStateError::ReadIndexNotReady {
                term: elected_term,
                commit_index: self.context.log.commit_index(),
            });
        }
        Ok(read_index)
    }

    /// Runs the public `State<Leader>::linearizable_get` operation.
    ///
    /// The read-index barrier establishes the point, then the value is read
    /// under the shared apply lock so a concurrent apply or snapshot restore
    /// cannot change the state machine in the middle of the read.
    pub(crate) async fn leader_linearizable_get(
        self: &Arc<Self>,
        leader: &State<Leader>,
        key: Key,
    ) -> Result<Option<Payload>, NodeStateError> {
        self.leader_read_index(leader).await?;
        let _apply = self.context.lock_apply();
        Ok(self.context.storage.get(key)?)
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
    /// response is returned in [`ReplicationResult`] instead of being applied
    /// here, so the election countdown can apply it through the runtime's
    /// already-locked rule. A higher response term still prevents the commit
    /// in both modes.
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
    pub(crate) async fn send_heartbeat_observed(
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
            Ok(observed) => (observed.result.map_err(NodeStateError::from), observed.highest_term),
            Err(error) => (Err(NodeStateError::HeartbeatTimedOut(error)), None),
        }
    }

    pub(crate) async fn leader_send_heartbeat(self: &Arc<Self>, leader: &State<Leader>) -> Result<(), NodeStateError> {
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
    /// the runtime's higher-term path. The election countdown calls this while
    /// it holds the write and transition locks, then applies a reported term
    /// through the runtime's already-locked rule without re-locking.
    pub(crate) async fn run_election_attempt(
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
            self.context
                .cluster_nodes
                .ask_for_vote_observed(&self.context.term, request, Some(observer)),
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
                        warn!("[election] unable to append the leader no-op: {error}");
                    }
                    if leader.term() != election_term {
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
    pub(crate) async fn commit_role_locked(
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
        let new_node = Arc::new(next);
        self.installed().node.store(Arc::clone(&new_node));
        self.ensure_snapshot_job();
        match &*new_node {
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
        let _guard = self.installed().transition.lock().await;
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

    pub(crate) fn start_replication_if_idle(self: &Arc<Self>, follower: &State<Follower>) {
        if self
            .installed()
            .job_registry
            .is_running(JobKey::LogReplication)
        {
            return;
        }
        self.start_replication(follower);
    }

    pub(crate) fn reset_or_start_countdown(self: &Arc<Self>) {
        if !self.reset_countdown_if_running() {
            self.start_countdown();
        }
    }

    /// Resets the countdown only when this role already has one.
    ///
    /// Returns `false` when the caller must take the transition lock to decide
    /// whether starting a countdown is still appropriate for the installed role.
    pub(crate) fn reset_countdown_if_running(&self) -> bool {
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
            self.installed().config.heartbeat_interval,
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
}
