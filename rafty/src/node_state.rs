//! Typed node roles and their pure transitions.
//!
//! A [`State<S>`] is the value a caller observes after matching the shared
//! [`Node`]. It carries the role marker and the role-owned data (the follower's
//! recorded leader and the leader's elected term) next to one shared
//! `NodeContext` handle. The context is the node-scoped core owned by the
//! `NodeRuntime`, the single
//! operation owner: it bundles the consensus handles and locks, and every state
//! derived from the same node reaches the same runtime through it.
//!
//! The public operation methods below are thin facades. Their consensus logic
//! lives in `NodeRuntime`; the state never performs an RPC, mutates shared
//! consensus state on its own, or decides which jobs follow a role change.
//! `into_*` conversions stay pure.

use crate::cluster::ClusterConfiguration;
use crate::job::runtime::{NodeContext, NodeRuntime};
use crate::log::LogError;
use crate::node_state::states::{Candidate, Follower, Leader, StateOption};
use crate::remote_node::{ClusterClient, ClusterClientError};
use crate::storage::StorageError;
use crate::transport::model::Key;
use crate::transport::model::command::{Command, Payload};
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{AppendEntriesRequest, AppendEntriesResponse};
use crate::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Term};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::Arc;
use thiserror::Error;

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
    HeartbeatTermTooLow { local_term: Term, request_term: Term },
    // FIXME get rid of it
    #[error("command [{command}] is not supported")]
    UnsupportedCommand { command: &'static str },
    #[error("node [{node_id}] is not the leader")]
    NotLeader { node_id: NodeId },
    #[error("term changed from [{expected}] to [{current}] while the write was in flight")]
    TermChanged { expected: Term, current: Term },
    #[error("leader for term [{term}] has no committed entry at [{commit_index}] yet; retry the read")]
    ReadIndexNotReady { term: Term, commit_index: LogIndex },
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

    pub fn apply_configuration(
        &self,
        request: &ClusterMessage<ConfigurationBroadcast>,
    ) -> ClusterMessage<ConfigurationAck> {
        match self {
            Node::Follower(state) => state.apply_configuration(request),
            Node::Candidate(state) => state.apply_configuration(request),
            Node::Leader(state) => state.apply_configuration(request),
        }
    }

    /// The shared runtime context that every state of this node points at.
    pub(crate) fn context(&self) -> &Arc<NodeContext> {
        match self {
            Node::Follower(state) => state.context(),
            Node::Candidate(state) => state.context(),
            Node::Leader(state) => state.context(),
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
}

/// Marker payload for the mutex that serializes applying and snapshots.
#[derive(Debug, Default)]
pub struct ApplySnapshot;

/// Marker payload for the mutex that serializes leader writes.
#[derive(Debug, Default)]
pub struct LeaderWrite;

/// A typed role value plus the one shared context that reaches its owner.
///
/// The state itself owns only `S` (plus the node identity through the shared
/// context). All consensus handles and locks live in the `NodeRuntime`.
#[allow(private_bounds)]
#[derive(Debug, Clone)]
pub struct State<S: StateOption> {
    pub(crate) context: Arc<NodeContext>,
    state: S,
}

#[allow(private_bounds)]
impl<S: StateOption> State<S> {
    /// Creates the initial follower state.
    ///
    /// This constructs a standalone runtime mode: the state shares the supplied
    /// handles and locks, but no installed node slot or job registry exists
    /// until a `NodeSupervisor` is constructed for it. The apply/snapshot,
    /// leader-write, and cluster/log/storage handles are caller-owned and must
    /// be the same allocations for every state derived from this node.
    pub fn new(context: Arc<NodeContext>) -> State<Follower> {
        State {
            context,
            state: Follower::default(),
        }
    }

    pub fn node_id(&self) -> &NodeId {
        self.context.node_id()
    }

    pub fn term(&self) -> Term {
        self.context.term()
    }

    fn _into<IntoState: StateOption>(self, state: IntoState) -> State<IntoState> {
        State {
            context: self.context,
            state,
        }
    }

    /// The shared runtime handle that owns this node's consensus operations.
    pub(crate) fn runtime(&self) -> Arc<NodeRuntime> {
        self.context.runtime_or_standalone()
    }

    pub(crate) fn context(&self) -> &Arc<NodeContext> {
        &self.context
    }

    pub fn cluster_nodes(&self) -> Arc<ClusterClient> {
        Arc::clone(&self.context.cluster_nodes)
    }

    pub fn configuration(&self) -> Arc<ClusterConfiguration> {
        self.context.cluster_nodes.configuration()
    }

    /// Applies a configuration entry received from the leader.
    ///
    /// Stale-term messages are rejected; the configuration itself is applied atomically
    /// and is idempotent under retries (see [`ClusterClient::install_configuration`]).
    pub fn apply_configuration(
        &self,
        request: &ClusterMessage<ConfigurationBroadcast>,
    ) -> ClusterMessage<ConfigurationAck> {
        self.runtime().apply_configuration(request)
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
    pub fn handle_join(&self, request: ClusterMessage<JoinRequest>) -> ClusterMessage<JoinResponse> {
        self.runtime().follower_handle_join(self, request)
    }

    /// A follower does not accept client writes.
    ///
    /// `Get` remains a no-op in the write path; reserved `Update` and the
    /// internal election `Noop` are unsupported; write commands are rejected
    /// because only the leader may append them.
    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        self.runtime().follower_push(command)
    }

    pub fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        self.runtime().process_vote(&request)
    }

    /// Applies a leader heartbeat: term/leader bookkeeping plus commit
    /// advancement and apply when the heartbeat's log position matches.
    ///
    /// A heartbeat whose `(last_index, last_term)` differs leaves the commit
    /// index alone; the supervisor decides whether to start the catch-up round.
    pub fn process_heartbeat(&mut self, request: ClusterMessage<HeartbeatRequest>) -> Result<(), NodeStateError> {
        self.runtime().apply_follower_heartbeat(self, request)
    }

    /// Applies a leader `AppendEntries` push: term/leader bookkeeping and the
    /// prefix-checked log append. A non-stale request (request term at least the
    /// local term) records its sender as leader; only a lower term is rejected.
    pub fn process_append_entries(
        &mut self,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, NodeStateError> {
        self.runtime().apply_follower_append_entries(self, request)
    }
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

    pub fn handle_join(&self, _request: ClusterMessage<JoinRequest>) -> ClusterMessage<JoinResponse> {
        let runtime = self.runtime();
        runtime.candidate_handle_join()
    }

    /// Runs one election and returns the resulting role value.
    ///
    /// When a supervisor is installed, an outbound response with a higher term
    /// is applied by the owner under the shared transition lock (a candidate
    /// steps down to a leaderless follower at the reported term; a standalone
    /// state only raises its shared term). The winning leader state is returned
    /// to the caller; the countdown job commits it through the same owner.
    pub async fn start_election(self) -> Result<State<Leader>, State<Follower>> {
        let runtime = self.runtime();
        runtime.start_election(self).await
    }

    pub fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        let runtime = self.runtime();
        runtime.process_vote(&request)
    }
}

impl State<Leader> {
    pub(crate) fn elected_term(&self) -> Term {
        self.state.elected_term
    }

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
    /// The consensus workflow is owned by the node runtime, which serializes
    /// writes, uses the term this leader was elected in, and applies the
    /// documented term fence and commit/apply rules.
    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        let runtime = self.runtime();
        runtime.leader_push(self, command).await
    }

    /// Establishes a linearizable read point for this leader.
    ///
    /// This is the read-index barrier: the leader must have committed an entry
    /// from the term it was elected in (the election no-op, or a later write),
    /// captures its current commit index as the read index, confirms with a
    /// quorum of voters that it still holds leadership for that term using a
    /// heartbeat round, and waits until local apply covers the read index.
    /// The returned index is the point every read must observe.
    ///
    /// A missing current-term commit, a higher term observed during the round,
    /// a term change while the read is in flight, a missing quorum, or an apply
    /// failure is returned as an error; no stale value is served in those
    /// cases. Callers that want a value should use
    /// [`State::<Leader>::linearizable_get`].
    pub async fn read_index(&self) -> Result<LogIndex, NodeStateError> {
        self.runtime().leader_read_index(self).await
    }

    /// Performs a linearizable read of one key.
    ///
    /// Runs [`State::<Leader>::read_index`] first and only then reads the
    /// materialized value under the shared apply lock, so it never returns a
    /// value from an applied index below the read index. `None` means the key
    /// is absent at the established read point.
    pub async fn linearizable_get(&self, key: Key) -> Result<Option<Payload>, NodeStateError> {
        self.runtime().leader_linearizable_get(self, key).await
    }

    /// Sends one heartbeat carrying this leader's elected term and its current
    /// log position/commit index.
    pub async fn send_heartbeat(&self) -> Result<(), NodeStateError> {
        let runtime = self.runtime();
        runtime.leader_send_heartbeat(self).await
    }

    /// Admits a node as a learner and replicates the new configuration.
    ///
    /// The learner starts receiving log entries immediately, but it does not vote until
    /// [`State::<Leader>::promote_member`] is called after it has caught up.
    pub async fn handle_join(
        &self,
        request: ClusterMessage<JoinRequest>,
    ) -> Result<ClusterMessage<JoinResponse>, NodeStateError> {
        let runtime = self.runtime();
        runtime.leader_handle_join(request).await
    }

    /// Promotes a caught-up learner to a voter.
    pub async fn promote_member(&self, node_id: NodeId) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        let runtime = self.runtime();
        runtime.promote_member(node_id).await
    }

    /// Removes a member and replicates the new configuration.
    pub async fn remove_member(&self, node_id: NodeId) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        let runtime = self.runtime();
        runtime.remove_member(node_id).await
    }
}
