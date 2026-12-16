use crate::cluster::{ClusterConfiguration, ConfigChange};
use crate::log::{CommandLog, LogError};
use crate::node_state::states::{Candidate, Follower, Leader, StateOption};
use crate::remote_node::{ClusterClient, ClusterClientError};
use crate::storage::{Storage, StorageError};
use crate::transport::model::command::{Command, CommandType};
use crate::transport::model::common::{CommitRequest, HeartbeatRequest};
use crate::transport::model::membership::{
    ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse,
};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, Key, NodeAware};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering::{Equal, Greater, Less};
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use thiserror::Error;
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
    use std::fmt::Debug;

    pub(crate) trait StateOption: Debug + Clone {}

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
    pub struct Leader;
    impl StateOption for Leader {}
}

/// A failure in a node state operation.
#[derive(Debug, Error)]
pub enum NodeStateError {
    #[error("node [{candidate_id}] not found")]
    UnknownCandidate { candidate_id: NodeId },
    #[error("node's heartbeat term [{local_term}] is greater than request's [{request_term}]")]
    HeartbeatTermTooLow { local_term: u64, request_term: u64 },
    #[error("leader's id [{sender}] from request does not match local [{leader_id}]")]
    HeartbeatLeaderMismatch { leader_id: NodeId, sender: NodeId },
    #[error("leader's id is unknown for the term [{term}]")]
    HeartbeatLeaderUnknown { term: u64 },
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
}

#[allow(private_bounds)]
#[derive(Debug, Clone)]
pub struct State<S: StateOption> {
    node_id: NodeId,
    cluster_nodes: Arc<ClusterClient>,
    log: Arc<dyn CommandLog>,
    storage: Arc<dyn Storage>,
    term: Arc<AtomicU64>,
    state: S,
}

#[allow(private_bounds)]
impl<S: StateOption> State<S> {
    pub fn new(
        node_id: NodeId,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
        storage: Arc<dyn Storage>,
    ) -> State<Follower> {
        State {
            node_id,
            cluster_nodes,
            log,
            storage,
            term: Arc::default(),
            state: Follower::default(),
        }
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn term(&self) -> u64 {
        self.term.load(Ordering::Relaxed)
    }

    fn _into<IntoState: StateOption>(self, state: IntoState) -> State<IntoState> {
        State {
            node_id: self.node_id,
            cluster_nodes: self.cluster_nodes,
            log: self.log,
            storage: self.storage,
            term: self.term,
            state,
        }
    }

    async fn _push(
        &self,
        command: Command,
        nodes_notification_fn: impl AsyncFn(
            &ClusterClient,
            ClusterMessage<Command>,
        ) -> Result<(), ClusterClientError>,
    ) -> Result<(), NodeStateError> {
        match command.get_type() {
            CommandType::Read => Ok(()),
            CommandType::Write | CommandType::Modify => {
                // FIXME [RAFTY-8] get rid of cloning
                let command_to_log = command.clone();
                self.log.push(command_to_log)?;
                // FIXME [RAFTY-9] Decouple notifications to other nodes from the thread, responsible for main logic
                let message = ClusterMessage::new(
                    self.node_id.clone(),
                    self.term.load(Ordering::Relaxed),
                    command,
                );
                nodes_notification_fn(self.cluster_nodes.as_ref(), message).await?;
                Ok(())
            }
        }
    }

    async fn _commit(
        &self,
        key: Key,
        nodes_notification_fn: impl AsyncFn(
            &ClusterClient,
            ClusterMessage<CommitRequest>,
        ) -> Result<(), ClusterClientError>,
    ) -> Result<(), NodeStateError> {
        let request = ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            CommitRequest { key: key.clone() },
        );
        // FIXME [RAFTY-9] Decouple notifications to other nodes from the thread, responsible for main logic
        nodes_notification_fn(self.cluster_nodes.as_ref(), request).await?;
        let payload = self.log.commit(key.clone())?;
        self.storage.push(key, payload)?;
        Ok(())
    }

    fn _process_vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        if !self.cluster_nodes.exists(&candidate_id) {
            return Err(NodeStateError::UnknownCandidate { candidate_id });
        }
        let current_term = self.term.fetch_max(proposed_term, Ordering::Relaxed);
        let payload = VoteResponse {
            voted: proposed_term > current_term,
        };
        Ok(ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            payload,
        ))
    }

    fn _construct_msg<T>(&self, payload: T) -> ClusterMessage<T> {
        ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            payload,
        )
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
        let current_term = self.term.load(Ordering::Relaxed);
        let ack = if request.metadata.term < current_term {
            ConfigurationAck::rejected(
                self.configuration().index,
                format!(
                    "stale term: message term {} < local term {current_term}",
                    request.metadata.term
                ),
            )
        } else {
            self.term
                .fetch_max(request.metadata.term, Ordering::Relaxed);
            self.cluster_nodes.install_configuration(request).await
        };
        ClusterMessage::new(self.node_id.clone(), self.term.load(Ordering::Relaxed), ack)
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

    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        self._push(command, async |_, _| Ok(())).await
    }

    pub async fn commit(&self, key: Key) -> Result<(), NodeStateError> {
        self._commit(key, async |_, _| Ok(())).await
    }

    pub fn process_vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        self._process_vote(candidate_id, proposed_term)
    }

    /// Required by supervisor which builds
    /// [`crate::job::log_replication::LogReplicationJob`] which requires
    /// original reference rather than a snapshot.
    pub(crate) fn term_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.term)
    }

    /// Merges the heartbeat's term and records its sender as the leader.
    #[rustfmt::skip]
    pub fn process_heartbeat(&mut self, request: ClusterMessage<HeartbeatRequest>) -> Result<(), NodeStateError> {
        let previous_term = self
            .term
            .fetch_max(request.metadata.term, Ordering::Relaxed);
        match (previous_term.cmp(&request.metadata.term), &self.state.leader_id) {
            (Greater, _) => {
                let req_term = request.metadata.term;
                return Err(NodeStateError::HeartbeatTermTooLow {
                    local_term: previous_term,
                    request_term: req_term,
                });
            }
            (Equal, Some(leader_id)) if leader_id != request.node_id() => {
                let req_node_id = request.node_id();
                return Err(NodeStateError::HeartbeatLeaderMismatch {
                    leader_id: leader_id.clone(),
                    sender: req_node_id.clone(),
                });
            }
            (Equal, Some(_)) => {}
            (Equal, None) => {
                return Err(NodeStateError::HeartbeatLeaderUnknown { term: previous_term });
            }
            (Less, _) => self.set_leader(request.node_id().clone()),
        }
        Ok(())
    }

    #[allow(unused)]
    async fn replicate_log(_since: DateTime<Utc>) {
        todo!()
    }
}

const MAX_TIMEOUT: Duration = Duration::from_millis(500);

impl State<Candidate> {
    pub fn into_leader(self) -> State<Leader> {
        self._into(Leader)
    }

    pub fn into_follower(self, leader_id: NodeId) -> State<Follower> {
        self._into(Follower::new(leader_id))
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
        let election_term = self.term.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        let request = ClusterMessage::new(self.node_id.clone(), election_term, VoteRequest);
        let result = timeout(
            MAX_TIMEOUT,
            self.cluster_nodes.ask_for_vote(&self.term, request),
        )
        .await;
        match result {
            Ok(Ok(_)) => {
                // The replies were counted against `election_term`. A vote
                // request for a higher term may have been handled concurrently;
                // let it land before committing, then refuse a win that the
                // node no longer holds.
                tokio::task::yield_now().await;
                if self.term.load(Ordering::Relaxed) == election_term {
                    Ok(self.into_leader())
                } else {
                    Err(self._into(Follower { leader_id: None }))
                }
            }
            Ok(Err(_)) | Err(_) => Err(self._into(Follower { leader_id: None })),
        }
    }

    pub fn process_vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>, NodeStateError> {
        self._process_vote(candidate_id, proposed_term)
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

    pub async fn push(&self, command: Command) -> Result<(), NodeStateError> {
        self._push(command, ClusterClient::push).await
    }

    pub async fn commit(&self, key: Key) -> Result<(), NodeStateError> {
        self._commit(key, ClusterClient::commit).await
    }

    pub async fn send_heartbeat(&self) -> Result<(), NodeStateError> {
        let request = HeartbeatRequest {
            timestamp: Utc::now(),
            last_change: self.log.get_last_change().unwrap_or_default(),
        };
        let message = ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            request,
        );
        timeout(
            Duration::from_secs(2),
            self.cluster_nodes.heartbeat(message),
        )
        .await
        .map_err(NodeStateError::HeartbeatTimedOut)??;
        Ok(())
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

        if let Some(member) = current.get(&payload.node_id) {
            if member.address != payload.address {
                return Ok(self._join_response(JoinResponse::Rejected {
                    reason: format!(
                        "node [{}] is already a member at [{}]; address changes require remove + add",
                        payload.node_id, member.address
                    ),
                }));
            }
            return Ok(self._join_response(JoinResponse::Accepted {
                leader_id: self.node_id.clone(),
                configuration: (*current).clone(),
                voter: member.is_voter(),
            }));
        }

        let next = self
            .cluster_nodes
            .change_configuration(
                ConfigChange::AddLearner {
                    node_id: payload.node_id.clone(),
                    address: payload.address.clone(),
                },
                self.term(),
            )
            .await?;

        Ok(self._join_response(JoinResponse::Accepted {
            leader_id: self.node_id.clone(),
            configuration: (*next).clone(),
            voter: false,
        }))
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
        Ok(self
            .cluster_nodes
            .change_configuration(ConfigChange::Promote { node_id }, self.term())
            .await?)
    }

    /// Removes a member and replicates the new configuration.
    pub async fn remove_member(
        &self,
        node_id: NodeId,
    ) -> Result<Arc<ClusterConfiguration>, NodeStateError> {
        if node_id == self.node_id {
            return Err(NodeStateError::LeaderCannotRemoveItself);
        }
        Ok(self
            .cluster_nodes
            .change_configuration(ConfigChange::Remove { node_id }, self.term())
            .await?)
    }
}
