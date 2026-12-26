//! Inbound node operations and explicit transitions.
//!
//! `NodeSupervisor` owns the orchestration of inbound vote, heartbeat, append,
//! and log-request handling, as well as explicit role transitions. The shared
//! handles, locks, and message-application operations live in the crate-private
//! `NodeRuntime`; built-in jobs own their own bounded workflows.

use crate::job::registry::JobRegistry;
use crate::job::runtime::NodeRuntime;
use crate::log::{CommandLog, LogError};
use crate::node_state::{Node, NodeId, NodeStateError, State, states::Follower};
use crate::remote_node::ClusterClient;
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Metadata, Term};
use arc_swap::ArcSwap;
use log::warn;
use std::ops::Mul;
use std::range::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Range of randomized `Duration` used by the election countdown.
    pub election_timeout: RangeInclusive<Duration>,
    /// Period between leader heartbeats.
    pub heartbeat_period: Duration,
    /// Number of commands requested per log-replication round.
    pub replication_chunk_size: usize,
    /// Take a snapshot once `last_applied - snapshot_index >= threshold`.
    pub snapshot_threshold: u64,
    /// Period of the snapshot threshold check.
    pub snapshot_interval: Duration,
}

/// Marker payload for the mutex that serializes writes to the shared [`Node`].
#[derive(Debug, Default)]
pub struct Transition;

impl Default for NodeConfig {
    fn default() -> Self {
        let heartbeat_period = Duration::from_millis(50);
        Self {
            election_timeout: (heartbeat_period.mul(3)..=heartbeat_period.mul(6)).into(),
            heartbeat_period,
            replication_chunk_size: 1000,
            snapshot_threshold: 1000,
            snapshot_interval: Duration::from_secs(1),
        }
    }
}

/// A failure in a supervised state transition or inbound RPC.
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("request's heartbeat term {request_term} is lower than node's term {local_term}")]
    StaleHeartbeat {
        request_term: Term,
        local_term: Term,
    },
    #[error(
        "leader confirmed entries that the local log rejected at [{conflict_index}] term [{conflict_term}]"
    )]
    UnexpectedAppendRejection {
        conflict_index: LogIndex,
        conflict_term: Term,
    },
    #[error(transparent)]
    Node(#[from] NodeStateError),
    #[error(transparent)]
    Log(#[from] LogError),
}

/// The public boundary for inbound RPCs, explicit transitions, and snapshots.
///
/// The supervisor orchestrates an operation using the shared handles and
/// message-application operations on the crate-private `NodeRuntime`, and
/// commits the resulting role through the runtime's single reconciliation path.
#[derive(Debug)]
pub struct NodeSupervisor {
    runtime: Arc<NodeRuntime>,
}

impl NodeSupervisor {
    /// Creates a supervisor for `node`.
    ///
    /// The state stored in `node` must have been built with the same
    /// `cluster_nodes` and `log` handles passed here (the supervisor verifies
    /// this). The supervisor binds the one shared runtime context to the
    /// states already stored in the handle; every state derived from this node
    /// then reaches the same owner. The attachment is one-shot for the node's
    /// lifetime: a second supervisor for the same node panics, even after the
    /// first supervisor is dropped.
    ///
    /// # Panics
    ///
    /// Panics when a supervisor has already been attached to the node, or when
    /// the supplied cluster client/log are not the handles the state was built
    /// with.
    pub fn new(
        node: Arc<ArcSwap<Node>>,
        jobs: Arc<JobRegistry>,
        config: Arc<NodeConfig>,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
        transition: Arc<Mutex<Transition>>,
    ) -> Arc<Self> {
        let loaded = node.load_full();
        let context = Arc::clone(loaded.context());
        assert!(
            Arc::ptr_eq(&context.cluster_nodes, &cluster_nodes),
            "NodeSupervisor::new must receive the same ClusterClient the state was built with"
        );
        assert!(
            Arc::ptr_eq(&context.log, &log),
            "NodeSupervisor::new must receive the same CommandLog the state was built with"
        );
        let runtime = NodeRuntime::attach(context, node, jobs, config, transition);
        Arc::new(Self { runtime })
    }

    pub fn load(&self) -> Arc<Node> {
        self.runtime.load()
    }

    /// Starts the jobs for the current role.
    pub async fn start(&self) -> Result<(), SupervisorError> {
        self.runtime.start().await;
        Ok(())
    }

    /// Steps down to a follower of `leader_id`.
    pub async fn step_down(&self, leader_id: NodeId) -> Result<(), SupervisorError> {
        let transition = Arc::clone(self.runtime.transition());
        let _guard = transition.lock().await;
        let current = self.load();
        match &*current {
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.set_leader(leader_id);
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
            Node::Candidate(candidate) => {
                let follower = candidate.clone().into_follower(leader_id);
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
            Node::Leader(leader) => {
                let next_term = Self::next_term(leader.term());
                let follower = leader.clone().into_follower(leader_id);
                self.runtime.raise_term(next_term);
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
        }
        Ok(())
    }

    /// Handles an inbound vote request.
    pub async fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, SupervisorError> {
        let transition = Arc::clone(self.runtime.transition());
        let _guard = transition.lock().await;
        let node = self.load();
        let request_term = request.metadata.term;

        match &*node {
            Node::Follower(follower) => Ok(follower.process_vote(request)?),
            Node::Candidate(candidate) if request_term > candidate.term() => {
                let follower = candidate.clone().into_follower_without_leader();
                let response = follower.process_vote(request)?;
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
                Ok(response)
            }
            Node::Candidate(candidate) => Ok(candidate.process_vote(request)?),
            Node::Leader(leader) if request_term > leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                let response = follower.process_vote(request)?;
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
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

    /// Handles an inbound heartbeat.
    pub async fn process_heartbeat(
        &self,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;

        if let Node::Follower(follower) = &*node
            && self.heartbeat_is_steady(follower, &request)
            && Arc::ptr_eq(&node, &self.load())
            && self.runtime.reset_countdown_if_running()
        {
            return Ok(());
        }

        self.process_heartbeat_locked(request).await
    }

    async fn process_heartbeat_locked(
        &self,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let transition = Arc::clone(self.runtime.transition());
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
                let outcome = updated.process_heartbeat(request.clone());
                let stale_term =
                    matches!(&outcome, Err(NodeStateError::HeartbeatTermTooLow { .. }));
                let changed = updated.term() != before_term
                    || updated.leader_id().as_ref() != before_leader.as_ref();
                if changed {
                    self.runtime
                        .commit_role_locked(Node::Follower(updated), &_guard, None)
                        .await;
                } else if !stale_term {
                    self.runtime.reset_or_start_countdown();
                    let mismatch = self.runtime.context().log.last_index() != request.last_index
                        || self.runtime.context().log.last_term() != request.last_term;
                    if mismatch {
                        self.runtime.start_replication_if_idle(&updated);
                    }
                }
                outcome?;
                return Ok(());
            }
            Node::Candidate(candidate) => candidate.clone().into_follower(sender),
            Node::Leader(leader) if request_term == leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                self.runtime.raise_term(Self::next_term(request_term));
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
                return Ok(());
            }
            Node::Leader(leader) => leader.clone().into_follower(sender),
        };
        let outcome = follower.process_heartbeat(request);
        self.runtime
            .commit_role_locked(Node::Follower(follower), &_guard, None)
            .await;
        Ok(outcome?)
    }

    /// Handles an inbound `AppendEntries` push.
    pub async fn process_append_entries(
        &self,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> ClusterMessage<AppendEntriesResponse> {
        let transition = Arc::clone(self.runtime.transition());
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
            self.runtime.raise_term(Self::next_term(request_term));
            let response = ClusterMessage::new(
                follower.node_id().clone(),
                follower.term(),
                AppendEntriesResponse::default(),
            );
            self.runtime
                .commit_role_locked(Node::Follower(follower), &_guard, None)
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
        let outcome = follower.process_append_entries(request);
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
                    self.runtime
                        .commit_role_locked(Node::Follower(follower), &_guard, None)
                        .await;
                } else if !stale_term {
                    self.runtime.reset_or_start_countdown();
                    if !response.success && follower.leader_id() == Some(&sender) {
                        self.runtime.start_replication_if_idle(&follower);
                    }
                }
            }
            None => {
                self.runtime
                    .commit_role_locked(Node::Follower(follower), &_guard, None)
                    .await;
            }
        }
        response
    }

    /// Serves a follower catch-up request.
    pub async fn handle_log_request(
        &self,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> ClusterMessage<LogReplicationResponse> {
        let transition = Arc::clone(self.runtime.transition());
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
                    self.runtime.raise_term(request_term);
                    self.runtime.reset_or_start_countdown();
                    return self.log_failure_response(raised.node_id().clone(), raised.term());
                }
                Node::Candidate(candidate) => candidate.clone().into_follower_without_leader(),
                Node::Leader(leader) => leader.clone().into_follower_without_leader(),
            };
            self.runtime.raise_term(request_term);
            let response = self.log_failure_response(follower.node_id().clone(), follower.term());
            self.runtime
                .commit_role_locked(Node::Follower(follower), &_guard, None)
                .await;
            return response;
        }

        match &*node {
            Node::Leader(leader) => ClusterMessage::new(
                leader.node_id().clone(),
                leader.term(),
                self.runtime.serve_log_request(&request.payload),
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
                leader_commit: self.runtime.context().log.commit_index(),
                conflict_index: None,
                conflict_term: None,
                leader_last_index: self.runtime.context().log.last_index(),
                leader_last_term: self.runtime.context().log.last_term(),
                snapshot: None,
            },
        )
    }

    /// Takes a snapshot at the current applied index.
    pub fn snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        Ok(self.runtime.take_snapshot(None)?)
    }

    /// Takes a snapshot when the configured threshold is reached.
    pub fn maybe_snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        let threshold = self.runtime.config().snapshot_threshold;
        Ok(self.runtime.take_snapshot(Some(threshold))?)
    }

    fn heartbeat_is_steady(
        &self,
        follower: &State<Follower>,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> bool {
        request.metadata.term == follower.term()
            && follower.leader_id() == Some(&request.metadata.node_id)
            && self.runtime.context().log.last_index() == request.last_index
            && self.runtime.context().log.last_term() == request.last_term
            && {
                let commit = self.runtime.context().log.commit_index();
                request.commit_index.min(request.last_index) <= commit
                    && self.runtime.context().log.last_applied() >= commit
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
}
