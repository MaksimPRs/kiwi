//! Inbound node operations and explicit transitions.
//!
//! `NodeSupervisor` is the public boundary/driver facade. Every consensus
//! workflow, role transition, and job reconciliation is owned by the
//! crate-private `NodeRuntime`; the supervisor forwards an inbound or
//! explicit operation to that single owner.

use crate::job::registry::JobRegistry;
use crate::job::runtime::NodeRuntime;
use crate::log::{CommandLog, LogError};
use crate::node_state::{Node, NodeId, NodeStateError};
use crate::remote_node::ClusterClient;
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Term};
use arc_swap::ArcSwap;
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
/// The supervisor stores no `Node` and implements no Raft transition rule. It
/// forwards every operation to the single crate-private `NodeRuntime` owner,
/// which holds the node slot, consensus handles and locks, job registry, and
/// runtime configuration.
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
        self.runtime.step_down(leader_id).await
    }

    /// Handles an inbound vote request.
    pub async fn process_vote(
        &self,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, SupervisorError> {
        self.runtime.process_vote_inbound(request).await
    }

    /// Handles an inbound heartbeat.
    pub async fn process_heartbeat(
        &self,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        self.runtime.process_heartbeat_inbound(request).await
    }

    /// Handles an inbound `AppendEntries` push.
    pub async fn process_append_entries(
        &self,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> ClusterMessage<AppendEntriesResponse> {
        self.runtime.process_append_entries_inbound(request).await
    }

    /// Serves a follower catch-up request.
    pub async fn handle_log_request(
        &self,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> ClusterMessage<LogReplicationResponse> {
        self.runtime.handle_log_request(request).await
    }

    /// Takes a snapshot at the current applied index.
    pub fn snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        Ok(self.runtime.take_snapshot(None)?)
    }

    /// Takes a snapshot when the configured threshold is reached.
    pub fn maybe_snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        let threshold = self.runtime.snapshot_threshold();
        Ok(self.runtime.take_snapshot(Some(threshold))?)
    }
}
