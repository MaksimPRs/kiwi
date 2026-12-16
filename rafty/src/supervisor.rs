//! Explicit owner of the node state machine and its background jobs.
//!
//! [`NodeSupervisor`] is the only component that replaces the shared [`Node`]
//! and starts or stops the jobs that belong to a role. The `State::into_*`
//! methods remain pure value conversions; a transition is committed by the
//! supervisor, and only after that commit does it change the job set.
//!
//! Jobs are stopped before the new state is installed, and a job that
//! triggered the transition (the election countdown) is excluded from the
//! stop list so it can finish its current `execute` and return
//! `Control::Done` itself.
//!
//! The mutex guards role changes and writes to the shared node, not reads.
//! A heartbeat that repeats the current follower's term and leader changes
//! neither, so [`NodeSupervisor::process_heartbeat`] serves it without the
//! lock.

use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobKey, JobRegistry};
use crate::log::CommandLog;
use crate::node_state::{Node, NodeId, NodeStateError, State, states::Follower};
use crate::remote_node::ClusterClient;
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::Cursor;
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, Metadata, NodeAware};
use arc_swap::ArcSwap;
use std::ops::Mul;
use std::range::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, MutexGuard};

#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Range of randomized `Duration` used by the election countdown.
    pub election_timeout: RangeInclusive<Duration>,
    /// Period between leader heartbeats.
    pub heartbeat_period: Duration,
    /// Number of commands requested per log-replication round.
    pub replication_chunk_size: usize,
}

impl Default for NodeConfig {
    fn default() -> Self {
        let heartbeat_period = Duration::from_millis(50);
        Self {
            election_timeout: (heartbeat_period.mul(3)..=heartbeat_period.mul(6)).into(),
            heartbeat_period,
            replication_chunk_size: 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElectionOutcome {
    Won,
    Lost,
    NotFollower,
}

/// A failure in a supervised state transition or inbound RPC.
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("request's heartbeat term {request_term} is lower than node's term {local_term}")]
    StaleHeartbeat { request_term: u64, local_term: u64 },
    #[error(transparent)]
    Node(#[from] NodeStateError),
}

/// Owns the shared `Node` handle, the job registry, and the role transitions.
#[derive(Debug)]
pub struct NodeSupervisor {
    node: Arc<ArcSwap<Node>>,
    job_registry: Arc<JobRegistry>,
    cluster_nodes: Arc<ClusterClient>,
    log: Arc<dyn CommandLog>,
    config: Arc<NodeConfig>,
    /// Synchronizes every writer of `node`.
    transition: Mutex<()>,
}

impl NodeSupervisor {
    pub fn new(
        node: Arc<ArcSwap<Node>>,
        jobs: Arc<JobRegistry>,
        config: Arc<NodeConfig>,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
    ) -> Self {
        Self {
            node,
            job_registry: jobs,
            cluster_nodes,
            log,
            config,
            transition: Mutex::new(()),
        }
    }

    pub fn load(&self) -> Arc<Node> {
        self.node.load_full()
    }

    /// Starts the jobs that belong to the current role.
    ///
    /// For a follower this is the election countdown; for a leader it is the
    /// heartbeat job. Starting twice replaces the previous run.
    pub async fn start(self: &Arc<Self>) -> Result<(), SupervisorError> {
        let _guard = self.transition.lock().await;
        let current = self.load();

        match &*current {
            Node::Follower(_) => {
                self.stop_jobs(&[JobKey::HeartbeatPooling, JobKey::LogReplication])
                    .await;
                self.start_countdown();
            }
            Node::Leader(_) => {
                self.stop_jobs(&[JobKey::ElectionCountdown, JobKey::LogReplication])
                    .await;
                self.start_heartbeat();
            }
            Node::Candidate(_) => {
                // A candidate has no long-running job: the election is in flight
                // in the task that entered this state.
            }
        }
        Ok(())
    }

    /// Installs a follower state known to follow `leader_id` and restarts the
    /// election countdown. Works from every role.
    ///
    /// This is the demotion path that does not need a heartbeat: a leader can
    /// yield the role without another node having to claim it.
    pub async fn step_down(self: &Arc<Self>, leader_id: NodeId) -> Result<(), SupervisorError> {
        let _guard = self.transition.lock().await;
        let current = self.load();

        match &*current {
            // The follower is updated in place: its countdown keeps running, and
            // the commit re-registers the catch-up round for the leader it
            // follows now, because the round is bound to the leader it dials.
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.set_leader(leader_id);
                self.commit_follower(follower, &_guard);
            }
            Node::Candidate(candidate) => {
                let follower = candidate.clone().into_follower(leader_id);
                self.install_follower(follower, &_guard).await;
            }
            Node::Leader(leader) => {
                let follower = leader.clone().into_follower(leader_id);
                self.install_follower(follower, &_guard).await;
            }
        }
        Ok(())
    }

    /// Handles an inbound vote request for every role.
    ///
    /// Votes take the transition lock for every role, including a follower that
    /// only advances its term: the term is what an election counts against, so
    /// a vote that slips in between the quorum and the leader install would
    /// void an election the node has already won.
    pub async fn process_vote(
        self: &Arc<Self>,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, SupervisorError> {
        let _guard = self.transition.lock().await;
        let node = self.load();
        let Metadata { node_id, term } = request.metadata;

        match &*node {
            Node::Follower(follower) => Ok(follower.process_vote(node_id, term)?),
            Node::Candidate(candidate) => Ok(candidate.process_vote(node_id, term)?),
            Node::Leader(leader) if term > leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                let response = follower.process_vote(node_id, term)?;
                self.install_follower(follower, &_guard).await;
                Ok(response)
            }
            Node::Leader(leader) => Ok(ClusterMessage::new(
                leader.node_id().clone(),
                leader.term(),
                VoteResponse { voted: false },
            )),
        }
    }

    /// Handles an inbound heartbeat for every role.
    ///
    /// A follower resets its countdown. A candidate or leader steps down when the
    /// heartbeat carries an equal or newer term, then resets the countdown.
    ///
    /// The request is pre-validated without a lock: a stale term is rejected
    /// for every role. A steady-state follower heartbeat that still belongs to
    /// the installed node then only re-arms the countdown. Everything else
    /// takes the transition lock and updates the state.
    pub async fn process_heartbeat(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;

        if let Node::Follower(follower) = &*node {
            // Steady-state heartbeat: no term, leader or log change, and the
            // validated snapshot is still the installed one.
            if !self.transition_required(follower, &request) && Arc::ptr_eq(&node, &self.load()) {
                self.reset_or_start_countdown();
                return Ok(());
            }
        }

        self.process_heartbeat_locked(request).await
    }

    async fn process_heartbeat_locked(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let _guard = self.transition.lock().await;
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;

        match &*node {
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.process_heartbeat(request)?;
                self.commit_follower(follower, &_guard);
            }
            Node::Candidate(candidate) => {
                let mut follower = candidate.clone().into_follower(request.node_id().clone());
                follower.process_heartbeat(request)?;
                self.install_follower(follower, &_guard).await;
            }
            Node::Leader(leader) => {
                let mut follower = leader.clone().into_follower(request.node_id().clone());
                follower.process_heartbeat(request)?;
                self.install_follower(follower, &_guard).await;
            }
        }
        Ok(())
    }

    /// `true` when the heartbeat changes something the shared node or the job
    /// set depends on, so serving it without the transition lock is unsafe: a
    /// new term, a different leader, or a catch-up round that has not started.
    fn transition_required(
        &self,
        follower: &State<Follower>,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> bool {
        request.metadata.term != follower.term()
            || follower.leader_id() != Some(request.node_id())
            || (!self.job_registry.is_running(JobKey::LogReplication)
                && self.local_cursor() < request.last_change)
    }

    /// Sends one heartbeat if this node is still the leader.
    ///
    /// Returns `Ok(false)` when the node has already left the leader role, so a
    /// polling job can stop. Transport errors are returned as `Err`; they are
    /// transient and must not stop the polling loop.
    pub async fn send_heartbeat(&self) -> Result<bool, SupervisorError> {
        let node = self.load();
        let Node::Leader(leader) = &*node else {
            return Ok(false);
        };
        leader.send_heartbeat().await?;
        Ok(true)
    }

    /// On success the node is a leader and the heartbeat job is running. On
    /// failure the node is a follower again. The countdown job is the caller and
    /// is deliberately absent from the stop list: it survives both outcomes
    pub(crate) async fn run_election(self: &Arc<Self>) -> ElectionOutcome {
        let _guard = self.transition.lock().await;
        let current = self.load();
        let Node::Follower(follower) = &*current else {
            return ElectionOutcome::NotFollower;
        };
        let follower = follower.clone();

        self.stop_jobs(&[JobKey::HeartbeatPooling, JobKey::LogReplication])
            .await;

        let candidate = follower.into_candidate();
        self.node
            .store(Arc::new(Node::Candidate(candidate.clone())));

        match candidate.start_election().await {
            Ok(leader) => {
                self.node.store(Arc::new(Node::Leader(leader)));
                self.start_heartbeat();
                ElectionOutcome::Won
            }
            Err(follower) => {
                self.node.store(Arc::new(Node::Follower(follower)));
                ElectionOutcome::Lost
            }
        }
    }

    /// Stops the jobs of the role the node leaves, then commits the follower.
    ///
    /// All the changes have already been applied to `follower`, a detached clone,
    /// so the stop cannot kill work the message started. The commit runs after
    /// the stop and is what starts the follower's work.
    async fn install_follower(
        self: &Arc<Self>,
        follower: State<Follower>,
        _guard: &MutexGuard<'_, ()>,
    ) {
        self.stop_jobs(&[
            JobKey::HeartbeatPooling,
            JobKey::LogReplication,
            JobKey::ElectionCountdown,
        ])
        .await;
        self.commit_follower(follower, _guard);
    }

    fn commit_follower(self: &Arc<Self>, follower: State<Follower>, _guard: &MutexGuard<()>) {
        self.node.store(Arc::new(Node::Follower(follower.clone())));
        self.reset_or_start_countdown();
        self.start_replication(&follower);
    }

    /// Starts a catch-up round against the leader `follower` follows.
    ///
    /// The round is bound to the leader it dials and to the local cursor it is
    /// created with, so starting a new one replaces any round in progress:
    /// `register_and_start` fences the old context and aborts its driver.
    fn start_replication(&self, follower: &State<Follower>) {
        let Some(leader_id) = follower.leader_id() else {
            return;
        };
        let replication = LogReplicationJob::new(
            Arc::clone(&self.cluster_nodes),
            Arc::clone(&self.log),
            self.local_cursor(),
            follower.term_handle(),
            follower.node_id().clone(),
            leader_id.clone(),
            self.config.replication_chunk_size,
        );
        self.job_registry.register_and_start(Arc::new(replication));
    }

    /// Cursor of the last local log entry, or initial value for an empty log.
    fn local_cursor(&self) -> Cursor {
        self.log.get_last_change().unwrap_or_default()
    }

    fn reject_stale(node: &Node, request_metadata: &Metadata) -> Result<(), SupervisorError> {
        let local_term = match node {
            Node::Follower(state) => state.term(),
            Node::Candidate(state) => state.term(),
            Node::Leader(state) => state.term(),
        };
        Self::reject_stale_heartbeat(local_term, request_metadata.term)
    }

    fn reject_stale_heartbeat(local_term: u64, request_term: u64) -> Result<(), SupervisorError> {
        if request_term < local_term {
            Err(SupervisorError::StaleHeartbeat {
                request_term,
                local_term,
            })
        } else {
            Ok(())
        }
    }

    fn reset_or_start_countdown(self: &Arc<Self>) {
        if self.job_registry.is_running(JobKey::ElectionCountdown) {
            self.job_registry.reset(JobKey::ElectionCountdown);
        } else {
            self.start_countdown();
        }
    }

    fn start_countdown(self: &Arc<Self>) {
        let job = Arc::new(ElectionCountdownJob::with_timeout_range(
            self.config.election_timeout,
            Arc::downgrade(self),
        ));
        self.job_registry.register_and_start(job);
    }

    fn start_heartbeat(self: &Arc<Self>) {
        let job = Arc::new(HeartbeatPollingJob::new(
            self.config.heartbeat_period,
            Arc::downgrade(self),
        ));
        self.job_registry.register_and_start(job);
    }

    async fn stop_jobs(&self, keys: &[JobKey]) {
        for &key in keys {
            self.job_registry.stop(key).await;
        }
    }
}
