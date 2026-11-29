//! Explicit owner of the node state machine and its background jobs.
//!
//! [`NodeSupervisor`] is the only component that replaces the shared [`Node`]
//! and starts or stops the jobs that belong to a role. The `State::into_*`
//! methods remain pure value conversions; a transition is committed by the
//! supervisor, and only after that commit does it change the job set.
//!
//! Transitions are serialized by an async mutex. Jobs are stopped before the
//! new state is installed, and a job that triggered the transition (the
//! election countdown) is excluded from the stop list so it can finish its
//! current `execute` and return `Control::Done` itself.
//!
//! The mutex guards role changes and writes to the shared node, not reads.
//! A heartbeat that repeats the current follower's term and leader changes
//! neither, so [`NodeSupervisor::process_heartbeat`] serves it without the
//! lock.

use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::registry::{JobKey, JobRegistry};
use crate::node_state::states::{Candidate, Leader, StateOption};
use crate::node_state::{Node, NodeId, State, states::Follower};
use crate::transport::model::ClusterMessage;
use crate::transport::model::common::HeartbeatRequest;
use anyhow::{Result, anyhow};
use arc_swap::ArcSwap;
use std::ops::Mul;
use std::range::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Tuning knobs for the jobs owned by [`NodeSupervisor`].
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Random range used by the election countdown.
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
            replication_chunk_size: State::<Follower>::LOG_REPLICATION_CHUNK_SIZE,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElectionOutcome {
    Won,
    Lost,
    NotFollower,
}

/// Owns the shared `Node` handle, the job registry, and the role transitions.
#[derive(Debug)]
pub struct NodeSupervisor {
    node: Arc<ArcSwap<Node>>,
    job_registry: Arc<JobRegistry>,
    config: NodeConfig,
    /// Serializes every writer of `node`. Holding this across the election
    /// network round-trip is intentional: a heartbeat-driven step-down must not
    /// interleave with an election that is about to install a leader.
    transition: Mutex<()>,
}

impl NodeSupervisor {
    /// Wraps a shared node handle and the job registry that must back it.
    ///
    /// Both dependencies are supplied by the caller and are not exposed again:
    /// keep the `Arc`s you injected when you need to read the node or inspect
    /// jobs. The caller must call [`NodeSupervisor::start`] to install the
    /// jobs of the initial role.
    pub fn new(node: Arc<ArcSwap<Node>>, jobs: Arc<JobRegistry>, config: NodeConfig) -> Arc<Self> {
        Arc::new(Self {
            node,
            job_registry: jobs,
            config,
            transition: Mutex::new(()),
        })
    }

    /// Reads the current node. The returned `Arc` is independent of the
    /// `ArcSwap` guard, so it is safe to hold across an `await`.
    pub fn load(&self) -> Arc<Node> {
        self.node.load_full()
    }

    /// Starts the jobs that belong to the current role.
    ///
    /// For a follower this is the election countdown; for a leader it is the
    /// heartbeat job. Starting twice replaces the previous installation.
    pub async fn start(self: &Arc<Self>) -> Result<()> {
        let _guard = self.transition.lock().await;
        let current = self.load();

        match &*current {
            Node::Follower(_) => {
                self.stop_jobs(&[JobKey::HeartbeatPooling, JobKey::LogReplication], None)
                    .await;
                self.start_countdown();
            }
            Node::Leader(_) => {
                self.stop_jobs(&[JobKey::ElectionCountdown, JobKey::LogReplication], None)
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

    /// Runs one election from the current follower state.
    ///
    /// On success the node is a leader and the heartbeat job is running. On
    /// failure the node is a follower again and a fresh countdown is scheduled.
    pub async fn campaign(self: &Arc<Self>) -> Result<()> {
        match self.run_election(None).await {
            ElectionOutcome::Won => Ok(()),
            ElectionOutcome::Lost => Err(anyhow!("election failed")),
            ElectionOutcome::NotFollower => Err(anyhow!("node is not a follower")),
        }
    }

    /// Installs a follower state known to follow `leader_id` and restarts the
    /// election countdown. Works from every role.
    pub async fn step_down(self: &Arc<Self>, leader_id: NodeId) -> Result<()> {
        let _guard = self.transition.lock().await;
        let current = self.load();

        let follower = match &*current {
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.set_leader(leader_id);
                follower
            }
            Node::Candidate(candidate) => candidate.clone().into_follower(leader_id),
            Node::Leader(leader) => leader.clone().into_follower(leader_id),
        };

        self.stop_jobs(
            &[
                JobKey::HeartbeatPooling,
                JobKey::LogReplication,
                JobKey::ElectionCountdown,
            ],
            None,
        )
        .await;
        self.node.store(Arc::new(Node::Follower(follower)));
        self.start_countdown();
        Ok(())
    }

    /// Handles an inbound heartbeat for every role.
    ///
    /// A follower resets its countdown. A candidate or leader steps down when the
    /// heartbeat carries an equal or newer term, then resets the countdown.
    ///
    /// The request is validated once, without a lock: a stale term is rejected
    /// for every role. Only after that does the supervisor choose between the
    /// lock-free path for a steady-state follower heartbeat and the locked path
    /// that writes the node or rewires jobs.
    pub async fn process_heartbeat(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<()> {
        let node = self.load();
        Self::reject_stale(&node, &request)?;
        if self.try_heartbeat_without_lock(node, &request) {
            return Ok(());
        }
        self.process_heartbeat_locked(request).await
    }

    /// Serves a heartbeat that leaves the shared node unchanged.
    ///
    /// That is the case when the follower already records the sender at the
    /// current term and has no catch-up round to start. Such a heartbeat only
    /// needs to re-arm the election countdown, so it does not take the
    /// transition lock. Returns `false` when the locked path must apply it.
    fn try_heartbeat_without_lock(
        self: &Arc<Self>,
        node: Arc<Node>,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> bool {
        let Node::Follower(follower) = &*node else {
            return false;
        };
        if follower.transition_required(request) {
            return false;
        }
        // A transition may commit between the validation and the reset; if it
        // did, fall back to the locked path.
        if !Arc::ptr_eq(&node, &self.load()) {
            return false;
        }
        self.reset_or_start_countdown();
        true
    }

    async fn process_heartbeat_locked(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<()> {
        let _guard = self.transition.lock().await;
        let current = self.load();

        match &*current {
            Node::Follower(follower) => {
                let mut follower = follower.clone();
                follower.process_heartbeat_with_chunk_size(
                    request,
                    self.config.replication_chunk_size,
                )?;
                self.node.store(Arc::new(Node::Follower(follower)));
                self.reset_or_start_countdown();
            }
            Node::Candidate(candidate) => {
                self.transit_to_follower(request, candidate, State::<Candidate>::into_follower)
                    .await?
            }
            Node::Leader(leader) => {
                self.transit_to_follower(request, leader, State::<Leader>::into_follower)
                    .await?
            }
        }
        Ok(())
    }

    async fn transit_to_follower<T: StateOption>(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
        leader: &State<T>,
        into: fn(State<T>, NodeId) -> State<Follower>,
    ) -> Result<()> {
        Self::reject_stale_heartbeat(leader.term(), request.metadata.term)?;
        leader.observe_term(request.metadata.term);
        self.accept_heartbeat_after_step_down(
            into(leader.clone(), request.metadata.node_id.clone()),
            request,
        )
        .await
    }

    /// Sends one heartbeat if this node is still the leader.
    ///
    /// Returns `Ok(false)` when the node has already left the leader role, so a
    /// polling job can stop. Transport errors are returned as `Err`; they are
    /// transient and must not stop the polling loop.
    pub async fn send_heartbeat(&self) -> Result<bool> {
        let node = self.load();
        let Node::Leader(leader) = &*node else {
            return Ok(false);
        };
        leader.send_heartbeat().await?;
        Ok(true)
    }

    pub(crate) async fn run_election_from_countdown(self: &Arc<Self>) -> ElectionOutcome {
        self.run_election(Some(JobKey::ElectionCountdown)).await
    }

    async fn run_election(self: &Arc<Self>, origin: Option<JobKey>) -> ElectionOutcome {
        let _guard = self.transition.lock().await;
        let current = self.load();
        let Node::Follower(follower) = &*current else {
            return ElectionOutcome::NotFollower;
        };
        let follower = follower.clone();

        self.stop_jobs(
            &[
                JobKey::ElectionCountdown,
                JobKey::HeartbeatPooling,
                JobKey::LogReplication,
            ],
            origin,
        )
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
                if origin != Some(JobKey::ElectionCountdown) {
                    self.start_countdown();
                }
                ElectionOutcome::Lost
            }
        }
    }

    async fn accept_heartbeat_after_step_down(
        self: &Arc<Self>,
        mut follower: State<Follower>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<()> {
        self.stop_jobs(
            &[
                JobKey::HeartbeatPooling,
                JobKey::LogReplication,
                JobKey::ElectionCountdown,
            ],
            None,
        )
        .await;

        follower.process_heartbeat_with_chunk_size(request, self.config.replication_chunk_size)?;
        self.node.store(Arc::new(Node::Follower(follower)));
        self.start_countdown();
        Ok(())
    }

    /// Rejects a heartbeat whose term is older than the node's.
    ///
    /// The term is shared by every role state and only grows, so this check
    /// needs no transition lock. The locked path repeats it because an election
    /// can advance the term between this read and the commit.
    fn reject_stale(node: &Node, request: &ClusterMessage<HeartbeatRequest>) -> Result<()> {
        let local_term = match node {
            Node::Follower(state) => state.term(),
            Node::Candidate(state) => state.term(),
            Node::Leader(state) => state.term(),
        };
        Self::reject_stale_heartbeat(local_term, request.metadata.term)
    }

    fn reject_stale_heartbeat(local_term: u64, request_term: u64) -> Result<()> {
        if request_term < local_term {
            Err(anyhow!(
                "Request's heartbeat term {request_term} is lower than node's term {local_term}"
            ))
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

    async fn stop_jobs(&self, keys: &[JobKey], origin: Option<JobKey>) {
        for &key in keys {
            if Some(key) != origin {
                self.job_registry.stop(key).await;
            }
        }
    }
}
