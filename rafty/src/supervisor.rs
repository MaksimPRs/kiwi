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
//! `Control::Done` itself. The snapshot job is valid in every role and is never
//! stopped by ordinary transitions.
//!
//! The mutex guards role changes and writes to the shared node, not reads.
//! A heartbeat that repeats the current follower's term and leader and leaves
//! the log, commit, and apply state untouched is served without the lock.

use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobContext, JobKey, JobRegistry};
use crate::job::snapshot::SnapshotJob;
use crate::log::{AppendOutcome, CommandLog, LogError, LogIndex, Term};
use crate::node_state::{Node, NodeId, NodeStateError, State, states::Follower};
use crate::remote_node::ClusterClient;
use crate::transport::model::common::HeartbeatRequest;
use crate::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, Metadata};
use arc_swap::ArcSwap;
use log::warn;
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
    /// Take a snapshot once `last_applied - snapshot_index >= threshold`.
    pub snapshot_threshold: u64,
    /// Period of the snapshot threshold check.
    pub snapshot_interval: Duration,
}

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
    #[error(transparent)]
    Log(#[from] LogError),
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
    /// heartbeat job. The snapshot threshold job is started in every role.
    /// Starting twice replaces the previous run.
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
        self.ensure_snapshot_job();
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
    /// void an election the node has already won. A candidate or leader that
    /// observes a higher term steps down to a leaderless follower before it
    /// answers; a vote for the node's own term is denied.
    pub async fn process_vote(
        self: &Arc<Self>,
        request: ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, SupervisorError> {
        let _guard = self.transition.lock().await;
        let node = self.load();
        let request_term = request.metadata.term;

        match &*node {
            Node::Follower(follower) => Ok(follower.process_vote(request)?),
            Node::Candidate(candidate) if request_term > candidate.term() => {
                let follower = candidate.clone().into_follower_without_leader();
                let response = follower.process_vote(request)?;
                self.install_follower(follower, &_guard).await;
                Ok(response)
            }
            Node::Candidate(candidate) => Ok(candidate.process_vote(request)?),
            Node::Leader(leader) if request_term > leader.term() => {
                let follower = leader.clone().into_follower_without_leader();
                let response = follower.process_vote(request)?;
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
    /// A follower resets its countdown and, when the heartbeat's log position
    /// matches its own, advances its commit index and applies. A heartbeat whose
    /// log position differs leaves commit alone and starts (or keeps) the
    /// catch-up round. A candidate or leader steps down when the heartbeat
    /// carries an equal or newer term, then resets the countdown. Any non-stale
    /// heartbeat records its sender as the leader for the current term,
    /// replacing an older or same-term recorded leader; only a lower term is
    /// rejected.
    ///
    /// The request is pre-validated without a lock: a stale term is rejected
    /// for every role. A steady-state follower heartbeat that changes neither
    /// term, leader, log, commit, nor apply state then only re-arms the
    /// countdown. Everything else takes the transition lock and updates the
    /// state.
    pub async fn process_heartbeat(
        self: &Arc<Self>,
        request: ClusterMessage<HeartbeatRequest>,
    ) -> Result<(), SupervisorError> {
        let node = self.load();
        Self::reject_stale(&node, &request.metadata)?;

        if let Node::Follower(follower) = &*node
            && self.heartbeat_is_steady(follower, &request) && Arc::ptr_eq(&node, &self.load()) {
            self.reset_or_start_countdown();
            return Ok(());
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
        let sender = request.metadata.node_id.clone();

        match &*node {
            Node::Follower(follower) => {
                let before_term = follower.term();
                let before_leader = follower.leader_id();
                let mut updated = follower.clone();
                let outcome = updated.process_heartbeat(request.clone());
                let stale_term =
                    matches!(&outcome, Err(NodeStateError::HeartbeatTermTooLow { .. }));
                let changed =
                    updated.term() != before_term || updated.leader_id().as_ref() != before_leader.as_ref();
                if changed {
                    self.commit_follower(updated, &_guard);
                } else if !stale_term {
                    self.reset_or_start_countdown();
                    let mismatch = self.log.last_index() != request.last_index
                        || self.log.last_term() != request.last_term;
                    if mismatch {
                        self.start_replication_if_idle(&updated);
                    }
                }
                outcome?;
            }
            Node::Candidate(candidate) => {
                let mut follower = candidate.clone().into_follower(sender);
                let outcome = follower.process_heartbeat(request);
                self.install_follower(follower, &_guard).await;
                outcome?;
            }
            Node::Leader(leader) => {
                let mut follower = leader.clone().into_follower(sender);
                let outcome = follower.process_heartbeat(request);
                self.install_follower(follower, &_guard).await;
                outcome?;
            }
        }
        Ok(())
    }

    /// Applies an inbound `AppendEntries` push for every role.
    ///
    /// A stale-term request is rejected without touching the log. A higher term
    /// raises the local term; a candidate or leader steps down. A follower
    /// verifies the prefix and appends, advances commit to
    /// `min(leader_commit, matched index)`, and applies. A rejected prefix still
    /// refreshes leader liveness and the countdown, and starts the catch-up
    /// round when it is not already running. Any non-stale request records its
    /// sender as the leader for the current term; only a lower term is
    /// rejected.
    pub async fn process_append_entries(
        self: &Arc<Self>,
        request: ClusterMessage<AppendEntriesRequest>,
    ) -> ClusterMessage<AppendEntriesResponse> {
        let _guard = self.transition.lock().await;
        let node = self.load();
        let local_id = node.node_id().clone();
        let local_term = node.term();
        if request.metadata.term < local_term {
            return ClusterMessage::new(
                local_id,
                local_term,
                AppendEntriesResponse {
                    success: false,
                    conflict_index: None,
                    conflict_term: None,
                },
            );
        }
        let sender = request.metadata.node_id.clone();

        match &*node {
            Node::Follower(follower) => {
                let before_term = follower.term();
                let before_leader = follower.leader_id().cloned();
                let mut updated = follower.clone();
                let outcome = updated.process_append_entries(request.clone());
                let stale_term =
                    matches!(&outcome, Err(NodeStateError::HeartbeatTermTooLow { .. }));
                let response = match outcome {
                    Ok(response) => response,
                    Err(error) => {
                        warn!("[append entries] request from [{sender}] rejected: {error}");
                        ClusterMessage::new(
                            updated.node_id().clone(),
                            updated.term(),
                            AppendEntriesResponse {
                                success: false,
                                conflict_index: None,
                                conflict_term: None,
                            },
                        )
                    }
                };
                let changed =
                    updated.term() != before_term || updated.leader_id() != before_leader.as_ref();
                if changed {
                    self.commit_follower(updated, &_guard);
                } else if !stale_term {
                    self.reset_or_start_countdown();
                    if !response.success && updated.leader_id() == Some(&sender) {
                        self.start_replication_if_idle(&updated);
                    }
                }
                response
            }
            Node::Candidate(candidate) => {
                let mut follower = candidate.clone().into_follower(sender);
                let outcome = follower.process_append_entries(request);
                let response = match outcome {
                    Ok(response) => response,
                    Err(error) => {
                        warn!("[append entries] request rejected while stepping down: {error}");
                        ClusterMessage::new(
                            follower.node_id().clone(),
                            follower.term(),
                            AppendEntriesResponse {
                                success: false,
                                conflict_index: None,
                                conflict_term: None,
                            },
                        )
                    }
                };
                self.install_follower(follower, &_guard).await;
                response
            }
            Node::Leader(leader) => {
                let mut follower = leader.clone().into_follower(sender);
                let outcome = follower.process_append_entries(request);
                let response = match outcome {
                    Ok(response) => response,
                    Err(error) => {
                        warn!("[append entries] request rejected while stepping down: {error}");
                        ClusterMessage::new(
                            follower.node_id().clone(),
                            follower.term(),
                            AppendEntriesResponse {
                                success: false,
                                conflict_index: None,
                                conflict_term: None,
                            },
                        )
                    }
                };
                self.install_follower(follower, &_guard).await;
                response
            }
        }
    }

    /// Serves a follower catch-up request from the leader's log or snapshot.
    ///
    /// Term checks come first: a stale-term request is rejected, a higher term
    /// raises the local term and steps a candidate or leader down, and only a
    /// leader for the request's term serves entries or a snapshot. A non-leader
    /// returns a failure carrying its current term and log bounds so the caller
    /// learns that it must look elsewhere.
    pub async fn handle_log_request(
        self: &Arc<Self>,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> ClusterMessage<LogReplicationResponse> {
        let _guard = self.transition.lock().await;
        let node = self.load();
        let local_id = node.node_id().clone();
        let local_term = node.term();
        let request_term = request.metadata.term;

        if request_term < local_term {
            return self.log_failure_response(local_id, local_term);
        }

        if request_term > local_term {
            match &*node {
                Node::Follower(follower) => {
                    let raised = follower.clone();
                    raised.raise_term(request_term);
                    self.reset_or_start_countdown();
                    return self.log_failure_response(raised.node_id().clone(), raised.term());
                }
                Node::Candidate(candidate) => {
                    let follower = candidate.clone().into_follower_without_leader();
                    follower.raise_term(request_term);
                    let response =
                        self.log_failure_response(follower.node_id().clone(), follower.term());
                    self.install_follower(follower, &_guard).await;
                    return response;
                }
                Node::Leader(leader) => {
                    let follower = leader.clone().into_follower_without_leader();
                    follower.raise_term(request_term);
                    let response =
                        self.log_failure_response(follower.node_id().clone(), follower.term());
                    self.install_follower(follower, &_guard).await;
                    return response;
                }
            }
        }

        match &*node {
            Node::Leader(leader) => match leader.serve_log_request(&request.payload) {
                Ok(response) => {
                    ClusterMessage::new(leader.node_id().clone(), leader.term(), response)
                }
                Err(error) => {
                    warn!("[log request] unable to serve request: {error}");
                    self.log_failure_response(leader.node_id().clone(), leader.term())
                }
            },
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
                leader_commit: self.log.commit_index(),
                conflict_index: None,
                conflict_term: None,
                leader_last_index: self.log.last_index(),
                leader_last_term: self.log.last_term(),
                snapshot: None,
            },
        )
    }

    /// Takes a snapshot at the current applied index when it is ahead of the
    /// stored snapshot, regardless of the configured threshold.
    ///
    /// Serialized with applying committed entries through the node's shared
    /// apply lock. Returns the new snapshot index, or `None` when no applied
    /// entry has advanced past the stored snapshot.
    pub fn snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        let node = self.load();
        Ok(node.take_snapshot(None)?)
    }

    /// Takes a snapshot only when `last_applied - snapshot_index >= threshold`.
    ///
    /// This is the check the periodic [`SnapshotJob`] calls.
    pub fn maybe_snapshot(&self) -> Result<Option<LogIndex>, SupervisorError> {
        let threshold = self.config.snapshot_threshold;
        let node = self.load();
        Ok(node.take_snapshot(Some(threshold))?)
    }

    /// `true` when the heartbeat changes nothing the shared node, log, commit,
    /// or apply state depends on: same term and leader, matching log position,
    /// no new commit, and no pending apply.
    fn heartbeat_is_steady(
        &self,
        follower: &State<Follower>,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> bool {
        if request.metadata.term != follower.term()
            || follower.leader_id() != Some(&request.metadata.node_id)
        {
            return false;
        }
        if self.log.last_index() != request.last_index || self.log.last_term() != request.last_term
        {
            return false;
        }
        let commit = self.log.commit_index();
        if request.commit_index.min(request.last_index) > commit {
            return false;
        }
        self.log.last_applied() >= commit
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
                if let Err(error) = leader.apply_committed() {
                    warn!("[election] unable to apply committed prefix: {error}");
                }
                let generation = leader.bump_role_generation();
                let leader = leader.with_role_generation(generation);
                self.node.store(Arc::new(Node::Leader(leader)));
                self.start_heartbeat();
                self.ensure_snapshot_job();
                ElectionOutcome::Won
            }
            Err(follower) => {
                self.node.store(Arc::new(Node::Follower(follower)));
                self.ensure_snapshot_job();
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
        follower.bump_role_generation();
        self.node.store(Arc::new(Node::Follower(follower.clone())));
        self.ensure_snapshot_job();
        self.reset_or_start_countdown();
        self.start_replication(&follower);
    }

    /// Starts a catch-up round against the leader `follower` follows.
    ///
    /// The round is bound to the leader it dials, so starting a new one replaces
    /// any round in progress: `register_and_start` fences the old context and
    /// aborts its driver.
    fn start_replication(self: &Arc<Self>, follower: &State<Follower>) {
        let Some(leader_id) = follower.leader_id().cloned() else {
            return;
        };
        let replication = LogReplicationJob::new(Arc::downgrade(self), leader_id);
        self.job_registry.register_and_start(Arc::new(replication));
    }

    fn start_replication_if_idle(self: &Arc<Self>, follower: &State<Follower>) {
        if self.job_registry.is_running(JobKey::LogReplication) {
            return;
        }
        self.start_replication(follower);
    }

    /// Runs a bounded follower catch-up loop against `leader_id`.
    ///
    /// Each chunk is requested outside the transition lock; the response is
    /// applied only after re-checking the job liveness, the current role and
    /// leader, the response term, and that the local log did not change while
    /// the request was in flight. The loop stops on no progress, on the leader's
    /// snapshot boundary, or when the log matches the leader.
    pub(crate) async fn catch_up(
        self: &Arc<Self>,
        context: &JobContext,
        leader_id: &NodeId,
    ) -> Result<(), SupervisorError> {
        let mut probe: Option<(LogIndex, Term)> = None;
        let mut last_request: Option<(LogIndex, Term)> = None;

        loop {
            if !context.is_current() {
                return Ok(());
            }
            let node = self.load();
            let Node::Follower(follower) = &*node else {
                return Ok(());
            };
            if follower.leader_id() != Some(leader_id) {
                return Ok(());
            }
            let follower = follower.clone();
            let (prev_index, prev_term) = match probe {
                Some((index, term)) => (index, term),
                None => {
                    let index = self.log.last_index();
                    let term = self
                        .log
                        .term_at(index)?
                        .ok_or(NodeStateError::MissingLogEntry { index })?;
                    (index, term)
                }
            };
            if last_request == Some((prev_index, prev_term)) {
                // The same request without any local progress would loop forever.
                return Ok(());
            }
            last_request = Some((prev_index, prev_term));
            let local_version = self.log_version();
            let request = LogReplicationRequest {
                prev_index,
                prev_term,
                chunk_size: self.config.replication_chunk_size,
            };
            let message = ClusterMessage::new(follower.node_id().clone(), follower.term(), request);
            let response = match self
                .cluster_nodes
                .ask_for_log(leader_id.clone(), message)
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    warn!("[log replication] request to [{leader_id}] failed: {error}");
                    return Ok(());
                }
            };
            if !context.is_current() {
                return Ok(());
            }

            let _guard = self.transition.lock().await;
            if !context.is_current() {
                return Ok(());
            }
            let node = self.load();
            let Node::Follower(follower) = &*node else {
                return Ok(());
            };
            if follower.leader_id() != Some(leader_id) {
                return Ok(());
            }
            if &response.metadata.node_id != leader_id {
                return Ok(());
            }
            if self.log_version() != local_version {
                // A concurrent append or compaction changed the log while the
                // request was in flight; discard the stale response and retry.
                probe = None;
                last_request = None;
                drop(_guard);
                continue;
            }

            let response_term = response.metadata.term;
            if response_term < follower.term() {
                // Stale response: do not apply it.
                return Ok(());
            }
            if response_term > follower.term() {
                follower.raise_term(response_term);
            }
            let payload = response.payload;

            if let Some(snapshot) = payload.snapshot.clone() {
                follower.install_snapshot(snapshot)?;
                probe = None;
                last_request = None;
                self.reset_or_start_countdown();
                drop(_guard);
                continue;
            }

            if payload.success {
                let outcome =
                    self.log
                        .append_entries(prev_index, prev_term, payload.entries.clone())?;
                let last_matched = match outcome {
                    AppendOutcome::Accepted { last_matched_index } => last_matched_index,
                    AppendOutcome::Rejected {
                        conflict_index,
                        conflict_term,
                    } => {
                        return Err(LogError::InvalidMetadata {
                            reason: format!(
                                "leader confirmed entries that no longer match at [{conflict_index}] term [{conflict_term}]"
                            ),
                        }
                        .into());
                    }
                };
                let target = payload.leader_commit.min(last_matched);
                if target > self.log.commit_index() {
                    self.log.advance_commit(target)?;
                }
                if payload.leader_last_index < self.log.last_index() {
                    self.log.truncate_after(payload.leader_last_index)?;
                }
                follower.apply_committed()?;
                self.reset_or_start_countdown();
                let caught_up = self.log.last_index() == payload.leader_last_index
                    && self.log.last_term() == payload.leader_last_term;
                probe = None;
                drop(_guard);
                if caught_up {
                    return Ok(());
                }
                continue;
            }

            if let Some(conflict_index) = payload.conflict_index {
                let local_last = self.log.last_index();
                let commit = self.log.commit_index();
                if payload.leader_last_index < local_last {
                    if payload.leader_last_index < commit {
                        return Err(LogError::CommittedTruncation {
                            index: payload.leader_last_index,
                            commit_index: commit,
                        }
                        .into());
                    }
                    self.log.truncate_after(payload.leader_last_index)?;
                    probe = None;
                    drop(_guard);
                    continue;
                }
                if conflict_index <= commit {
                    return Err(LogError::CommittedTruncation {
                        index: conflict_index.saturating_sub(1),
                        commit_index: commit,
                    }
                    .into());
                }
                let next_index = conflict_index.saturating_sub(1);
                let next_term = self
                    .log
                    .term_at(next_index)?
                    .ok_or(NodeStateError::MissingLogEntry { index: next_index })?;
                probe = Some((next_index, next_term));
                drop(_guard);
                continue;
            }

            // Failure without conflict information or a snapshot: the peer did
            // not serve the log as the expected leader. Stop this round; a later
            // heartbeat will schedule another one.
            return Ok(());
        }
    }

    fn log_version(&self) -> (LogIndex, Term, LogIndex) {
        let last_index = self.log.last_index();
        let last_term = self.log.last_term();
        let snapshot_index = self
            .log
            .snapshot()
            .ok()
            .flatten()
            .map(|snapshot| snapshot.last_included_index)
            .unwrap_or(0);
        (last_index, last_term, snapshot_index)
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

    fn ensure_snapshot_job(self: &Arc<Self>) {
        if self.job_registry.is_running(JobKey::Snapshot) {
            return;
        }
        let job = Arc::new(SnapshotJob::new(
            self.config.snapshot_interval,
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
