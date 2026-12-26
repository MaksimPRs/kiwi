//! Shared state and role-job lifecycle operations for `NodeSupervisor`.

use crate::job::election_countdown::ElectionCountdownJob;
use crate::job::heartbeat_polling::HeartbeatPollingJob;
use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobKey, JobRegistry};
use crate::job::snapshot::SnapshotJob;
use crate::log::CommandLog;
use crate::node_state::{Node, State, states::Follower};
use crate::remote_node::ClusterClient;
use crate::supervisor::{NodeConfig, Transition};
use crate::transport::model::Term;
use arc_swap::ArcSwap;
use std::sync::Arc;
use tokio::sync::{Mutex, MutexGuard};

/// State shared by `NodeSupervisor` and the jobs it starts.
#[derive(Debug)]
pub(crate) struct NodeRuntime {
    pub(crate) node: Arc<ArcSwap<Node>>,
    pub(crate) job_registry: Arc<JobRegistry>,
    pub(crate) config: Arc<NodeConfig>,
    pub(crate) cluster_nodes: Arc<ClusterClient>,
    pub(crate) log: Arc<dyn CommandLog>,
    /// Serializes writes to `node`.
    pub(crate) transition: Arc<Mutex<Transition>>,
}

impl NodeRuntime {
    pub(crate) fn load(&self) -> Arc<Node> {
        self.node.load_full()
    }

    /// Starts the jobs for the current role.
    pub(crate) async fn start_jobs(self: &Arc<Self>) {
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
            Node::Candidate(_) => {}
        }
        self.ensure_snapshot_job();
    }

    pub(crate) async fn install_follower(
        self: &Arc<Self>,
        follower: State<Follower>,
        _guard: &MutexGuard<'_, Transition>,
    ) {
        self.install_follower_excluding(follower, _guard, None)
            .await;
    }

    async fn install_follower_excluding(
        self: &Arc<Self>,
        follower: State<Follower>,
        _guard: &MutexGuard<'_, Transition>,
        excluded_job: Option<JobKey>,
    ) {
        for key in [
            JobKey::HeartbeatPooling,
            JobKey::LogReplication,
            JobKey::ElectionCountdown,
        ] {
            if Some(key) != excluded_job {
                self.job_registry.stop(key).await;
            }
        }
        self.commit_follower(follower, _guard);
    }

    /// Steps down after an outbound RPC response reported a higher term.
    ///
    /// The transition lock is taken here for callers that do not already hold
    /// it. A stale response (its term is no longer higher than the installed
    /// node's term) has no effect.
    pub(crate) async fn observe_higher_term(self: &Arc<Self>, response_term: Term) {
        let _guard = self.transition.lock().await;
        self.apply_higher_term_locked(response_term, &_guard, None)
            .await;
    }

    /// Applies a higher response term while the caller already holds the
    /// transition lock and has re-checked that its run is still current.
    ///
    /// `excluded_job` is the job that observed the response itself. That job is
    /// not stopped here because it returns `Control::Done` after the transition
    /// and stopping its own driver task would deadlock.
    pub(crate) async fn apply_higher_term_locked(
        self: &Arc<Self>,
        response_term: Term,
        _guard: &MutexGuard<'_, Transition>,
        excluded_job: Option<JobKey>,
    ) -> bool {
        let current = self.load();
        if response_term <= current.term() {
            return false;
        }
        match &*current {
            Node::Follower(follower) => {
                let raised = follower.clone();
                raised.raise_term(response_term);
            }
            Node::Candidate(candidate) => {
                let follower = candidate.clone().into_follower_without_leader();
                follower.raise_term(response_term);
                self.install_follower_excluding(follower, _guard, excluded_job)
                    .await;
            }
            Node::Leader(leader) => {
                let follower = leader.clone().into_follower_without_leader();
                follower.raise_term(response_term);
                self.install_follower_excluding(follower, _guard, excluded_job)
                    .await;
            }
        }
        true
    }

    pub(crate) fn commit_follower(
        self: &Arc<Self>,
        follower: State<Follower>,
        _guard: &MutexGuard<'_, Transition>,
    ) {
        self.node.store(Arc::new(Node::Follower(follower.clone())));
        self.ensure_snapshot_job();
        self.reset_or_start_countdown();
        self.start_replication(&follower);
    }

    fn start_replication(self: &Arc<Self>, follower: &State<Follower>) {
        let Some(leader_id) = follower.leader_id().cloned() else {
            return;
        };
        let replication = LogReplicationJob::new(Arc::downgrade(self), leader_id);
        self.job_registry.register_and_start(Arc::new(replication));
    }

    pub(crate) fn start_replication_if_idle(self: &Arc<Self>, follower: &State<Follower>) {
        if self.job_registry.is_running(JobKey::LogReplication) {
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
        if self.job_registry.is_running(JobKey::ElectionCountdown) {
            self.job_registry.reset(JobKey::ElectionCountdown);
            true
        } else {
            false
        }
    }

    fn start_countdown(self: &Arc<Self>) {
        let job = Arc::new(ElectionCountdownJob::new(
            self.config.election_timeout,
            Arc::downgrade(self),
        ));
        self.job_registry.register_and_start(job);
    }

    pub(crate) fn start_heartbeat(self: &Arc<Self>) {
        let job = Arc::new(HeartbeatPollingJob::new(
            self.config.heartbeat_period,
            Arc::downgrade(self),
        ));
        self.job_registry.register_and_start(job);
    }

    pub(crate) fn ensure_snapshot_job(self: &Arc<Self>) {
        if self.job_registry.is_running(JobKey::Snapshot) {
            return;
        }
        let job = Arc::new(SnapshotJob::new(
            self.config.snapshot_interval,
            self.config.snapshot_threshold,
            Arc::downgrade(self),
        ));
        self.job_registry.register_and_start(job);
    }

    pub(crate) async fn stop_jobs(&self, keys: &[JobKey]) {
        for &key in keys {
            self.job_registry.stop(key).await;
        }
    }
}
