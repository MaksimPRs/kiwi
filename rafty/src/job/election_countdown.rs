//! Election timeout watchdog.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use crate::node_state::Node;
use async_trait::async_trait;
use log::{trace, warn};
use std::range::RangeInclusive;
use std::sync::{Arc, Weak};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ElectionOutcome {
    Won,
    Lost,
    NotFollower,
}

#[derive(Debug)]
pub struct ElectionCountdownJob {
    range: RangeInclusive<Duration>,
    runtime: Weak<NodeRuntime>,
}

impl ElectionCountdownJob {
    /// Creates a job whose timeout is redrawn from `range` on every reset.
    pub(crate) fn new(range: RangeInclusive<Duration>, runtime: Weak<NodeRuntime>) -> Self {
        Self { range, runtime }
    }

    async fn run_election(
        &self,
        context: &JobContext,
        runtime: &Arc<NodeRuntime>,
    ) -> ElectionOutcome {
        // Take the write lock before the transition lock: the no-op append
        // needs the same write serialization as a client write, and the
        // documented lock order is `writes -> transition -> apply`.
        let write_node = runtime.load();
        let _write = write_node.lock_leader_writes().await;
        if !context.is_current() {
            return ElectionOutcome::NotFollower;
        }
        let _guard = runtime.transition.lock().await;
        if !context.is_current() {
            return ElectionOutcome::NotFollower;
        }
        let current = runtime.load();
        let Node::Follower(follower) = &*current else {
            return ElectionOutcome::NotFollower;
        };
        let follower = follower.clone();

        runtime
            .stop_jobs(&[JobKey::HeartbeatPooling, JobKey::LogReplication])
            .await;

        let candidate = follower.into_candidate();
        runtime
            .node
            .store(Arc::new(Node::Candidate(candidate.clone())));

        let outcome = candidate.start_election_observed(&_write).await;
        match outcome.state {
            Ok(leader) => {
                if let Err(error) = leader.apply_committed() {
                    warn!("[election] unable to apply committed prefix: {error}");
                }
                runtime.node.store(Arc::new(Node::Leader(leader)));
                runtime.start_heartbeat();
                runtime.ensure_snapshot_job();
                ElectionOutcome::Won
            }
            Err(follower) => {
                if let Some(response_term) = outcome.highest_response_term {
                    follower.raise_term(response_term);
                }
                runtime.commit_follower(follower, &_guard);
                ElectionOutcome::Lost
            }
        }
    }
}

#[async_trait]
impl Job for ElectionCountdownJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(runtime) = self.runtime.upgrade() else {
            return Control::Done;
        };

        trace!("Election initiated");
        match self.run_election(context, &runtime).await {
            ElectionOutcome::Won => {
                trace!("Election won. Turn to [Leader]");
                Control::Done
            }
            ElectionOutcome::Lost => {
                trace!("Election lost. Turn to [Follower]");
                Control::Continue
            }
            ElectionOutcome::NotFollower => Control::Done,
        }
    }

    fn key(&self) -> JobKey {
        JobKey::ElectionCountdown
    }

    fn trigger(&self) -> Trigger {
        Trigger::AfterQuiet(self.range)
    }
}
