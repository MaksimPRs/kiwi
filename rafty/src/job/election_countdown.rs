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
    NotVoter,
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

    async fn run_election(&self, context: &JobContext, runtime: &Arc<NodeRuntime>) -> ElectionOutcome {
        // Take the write lock before the transition lock: the no-op append
        // needs the same write serialization as a client write, and the
        // documented lock order is `writes -> transition -> apply`.
        let _write = runtime.lock_leader_writes().await;
        if !context.is_current() {
            return ElectionOutcome::NotFollower;
        }
        let transition = Arc::clone(runtime.transition());
        let _guard = transition.lock().await;
        if !context.is_current() {
            return ElectionOutcome::NotFollower;
        }
        let current = runtime.load();
        let Node::Follower(follower) = &*current else {
            return ElectionOutcome::NotFollower;
        };
        let follower = follower.clone();
        if !runtime.context().cluster_nodes.is_voter(follower.node_id()) {
            // A learner can follow, replicate, and receive configuration updates,
            // but it must not raise the term or campaign. The countdown stays
            // scheduled so a later promotion can campaign without a new heartbeat.
            return ElectionOutcome::NotVoter;
        }

        let candidate = follower.into_candidate();
        runtime
            .commit_role_locked(
                Node::Candidate(candidate.clone()),
                &_guard,
                Some(JobKey::ElectionCountdown),
            )
            .await;

        let outcome = runtime.run_election_attempt(&candidate, &_write).await;
        match outcome.state {
            Ok(leader) => {
                if let Err(error) = runtime.apply_committed() {
                    warn!("[election] unable to apply committed prefix: {error}");
                }
                runtime
                    .commit_role_locked(Node::Leader(leader), &_guard, Some(JobKey::ElectionCountdown))
                    .await;
                ElectionOutcome::Won
            }
            Err(follower) => {
                if let Some(response_term) = outcome.highest_response_term {
                    let applied = runtime
                        .apply_higher_term_locked(response_term, &_guard, Some(JobKey::ElectionCountdown))
                        .await;
                    if !applied {
                        runtime
                            .commit_role_locked(Node::Follower(follower), &_guard, Some(JobKey::ElectionCountdown))
                            .await;
                    }
                } else {
                    runtime
                        .commit_role_locked(Node::Follower(follower), &_guard, Some(JobKey::ElectionCountdown))
                        .await;
                }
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
            ElectionOutcome::NotVoter => {
                trace!("Node is not a voter; skipping the election attempt");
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
