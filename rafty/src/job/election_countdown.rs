//! Election timeout watchdog.
//!
//! The registry drives the deadline and restarts it on every heartbeat; this job only
//! knows what to do when the countdown fires. It asks the supervisor to run one
//! election, so the transition and the job lifecycle stay in one place.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::supervisor::{ElectionOutcome, NodeSupervisor};
use async_trait::async_trait;
use log::trace;
use std::range::RangeInclusive;
use std::sync::Weak;
use std::time::Duration;

#[derive(Debug)]
pub struct ElectionCountdownJob {
    range: RangeInclusive<Duration>,
    supervisor: Weak<NodeSupervisor>,
}

impl ElectionCountdownJob {
    /// Creates a job with a fixed election timeout.
    pub fn new(period: Duration, supervisor: Weak<NodeSupervisor>) -> Self {
        Self::with_timeout_range((period..=period).into(), supervisor)
    }

    /// Creates a job whose election timeout is re-drawn from `range`
    /// on every reset, as Raft recommends to avoid split votes.
    pub fn with_timeout_range(
        range: RangeInclusive<Duration>,
        supervisor: Weak<NodeSupervisor>,
    ) -> Self {
        Self { range, supervisor }
    }
}

#[async_trait]
impl Job for ElectionCountdownJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(supervisor) = self.supervisor.upgrade() else {
            return Control::Done;
        };

        trace!("Election initiated");
        match supervisor.run_election_from_countdown().await {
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
