//! Election timeout watchdog.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::{ElectionResult, NodeRuntime};
use async_trait::async_trait;
use log::trace;
use std::range::RangeInclusive;
use std::sync::Weak;
use std::time::Duration;

/// Drives the election countdown. The owner performs the bounded election,
/// votes, no-op append, and every resulting transition and job reconciliation.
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
        match runtime.run_election(context).await {
            ElectionResult::Won => {
                trace!("Election won. Turn to [Leader]");
                Control::Done
            }
            ElectionResult::Lost => {
                trace!("Election lost. Turn to [Follower]");
                Control::Continue
            }
            ElectionResult::NotFollower => Control::Done,
        }
    }

    fn key(&self) -> JobKey {
        JobKey::ElectionCountdown
    }

    fn trigger(&self) -> Trigger {
        Trigger::AfterQuiet(self.range)
    }
}
