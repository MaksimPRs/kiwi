//! Leader heartbeat polling.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use async_trait::async_trait;
use std::sync::Weak;
use std::time::Duration;

/// Sends one leader heartbeat per tick. Loading the leader, reading its log,
/// applying a higher response term, and reconciling the resulting role are all
/// owned by `NodeRuntime`.
#[derive(Debug)]
pub struct HeartbeatPollingJob {
    period: Duration,
    runtime: Weak<NodeRuntime>,
}

impl HeartbeatPollingJob {
    pub(crate) fn new(period: Duration, runtime: Weak<NodeRuntime>) -> Self {
        Self { period, runtime }
    }
}

#[async_trait]
impl Job for HeartbeatPollingJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(runtime) = self.runtime.upgrade() else {
            return Control::Done;
        };
        if runtime.poll_heartbeat(context).await {
            Control::Done
        } else {
            Control::Continue
        }
    }

    fn key(&self) -> JobKey {
        JobKey::HeartbeatPooling
    }

    fn trigger(&self) -> Trigger {
        Trigger::Every(self.period)
    }
}
