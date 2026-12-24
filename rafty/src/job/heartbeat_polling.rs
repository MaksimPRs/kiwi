use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use crate::node_state::Node;
use async_trait::async_trait;
use std::sync::Weak;
use std::time::Duration;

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
        let node = runtime.load();
        let Node::Leader(leader) = &*node else {
            return Control::Done;
        };
        // Retry failures on the next tick.
        let _ = leader.send_heartbeat().await;
        Control::Continue
    }

    fn key(&self) -> JobKey {
        JobKey::HeartbeatPooling
    }

    fn trigger(&self) -> Trigger {
        Trigger::Every(self.period)
    }
}
