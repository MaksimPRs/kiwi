use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::supervisor::NodeSupervisor;
use async_trait::async_trait;
use std::sync::Weak;
use std::time::Duration;

#[derive(Debug)]
pub struct HeartbeatPollingJob {
    period: Duration,
    supervisor: Weak<NodeSupervisor>,
}

impl HeartbeatPollingJob {
    pub fn new(period: Duration, supervisor: Weak<NodeSupervisor>) -> Self {
        Self { period, supervisor }
    }
}

#[async_trait]
impl Job for HeartbeatPollingJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(supervisor) = self.supervisor.upgrade() else {
            return Control::Done;
        };

        match supervisor.send_heartbeat().await {
            // A failed heartbeat must not stop the polling loop; the next tick retries.
            Ok(true) | Err(_) => Control::Continue,
            // The node has already stepped down; this installation is obsolete.
            Ok(false) => Control::Done,
        }
    }

    fn key(&self) -> JobKey {
        JobKey::HeartbeatPooling
    }

    fn trigger(&self) -> Trigger {
        Trigger::Every(self.period)
    }
}
