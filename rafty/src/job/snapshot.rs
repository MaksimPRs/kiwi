//! Periodic snapshot threshold check.
//!
//! The job stays valid in every role and is not stopped by ordinary role
//! transitions. It asks the supervisor whether the applied prefix has advanced
//! far enough past the stored snapshot; the supervisor owns the serialization
//! with applying committed entries.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::supervisor::NodeSupervisor;
use async_trait::async_trait;
use log::warn;
use std::sync::Weak;
use std::time::Duration;

#[derive(Debug)]
pub struct SnapshotJob {
    interval: Duration,
    supervisor: Weak<NodeSupervisor>,
}

impl SnapshotJob {
    /// Creates a job that checks the snapshot threshold every `interval`.
    pub fn new(interval: Duration, supervisor: Weak<NodeSupervisor>) -> Self {
        Self {
            interval,
            supervisor,
        }
    }
}

#[async_trait]
impl Job for SnapshotJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(supervisor) = self.supervisor.upgrade() else {
            return Control::Done;
        };

        if let Err(error) = supervisor.maybe_snapshot() {
            warn!("[snapshot] threshold check failed: {error}");
        }
        Control::Continue
    }

    fn key(&self) -> JobKey {
        JobKey::Snapshot
    }

    fn trigger(&self) -> Trigger {
        Trigger::Every(self.interval)
    }
}
