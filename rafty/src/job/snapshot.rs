//! Periodic snapshot threshold check.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use async_trait::async_trait;
use log::warn;
use std::sync::Weak;
use std::time::Duration;

/// Drives the periodic threshold check. The owner owns the snapshot/apply
/// coordination and performs the thresholded snapshot under the shared apply
/// lock.
#[derive(Debug)]
pub struct SnapshotJob {
    interval: Duration,
    threshold: u64,
    runtime: Weak<NodeRuntime>,
}

impl SnapshotJob {
    /// Creates a job that checks the snapshot threshold every `interval`.
    pub(crate) fn new(interval: Duration, threshold: u64, runtime: Weak<NodeRuntime>) -> Self {
        Self {
            interval,
            threshold,
            runtime,
        }
    }
}

#[async_trait]
impl Job for SnapshotJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(runtime) = self.runtime.upgrade() else {
            return Control::Done;
        };
        if let Err(error) = runtime.take_snapshot(Some(self.threshold)) {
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
