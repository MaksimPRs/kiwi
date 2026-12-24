//! Periodic snapshot threshold check.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use crate::node_state::{Node, NodeStateError};
use crate::transport::model::LogIndex;
use async_trait::async_trait;
use log::warn;
use std::sync::Weak;
use std::time::Duration;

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

    pub(crate) fn maybe_snapshot(
        node: &Node,
        threshold: u64,
    ) -> Result<Option<LogIndex>, NodeStateError> {
        node.take_snapshot(Some(threshold))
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
        let node = runtime.load();
        if let Err(error) = Self::maybe_snapshot(&node, self.threshold) {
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
