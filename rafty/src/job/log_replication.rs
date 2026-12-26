//! Follower catch-up.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use crate::node_state::NodeId;
use async_trait::async_trait;
use log::warn;
use std::sync::Weak;

/// Drives one bounded catch-up round against `leader_id`. The owner implements
/// the request/apply loop, log mutations, snapshot installation, commit/apply
/// coordination, and response-term handling.
#[derive(Debug)]
pub struct LogReplicationJob {
    runtime: Weak<NodeRuntime>,
    leader_id: NodeId,
}

impl LogReplicationJob {
    /// Creates a one-shot catch-up round against `leader_id`.
    pub(crate) fn new(runtime: Weak<NodeRuntime>, leader_id: NodeId) -> Self {
        Self { runtime, leader_id }
    }
}

#[async_trait]
impl Job for LogReplicationJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(runtime) = self.runtime.upgrade() else {
            return Control::Done;
        };

        if let Err(error) = runtime.catch_up(context, &self.leader_id).await {
            warn!(
                "[log replication] catch-up against [{}] failed: {error}",
                self.leader_id
            );
        }
        Control::Done
    }

    fn key(&self) -> JobKey {
        JobKey::LogReplication
    }

    fn trigger(&self) -> Trigger {
        Trigger::Once
    }
}
