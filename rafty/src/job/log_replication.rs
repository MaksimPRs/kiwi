//! Follower catch-up trigger.
//!
//! The job is a thin wrapper over [`NodeSupervisor`]: it asks the supervisor to
//! catch up from the leader it follows. The supervisor owns the bounded loop,
//! the job-liveness checks, and the term/role validation of each response.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::node_state::NodeId;
use crate::supervisor::NodeSupervisor;
use async_trait::async_trait;
use log::warn;
use std::sync::Weak;

#[derive(Debug)]
pub struct LogReplicationJob {
    supervisor: Weak<NodeSupervisor>,
    leader_id: NodeId,
}

impl LogReplicationJob {
    /// Creates a one-shot catch-up round against `leader_id`.
    pub fn new(supervisor: Weak<NodeSupervisor>, leader_id: NodeId) -> Self {
        Self {
            supervisor,
            leader_id,
        }
    }
}

#[async_trait]
impl Job for LogReplicationJob {
    async fn execute(&self, context: &JobContext) -> Control {
        if !context.is_current() {
            return Control::Done;
        }

        let Some(supervisor) = self.supervisor.upgrade() else {
            return Control::Done;
        };

        if let Err(error) = supervisor.catch_up(context, &self.leader_id).await {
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
