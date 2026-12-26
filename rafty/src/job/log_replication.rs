//! Follower catch-up.

use crate::job::registry::{Control, Job, JobContext, JobKey, Trigger};
use crate::job::runtime::NodeRuntime;
use crate::log::{AppendOutcome, CommandLog, LogError};
use crate::node_state::{Node, NodeId, NodeStateError, State, states::Follower};
use crate::supervisor::{SupervisorError, Transition};
use crate::transport::model::log::{LogReplicationRequest, LogReplicationResponse};
use crate::transport::model::{ClusterMessage, LogIndex, Term};
use async_trait::async_trait;
use log::warn;
use std::sync::{Arc, Weak};
use tokio::sync::MutexGuard;

type LogPosition = (LogIndex, Term);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatchUpOutcome {
    Continue,
    Done,
}

#[derive(Default)]
struct CatchUpState {
    probe: Option<LogPosition>,
    last_request: Option<LogPosition>,
}

impl CatchUpState {
    fn next_request(
        &mut self,
        log: &dyn CommandLog,
    ) -> Result<Option<LogPosition>, NodeStateError> {
        let position = match self.probe {
            Some(position) => position,
            None => {
                let index = log.last_index();
                let term = log
                    .term_at(index)
                    .ok_or(NodeStateError::MissingLogEntry { index })?;
                (index, term)
            }
        };
        if self.last_request == Some(position) {
            // The same request without any local progress would loop forever.
            Ok(None)
        } else {
            self.last_request = Some(position);
            Ok(Some(position))
        }
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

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

    async fn catch_up(
        &self,
        context: &JobContext,
        runtime: Arc<NodeRuntime>,
    ) -> Result<(), SupervisorError> {
        let mut state = CatchUpState::default();

        while context.is_current() {
            let Some(follower) = self.current_follower(&runtime) else {
                return Ok(());
            };
            let Some(position) = state.next_request(runtime.context().log.as_ref())? else {
                return Ok(());
            };
            let local_version = log_version(runtime.context().log.as_ref());
            let Some(response) = self.request_log(&runtime, &follower, position).await else {
                return Ok(());
            };
            if !context.is_current() {
                return Ok(());
            }

            let transition = Arc::clone(runtime.transition());
            let _guard = transition.lock().await;
            if !context.is_current() {
                return Ok(());
            }
            let Some(follower) = self.current_follower(&runtime) else {
                return Ok(());
            };
            if response.metadata.node_id != self.leader_id {
                return Ok(());
            }
            if log_version(runtime.context().log.as_ref()) != local_version {
                // The log changed in flight; discard the response and retry.
                state.reset();
                continue;
            }
            if self
                .apply_response(&runtime, &follower, position, response, &mut state, &_guard)
                .await?
                == CatchUpOutcome::Done
            {
                return Ok(());
            }
        }
        Ok(())
    }

    fn current_follower(&self, runtime: &NodeRuntime) -> Option<State<Follower>> {
        let node = runtime.load();
        let Node::Follower(follower) = &*node else {
            return None;
        };
        (follower.leader_id() == Some(&self.leader_id)).then(|| follower.clone())
    }

    async fn request_log(
        &self,
        runtime: &NodeRuntime,
        follower: &State<Follower>,
        (prev_index, prev_term): LogPosition,
    ) -> Option<ClusterMessage<LogReplicationResponse>> {
        let request = LogReplicationRequest {
            prev_index,
            prev_term,
            chunk_size: runtime.config().replication_chunk_size,
        };
        let message = ClusterMessage::new(follower.node_id().clone(), follower.term(), request);
        match runtime
            .context()
            .cluster_nodes
            .ask_for_log(self.leader_id.clone(), message)
            .await
        {
            Ok(response) => Some(response),
            Err(error) => {
                warn!(
                    "[log replication] request to [{}] failed: {error}",
                    self.leader_id
                );
                None
            }
        }
    }

    async fn apply_response(
        &self,
        runtime: &Arc<NodeRuntime>,
        follower: &State<Follower>,
        position: LogPosition,
        response: ClusterMessage<LogReplicationResponse>,
        state: &mut CatchUpState,
        guard: &MutexGuard<'_, Transition>,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let response_term = response.metadata.term;
        if response_term < follower.term() {
            return Ok(CatchUpOutcome::Done);
        }
        // The installed node is the follower we re-checked under the lock, so
        // the single higher-term rule only raises its shared term here.
        if response_term > runtime.context().term() {
            runtime
                .apply_higher_term_locked(response_term, guard, None)
                .await;
        }
        let mut payload = response.payload;

        if let Some(snapshot) = payload.snapshot.take() {
            runtime.install_snapshot(snapshot)?;
            runtime.reset_or_start_countdown();
            state.reset();
            return Ok(CatchUpOutcome::Continue);
        }

        if payload.success {
            let outcome = self.apply_success(runtime, position, payload)?;
            state.probe = None;
            return Ok(outcome);
        }

        self.apply_conflict(runtime, &payload, state)
    }

    fn apply_success(
        &self,
        runtime: &Arc<NodeRuntime>,
        (prev_index, prev_term): LogPosition,
        payload: LogReplicationResponse,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let outcome = runtime
            .context()
            .log
            .append_entries(prev_index, prev_term, payload.entries);
        let last_matched = match outcome {
            AppendOutcome::Accepted { last_matched_index } => last_matched_index,
            AppendOutcome::Rejected {
                conflict_index,
                conflict_term,
            } => {
                return Err(SupervisorError::UnexpectedAppendRejection {
                    conflict_index,
                    conflict_term,
                });
            }
        };
        runtime
            .context()
            .log
            .advance_commit(payload.leader_commit.min(last_matched));
        if payload.leader_last_index < runtime.context().log.last_index() {
            runtime
                .context()
                .log
                .truncate_after(payload.leader_last_index)?;
        }
        runtime.apply_committed()?;
        runtime.reset_or_start_countdown();
        let caught_up = runtime.context().log.last_index() == payload.leader_last_index
            && runtime.context().log.last_term() == payload.leader_last_term;
        Ok(if caught_up {
            CatchUpOutcome::Done
        } else {
            CatchUpOutcome::Continue
        })
    }

    fn apply_conflict(
        &self,
        runtime: &NodeRuntime,
        payload: &LogReplicationResponse,
        state: &mut CatchUpState,
    ) -> Result<CatchUpOutcome, SupervisorError> {
        let local_last = runtime.context().log.last_index();
        let commit = runtime.context().log.commit_index();
        if payload.leader_last_index < local_last {
            if payload.leader_last_index < commit {
                return Err(LogError::CommittedTruncation {
                    index: payload.leader_last_index,
                    commit_index: commit,
                }
                .into());
            }
            runtime
                .context()
                .log
                .truncate_after(payload.leader_last_index)?;
            state.reset();
            return Ok(CatchUpOutcome::Continue);
        }

        let Some(conflict_index) = payload.conflict_index else {
            return Ok(CatchUpOutcome::Done);
        };
        let next_index = conflict_index.saturating_sub(1);
        if conflict_index <= commit {
            return Err(LogError::CommittedTruncation {
                index: next_index,
                commit_index: commit,
            }
            .into());
        }
        let next_term = runtime
            .context()
            .log
            .term_at(next_index)
            .ok_or(NodeStateError::MissingLogEntry { index: next_index })?;
        state.probe = Some((next_index, next_term));
        Ok(CatchUpOutcome::Continue)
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

        if let Err(error) = self.catch_up(context, runtime).await {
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

fn log_version(log: &dyn CommandLog) -> (LogIndex, Term, LogIndex) {
    let last_index = log.last_index();
    let last_term = log.last_term();
    let snapshot_index = log
        .snapshot()
        .map_or_default(|snapshot| snapshot.last_included_index);
    (last_index, last_term, snapshot_index)
}
