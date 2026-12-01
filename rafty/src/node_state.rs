use crate::job::log_replication::LogReplicationJob;
use crate::job::registry::{JobKey, JobRegistry};
use crate::log::CommandLog;
use crate::node_state::states::{Candidate, Follower, Leader, StateOption};
use crate::remote_node::ClusterClient;
use crate::storage::Storage;
use crate::transport::model::command::{Command, CommandType};
use crate::transport::model::common::{CommitRequest, HeartbeatRequest};
use crate::transport::model::log::Cursor;
use crate::transport::model::vote::{VoteRequest, VoteResponse};
use crate::transport::model::{ClusterMessage, Key, NodeAware};
use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::timeout;

#[derive(Debug, Default, Clone, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeId(Arc<str>);

impl NodeId {
    pub fn new(value: &str) -> Self {
        NodeId(Arc::from(value))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_ref()
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

pub mod states {
    use crate::node_state::NodeId;
    use std::fmt::Debug;

    pub(crate) trait StateOption: Debug + Clone {}

    #[derive(Debug, Clone, Default)]
    pub struct Follower {
        pub(super) leader_id: Option<NodeId>,
    }

    impl Follower {
        pub(super) fn new(leader_id: NodeId) -> Self {
            Self {
                leader_id: Some(leader_id),
            }
        }
    }
    impl StateOption for Follower {}

    #[derive(Debug, Clone)]
    pub struct Candidate;
    impl StateOption for Candidate {}

    #[derive(Debug, Clone)]
    pub struct Leader;
    impl StateOption for Leader {}
}

#[derive(Debug)]
pub enum Node {
    Follower(State<Follower>),
    Candidate(State<Candidate>),
    Leader(State<Leader>),
}

#[allow(private_bounds)]
#[derive(Debug, Clone)]
pub struct State<S: StateOption> {
    node_id: NodeId,
    cluster_nodes: Arc<ClusterClient>,
    log: Arc<dyn CommandLog>,
    storage: Arc<dyn Storage>,
    job_registry: Arc<JobRegistry>,
    term: Arc<AtomicU64>,
    state: S,
}

#[allow(private_bounds)]
impl<S: StateOption> State<S> {
    pub fn new(
        node_id: NodeId,
        cluster_nodes: Arc<ClusterClient>,
        log: Arc<dyn CommandLog>,
        storage: Arc<dyn Storage>,
        job_registry: Arc<JobRegistry>,
    ) -> State<Follower> {
        State {
            node_id,
            cluster_nodes,
            log,
            storage,
            job_registry,
            term: Arc::default(),
            state: Follower::default(),
        }
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn term(&self) -> u64 {
        self.term.load(Ordering::Relaxed)
    }

    /// Merges an observed term without changing the role.
    pub(crate) fn observe_term(&self, term: u64) {
        self.term.fetch_max(term, Ordering::Relaxed);
    }

    fn _into<IntoState: StateOption>(self, state: IntoState) -> State<IntoState> {
        State {
            node_id: self.node_id,
            cluster_nodes: self.cluster_nodes,
            log: self.log,
            storage: self.storage,
            job_registry: self.job_registry,
            term: self.term,
            state,
        }
    }

    async fn _push(
        &self,
        command: Command,
        nodes_notification_fn: impl AsyncFn(&ClusterClient, ClusterMessage<Command>) -> Result<()>,
    ) -> Result<()> {
        match command.get_type() {
            CommandType::Read => Ok(()),
            CommandType::Write | CommandType::Modify => {
                // FIXME [RAFTY-8] get rid of cloning
                let command_to_log = command.clone();
                let result = self.log.push(command_to_log);
                if result.is_ok() {
                    // FIXME [RAFTY-9] Decouple notifications to other nodes from the thread, responsible for main logic
                    let message = ClusterMessage::new(
                        self.node_id.clone(),
                        self.term.load(Ordering::Relaxed),
                        command,
                    );
                    nodes_notification_fn(self.cluster_nodes.as_ref(), message).await?
                }
                result
            }
        }
    }

    async fn _commit(
        &self,
        key: Key,
        nodes_notification_fn: impl AsyncFn(&ClusterClient, ClusterMessage<CommitRequest>) -> Result<()>,
    ) -> Result<()> {
        let request = ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            CommitRequest { key: key.clone() },
        );
        // FIXME [RAFTY-9] Decouple notifications to other nodes from the thread, responsible for main logic
        nodes_notification_fn(self.cluster_nodes.as_ref(), request).await?;
        let payload = self.log.commit(key.clone())?;
        self.storage.push(key, payload)?;
        Ok(())
    }

    fn _vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>> {
        if !self.cluster_nodes.exists(&candidate_id) {
            return Err(anyhow!("Node [{candidate_id}] not found."));
        }
        let current_term = self.term.fetch_max(proposed_term, Ordering::Relaxed);
        let payload = VoteResponse {
            voted: proposed_term > current_term,
        };
        Ok(ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            payload,
        ))
    }

    fn _construct_msg<T>(&self, payload: T) -> ClusterMessage<T> {
        ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            payload,
        )
    }
}

impl State<Follower> {
    pub(crate) const LOG_REPLICATION_CHUNK_SIZE: usize = 1024;

    pub fn into_candidate(self) -> State<Candidate> {
        self._into(Candidate)
    }

    /// The leader this follower currently follows, if one is known.
    pub fn leader_id(&self) -> Option<NodeId> {
        self.state.leader_id.clone()
    }

    pub fn set_leader(&mut self, leader_id: NodeId) {
        self.state.leader_id = Some(leader_id);
    }

    pub async fn push(&self, command: Command) -> Result<()> {
        self._push(command, async |_, _| Ok(())).await
    }

    pub async fn commit(&self, key: Key) -> Result<()> {
        self._commit(key, async |_, _| Ok(())).await
    }

    pub fn vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>> {
        self._vote(candidate_id, proposed_term)
    }

    // FIXME get rid of this func. Config instance should be used for replication size, not constant
    pub fn process_heartbeat(&mut self, request: ClusterMessage<HeartbeatRequest>) -> Result<()> {
        self.process_heartbeat_with_chunk_size(request, Self::LOG_REPLICATION_CHUNK_SIZE)
    }

    /// `true` when the heartbeat changes something the shared node or the job
    /// set depends on: a new term, a different leader, or a pending catch-up.
    pub(crate) fn transition_required(&self, request: &ClusterMessage<HeartbeatRequest>) -> bool {
        request.metadata.term != self.term()
            || self.state.leader_id.as_ref() != Some(request.node_id())
            || (!self.job_registry.is_running(JobKey::LogReplication)
                && self.local_cursor() < request.last_change)
    }

    /// Timestamp of the last local log entry, or the epoch for an empty log.
    fn local_cursor(&self) -> Cursor {
        self.log.get_last_change().unwrap_or_default()
    }

    pub(crate) fn process_heartbeat_with_chunk_size(
        &mut self,
        request: ClusterMessage<HeartbeatRequest>,
        chunk_size: usize,
    ) -> Result<()> {
        let previous_term = self
            .term
            .fetch_max(request.metadata.term, Ordering::Relaxed);
        if previous_term > request.metadata.term {
            return Err(anyhow::anyhow!(
                "Request's heartbeat term is lower than node's term"
            ));
        }
        if self.state.leader_id.is_none() || previous_term < request.metadata.term {
            self.set_leader(request.node_id().clone())
        }
        let node_last_entry = self.local_cursor();
        // An incoming heartbeat must not abort a catch-up round already in
        // flight; the next heartbeat starts another one once it is idle.
        if node_last_entry < request.last_change
            && !self.job_registry.is_running(JobKey::LogReplication)
        {
            let cluster_nodes = Arc::clone(&self.cluster_nodes);
            let log = Arc::clone(&self.log);
            let term = Arc::clone(&self.term);
            let Some(leader_id) = self.state.leader_id.clone() else {
                return Err(anyhow!("Unexpected state. Leader ID is None"));
            };
            let replication = LogReplicationJob::new(
                cluster_nodes,
                log,
                node_last_entry,
                term,
                self.node_id.clone(),
                leader_id,
                chunk_size,
            );
            self.job_registry.register_and_start(Arc::new(replication));
        }
        Ok(())
    }

    async fn replicate_log(_since: DateTime<Utc>) {
        todo!()
    }
}

const MAX_TIMEOUT: Duration = Duration::from_millis(500);

impl State<Candidate> {
    pub fn into_leader(self) -> State<Leader> {
        self._into(Leader)
    }

    pub fn into_follower(self, leader_id: NodeId) -> State<Follower> {
        self._into(Follower::new(leader_id))
    }

    pub async fn start_election(self) -> Result<State<Leader>, State<Follower>> {
        self.term.fetch_add(1, Ordering::Relaxed);
        let request = ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            VoteRequest,
        );
        let result = timeout(MAX_TIMEOUT, self.cluster_nodes.ask_for_vote(request)).await;
        match result {
            Ok(Ok(_)) => Ok(self.into_leader()),
            Ok(Err(_)) | Err(_) => Err(self._into(Follower { leader_id: None })),
        }
    }

    pub fn vote(
        &self,
        candidate_id: NodeId,
        proposed_term: u64,
    ) -> Result<ClusterMessage<VoteResponse>> {
        self._vote(candidate_id, proposed_term)
    }
}

impl State<Leader> {
    pub fn into_follower(self, leader_id: NodeId) -> State<Follower> {
        self._into(Follower::new(leader_id))
    }

    pub async fn push(&self, command: Command) -> Result<()> {
        self._push(command, ClusterClient::push).await
    }

    pub async fn commit(&self, key: Key) -> Result<()> {
        self._commit(key, ClusterClient::commit).await
    }

    pub async fn send_heartbeat(&self) -> Result<()> {
        let request = HeartbeatRequest {
            timestamp: Utc::now(),
            last_change: self.log.get_last_change().unwrap_or_default(),
        };
        let message = ClusterMessage::new(
            self.node_id.clone(),
            self.term.load(Ordering::Relaxed),
            request,
        );
        timeout(
            Duration::from_secs(2),
            self.cluster_nodes.heartbeat(message),
        )
        .await?
    }
}
