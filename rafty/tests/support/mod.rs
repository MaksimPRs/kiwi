//! Shared test doubles for the `rafty` integration tests.
//!
//! Everything here is deliberately small and inspectable: the fakes record what the node
//! asked them to do, can be told to fail, and can simulate slow or unresponsive peers.
//! The default log and storage double wrap the real `InMemoryCommandLog` and
//! `InMemoryStorage` so tests exercise the reference implementations.

#![allow(dead_code)]

use arc_swap::ArcSwap;
use async_trait::async_trait;
use dashmap::DashMap;
use rafty::cluster::{ClusterConfiguration, ClusterId, ClusterMember, ClusterMembership, NodeAddress};
use rafty::job::registry::JobRegistry;
use rafty::job::runtime::{NodeContext, NodeRuntime};
use rafty::log::{AppendOutcome, CommandLog, InMemoryCommandLog, LogEntry, LogError, LogSnapshot};
use rafty::node_state::{Node, NodeId, State, states::Follower, states::Leader};
use rafty::remote_node::{
    CandidateClient, ClusterClient, FollowerClient, JoinClient, LeaderClient, RemoteNode, RemoteNodeError,
};
use rafty::storage::{InMemoryStorage, Storage, StorageError};
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use rafty::transport::model::{ClusterMessage, Key, LogIndex, Term};
use rafty::validation::Valid;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;
use tokio::sync::Notify;

pub const PERIOD: Duration = Duration::from_millis(150);
pub const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);

pub fn config(period: Duration, heartbeat_interval: Duration) -> Arc<NodeConfig> {
    range_config(period, period, heartbeat_interval)
}

pub fn range_config(min: Duration, max: Duration, heartbeat_interval: Duration) -> Arc<NodeConfig> {
    Arc::new(NodeConfig {
        election_timeout: (min..=max).into(),
        heartbeat_interval,
        replication_chunk_size: 1024,
        snapshot_threshold: 1000,
        snapshot_interval: Duration::from_secs(3600),
    })
}

pub fn node_id(value: &str) -> NodeId {
    NodeId::new(value)
}

pub fn key(value: &str) -> Key {
    Key::new(value)
}

pub fn vote_request(from: &str, term: Term) -> ClusterMessage<VoteRequest> {
    ClusterMessage::new(
        node_id(from),
        term,
        VoteRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
        },
    )
}

/// Yields to the runtime so that spawned jobs get a chance to run.
pub async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// Yields until `condition` holds.
///
/// The test task stays runnable throughout, so this never advances a paused clock:
/// it only gives spawned tasks a chance to make progress.
pub async fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..1024 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition did not hold in time");
}

/// Reads the term of the role currently installed in a node snapshot.
pub fn node_term(node: &Node) -> Term {
    match node {
        Node::Follower(state) => state.term(),
        Node::Candidate(state) => state.term(),
        Node::Leader(state) => state.term(),
    }
}

// ---------------------------------------------------------------------------
// Command log
// ---------------------------------------------------------------------------

/// A real in-memory log with injectable failures.
#[derive(Debug, Default)]
pub struct FakeLog {
    inner: InMemoryCommandLog,
    fail_append: AtomicBool,
    fail_compact: AtomicBool,
    fail_install_snapshot: AtomicBool,
    advance_commit_gate: Mutex<Option<Arc<AdvanceCommitGate>>>,
}

/// A one-shot barrier used to pause the next [`CommandLog::advance_commit`].
#[derive(Debug, Default)]
pub struct AdvanceCommitGate {
    state: Mutex<AdvanceCommitState>,
    changed: Condvar,
    entered: Notify,
}

#[derive(Debug, Default)]
struct AdvanceCommitState {
    entered: bool,
    released: bool,
}

impl AdvanceCommitGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Returns a guard that releases the gate when dropped, including while a
    /// failed assertion unwinds the test.
    pub fn release_on_drop(self: &Arc<Self>) -> AdvanceCommitRelease {
        AdvanceCommitRelease { gate: Arc::clone(self) }
    }

    pub async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = self.entered.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.state.lock().unwrap().entered {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("the advance-commit gate was not entered in time");
    }

    fn release(&self) {
        let mut state = self.state.lock().unwrap();
        state.released = true;
        self.changed.notify_all();
    }

    fn wait(&self) {
        let mut state = self.state.lock().unwrap();
        state.entered = true;
        self.entered.notify_waiters();
        self.changed.notify_all();
        while !state.released {
            state = self.changed.wait(state).unwrap();
        }
    }
}

/// Releases an [`AdvanceCommitGate`] on drop so it cannot leave a Tokio worker
/// blocked during runtime shutdown after a test panics.
pub struct AdvanceCommitRelease {
    gate: Arc<AdvanceCommitGate>,
}

impl AdvanceCommitRelease {
    pub fn release(self) {
        self.gate.release();
    }
}

impl Drop for AdvanceCommitRelease {
    fn drop(&mut self) {
        self.gate.release();
    }
}

impl FakeLog {
    pub fn empty() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn append_entry(&self, term: Term, command: Command) -> LogIndex {
        self.inner
            .append(term, command)
            .expect("test append succeeds")
    }

    pub fn fail_append(&self) -> &Self {
        self.fail_append.store(true, Ordering::SeqCst);
        self
    }

    pub fn fail_compact(&self) -> &Self {
        self.fail_compact.store(true, Ordering::SeqCst);
        self
    }

    pub fn fail_install_snapshot(&self) -> &Self {
        self.fail_install_snapshot.store(true, Ordering::SeqCst);
        self
    }

    pub fn block_next_advance_commit(&self, gate: Arc<AdvanceCommitGate>) {
        *self.advance_commit_gate.lock().unwrap() = Some(gate);
    }

    pub fn retained_len(&self) -> usize {
        self.inner.retained_len()
    }
}

impl CommandLog for FakeLog {
    fn append(&self, term: Term, command: Command) -> Result<LogIndex, LogError> {
        if self.fail_append.load(Ordering::SeqCst) {
            return Err(LogError::new("injected append failure"));
        }
        self.inner.append(term, command)
    }

    fn last_index(&self) -> LogIndex {
        self.inner.last_index()
    }

    fn last_term(&self) -> Term {
        self.inner.last_term()
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        self.inner.term_at(index)
    }

    fn entry(&self, index: LogIndex) -> Option<LogEntry> {
        self.inner.entry(index)
    }

    fn entries_after(&self, from: LogIndex, limit: usize) -> Vec<LogEntry> {
        self.inner.entries_after(from, limit)
    }

    fn append_entries(&self, prev_index: LogIndex, prev_term: Term, entries: Vec<LogEntry>) -> AppendOutcome {
        self.inner.append_entries(prev_index, prev_term, entries)
    }

    fn truncate_after(&self, index: LogIndex) -> Result<(), LogError> {
        self.inner.truncate_after(index)
    }

    fn commit_index(&self) -> LogIndex {
        self.inner.commit_index()
    }

    fn advance_commit(&self, index: LogIndex) {
        let gate = self.advance_commit_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
        self.inner.advance_commit(index)
    }

    fn last_applied(&self) -> LogIndex {
        self.inner.last_applied()
    }

    fn advance_applied(&self, index: LogIndex) {
        self.inner.advance_applied(index)
    }

    fn snapshot(&self) -> Option<LogSnapshot> {
        self.inner.snapshot()
    }

    fn compact(&self, snapshot: LogSnapshot) -> Result<(), LogError> {
        if self.fail_compact.load(Ordering::SeqCst) {
            return Err(LogError::new("injected compact failure"));
        }
        self.inner.compact(snapshot)
    }

    fn install_snapshot(&self, snapshot: LogSnapshot) -> Result<(), LogError> {
        if self.fail_install_snapshot.load(Ordering::SeqCst) {
            return Err(LogError::new("injected install_snapshot failure"));
        }
        self.inner.install_snapshot(snapshot)
    }
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// The real in-memory storage with injectable apply failures.
#[derive(Debug, Default)]
pub struct FakeStorage {
    inner: InMemoryStorage,
    fail: AtomicBool,
    applies: AtomicUsize,
}

impl FakeStorage {
    pub fn fail_apply(&self) -> &Self {
        self.fail.store(true, Ordering::SeqCst);
        self
    }

    pub fn allow_apply(&self) -> &Self {
        self.fail.store(false, Ordering::SeqCst);
        self
    }

    pub fn apply_count(&self) -> usize {
        self.applies.load(Ordering::SeqCst)
    }
}

impl Storage for FakeStorage {
    fn apply(&self, command: &Command) -> Result<(), StorageError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(StorageError::new("injected storage failure"));
        }
        self.inner.apply(command)?;
        self.applies.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn get(&self, key: Key) -> Result<Option<Payload>, StorageError> {
        self.inner.get(key)
    }

    fn snapshot(&self) -> Result<Arc<[u8]>, StorageError> {
        self.inner.snapshot()
    }

    fn restore(&self, snapshot: &[u8]) -> Result<(), StorageError> {
        self.inner.restore(snapshot)
    }
}

// ---------------------------------------------------------------------------
// Transport
// ---------------------------------------------------------------------------

type RecordedTerms = Vec<Term>;

type RecordedVoteRequests = Vec<VoteRequest>;

#[derive(Debug, Default)]
pub struct Counters {
    pub heartbeats: AtomicUsize,
    pub votes: AtomicUsize,
    pub log_requests: AtomicUsize,
    pub appends: AtomicUsize,
    pub configurations: AtomicUsize,
    pub joins: AtomicUsize,
    terms: Mutex<RecordedTerms>,
    vote_requests: Mutex<RecordedVoteRequests>,
}

impl Counters {
    pub fn record_term(&self, term: Term) {
        self.terms.lock().unwrap().push(term);
    }

    pub fn terms(&self) -> Vec<Term> {
        self.terms.lock().unwrap().clone()
    }

    pub fn record_vote_request(&self, request: &VoteRequest) {
        self.vote_requests.lock().unwrap().push(request.clone());
    }

    pub fn vote_requests(&self) -> Vec<VoteRequest> {
        self.vote_requests.lock().unwrap().clone()
    }

    pub fn total(&self) -> usize {
        self.heartbeats.load(Ordering::SeqCst)
            + self.votes.load(Ordering::SeqCst)
            + self.log_requests.load(Ordering::SeqCst)
            + self.appends.load(Ordering::SeqCst)
            + self.configurations.load(Ordering::SeqCst)
            + self.joins.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Behavior {
    pub voted: bool,
    pub accepts_configuration: bool,
    pub accepts_append: bool,
    pub append_hang: bool,
    /// Metadata term returned instead of the request term. Tests use this to
    /// simulate a peer that has moved on to a higher term.
    pub response_term: Option<Term>,
    /// Metadata term returned by `append_entries` only, overriding
    /// `response_term` for that call. Allows a vote to succeed while the
    /// winner's election no-op reports a higher term.
    pub append_response_term: Option<Term>,
    pub delay: Option<Duration>,
    pub hang: bool,
}

impl Default for Behavior {
    fn default() -> Self {
        Self {
            voted: true,
            accepts_configuration: true,
            accepts_append: true,
            append_hang: false,
            response_term: None,
            append_response_term: None,
            delay: None,
            hang: false,
        }
    }
}

impl Behavior {
    pub fn approve() -> Self {
        Self::default()
    }

    pub fn reject() -> Self {
        Self {
            voted: false,
            ..Self::default()
        }
    }

    pub fn rejecting_append() -> Self {
        Self {
            accepts_append: false,
            ..Self::default()
        }
    }

    pub fn hanging_append() -> Self {
        Self {
            append_hang: true,
            ..Self::default()
        }
    }

    pub fn hanging() -> Self {
        Self {
            hang: true,
            ..Self::default()
        }
    }

    pub fn rejecting_configuration() -> Self {
        Self {
            accepts_configuration: false,
            ..Self::default()
        }
    }

    pub fn delayed(delay: Duration) -> Self {
        Self {
            delay: Some(delay),
            ..Self::default()
        }
    }

    pub fn reporting_term(term: Term) -> Self {
        Self {
            response_term: Some(term),
            ..Self::default()
        }
    }
}

#[derive(Debug)]
pub struct Recorder {
    pub id: NodeId,
    pub counters: Arc<Counters>,
    pub behavior: Behavior,
}

impl Recorder {
    async fn pause(&self) {
        if let Some(delay) = self.behavior.delay {
            tokio::time::sleep(delay).await;
        }
        if self.behavior.hang {
            futures::future::pending::<()>().await;
        }
    }
}

fn empty_replication_response(prev_index: LogIndex, prev_term: Term) -> LogReplicationResponse {
    LogReplicationResponse {
        success: true,
        entries: Vec::new(),
        leader_commit: LogIndex::default(),
        conflict_index: None,
        conflict_term: None,
        leader_last_index: prev_index,
        leader_last_term: prev_term,
        snapshot: None,
    }
}

#[async_trait]
impl CandidateClient for Recorder {
    async fn ask_for_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        self.counters.votes.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.counters.record_vote_request(&request.payload);
        self.pause().await;
        Ok(ClusterMessage::new(
            self.id.clone(),
            self.behavior.response_term.unwrap_or(request.metadata.term),
            VoteResponse {
                voted: self.behavior.voted,
            },
        ))
    }
}

#[async_trait]
impl FollowerClient for Recorder {
    async fn request_log(
        &self,
        request: &ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        self.counters.log_requests.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.pause().await;
        Ok(ClusterMessage::new(
            self.id.clone(),
            self.behavior.response_term.unwrap_or(request.metadata.term),
            empty_replication_response(request.payload.prev_index, request.payload.prev_term),
        ))
    }
}

#[async_trait]
impl LeaderClient for Recorder {
    async fn append_entries(
        &self,
        request: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        self.counters.appends.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.pause().await;
        if self.behavior.append_hang {
            futures::future::pending::<()>().await;
        }
        Ok(ClusterMessage::new(
            self.id.clone(),
            self.behavior
                .append_response_term
                .or(self.behavior.response_term)
                .unwrap_or(request.metadata.term),
            AppendEntriesResponse {
                success: self.behavior.accepts_append,
                conflict_index: None,
                conflict_term: None,
            },
        ))
    }

    async fn heartbeat(
        &self,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        self.counters.heartbeats.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.pause().await;
        Ok(ClusterMessage::new(
            self.id.clone(),
            self.behavior.response_term.unwrap_or(request.metadata.term),
            HeartbeatResponse {},
        ))
    }

    async fn install_configuration(
        &self,
        request: &ClusterMessage<&ConfigurationBroadcast>,
    ) -> Result<ClusterMessage<ConfigurationAck>, RemoteNodeError> {
        self.counters.configurations.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.pause().await;
        let payload = if self.behavior.accepts_configuration {
            ConfigurationAck::accepted(request.payload.configuration.index)
        } else {
            ConfigurationAck::rejected(LogIndex::default(), "rejected by test double")
        };
        Ok(ClusterMessage::new(
            self.id.clone(),
            self.behavior.response_term.unwrap_or(request.metadata.term),
            payload,
        ))
    }
}

/// A transport that answers join requests with a canned response.
#[derive(Debug)]
pub struct JoinResponder {
    pub id: NodeId,
    pub response: JoinResponse,
    pub calls: AtomicUsize,
}

impl JoinResponder {
    pub fn new(id: &str, response: JoinResponse) -> Arc<Self> {
        Arc::new(Self {
            id: node_id(id),
            response,
            calls: AtomicUsize::new(0),
        })
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl JoinClient for JoinResponder {
    async fn join(
        &self,
        request: &ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, RemoteNodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ClusterMessage::new(
            self.id.clone(),
            request.metadata.term,
            self.response.clone(),
        ))
    }
}

pub fn remote_node(id: &str, counters: Arc<Counters>, behavior: Behavior) -> RemoteNode {
    let recorder = Arc::new(Recorder {
        id: node_id(id),
        counters,
        behavior,
    });
    RemoteNode::new(recorder.clone(), recorder.clone(), recorder)
}

/// Builds a client for `local` whose peer set is exactly `peers` (self excluded).
pub fn cluster_client(local: &str, peers: &[(&str, Arc<Counters>, Behavior)]) -> Arc<ClusterClient> {
    cluster_client_with_peer_map(local, peers).0
}

/// Like [`cluster_client`], but also returns the peer map for lock/lifecycle assertions.
pub fn cluster_client_with_peer_map(
    local: &str,
    peers: &[(&str, Arc<Counters>, Behavior)],
) -> (Arc<ClusterClient>, Arc<DashMap<NodeId, RemoteNode>>) {
    let nodes = DashMap::new();
    for (id, counters, behavior) in peers {
        nodes.insert(node_id(id), remote_node(id, Arc::clone(counters), *behavior));
    }
    let nodes = Arc::new(nodes);
    (
        Arc::new(ClusterClient::new(
            node_id(local),
            Arc::clone(&nodes),
            Duration::from_millis(40),
        )),
        nodes,
    )
}

pub fn test_registry() -> Arc<JobRegistry> {
    Arc::new(JobRegistry::from_current())
}

/// The shared handles a test keeps after injecting them into a supervisor.
pub type NodeHarness = (Arc<NodeSupervisor>, Arc<JobRegistry>, Arc<ArcSwap<Node>>);

/// Injects the shared node handle and job registry into a new supervisor.
///
/// The supervisor gets the same cluster client and log the state was built
/// with: it constructs the catch-up round those handles belong to.
pub fn harness(node: Node, jobs: Arc<JobRegistry>, config: Arc<NodeConfig>) -> NodeHarness {
    harness_with_transition(node, jobs, config, Arc::new(tokio::sync::Mutex::new(Transition)))
}

pub fn harness_with_transition(
    node: Node,
    jobs: Arc<JobRegistry>,
    config: Arc<NodeConfig>,
    transition: Arc<tokio::sync::Mutex<Transition>>,
) -> NodeHarness {
    let handle = Arc::new(ArcSwap::from_pointee(node));
    let runtime = NodeRuntime::new(Arc::clone(&handle), Arc::clone(&jobs), config, transition);
    let supervisor = Arc::new(NodeSupervisor::new(runtime));
    (supervisor, jobs, handle)
}

/// `true` when the shared node currently exposes the follower role.
pub fn is_follower(node: &Node) -> bool {
    matches!(node, Node::Follower(_))
}

/// `true` when the shared node currently exposes the leader role.
pub fn is_leader(node: &Node) -> bool {
    matches!(node, Node::Leader(_))
}

/// Clones the follower state out of the shared node; panics in any other role.
pub fn expect_follower(node: &Node) -> State<Follower> {
    match node {
        Node::Follower(follower) => follower.clone(),
        other => panic!("expected a follower, got {other:?}"),
    }
}

/// Clones the leader state out of the shared node; panics in any other role.
pub fn expect_leader(node: &Node) -> State<Leader> {
    match node {
        Node::Leader(leader) => leader.clone(),
        other => panic!("expected a leader, got {other:?}"),
    }
}

/// Clones the candidate state out of the shared node; panics in any other role.
pub fn expect_candidate(node: &Node) -> State<rafty::node_state::states::Candidate> {
    match node {
        Node::Candidate(candidate) => candidate.clone(),
        other => panic!("expected a candidate, got {other:?}"),
    }
}

pub fn follower_state(
    id: &str,
    log: Arc<dyn CommandLog>,
    storage: Arc<dyn Storage>,
    client: Arc<ClusterClient>,
) -> State<Follower> {
    let context = NodeContext::new(
        node_id(id),
        client,
        log,
        storage,
        Default::default(),
        Default::default(),
    );
    State::<Follower>::new(Arc::new(context))
}

// ---------------------------------------------------------------------------
// Scripted log replication source
// ---------------------------------------------------------------------------

type RecordedRequests = Vec<LogReplicationRequest>;

type QueuedResponses = VecDeque<(Option<Term>, LogReplicationResponse)>;

#[derive(Debug)]
pub struct ScriptedFollower {
    pub id: NodeId,
    requests: Mutex<RecordedRequests>,
    responses: Mutex<QueuedResponses>,
}

impl ScriptedFollower {
    pub fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: node_id(id),
            requests: Mutex::default(),
            responses: Mutex::default(),
        })
    }

    pub fn enqueue(&self, response: LogReplicationResponse) {
        self.responses.lock().unwrap().push_back((None, response));
    }

    /// Enqueues a response whose metadata carries `term` instead of the
    /// request's term, so a test can simulate a leader that has moved on.
    pub fn enqueue_with_term(&self, term: Term, response: LogReplicationResponse) {
        self.responses
            .lock()
            .unwrap()
            .push_back((Some(term), response));
    }

    pub fn enqueue_entries(
        &self,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        leader_last_index: LogIndex,
        leader_last_term: Term,
    ) {
        self.enqueue(LogReplicationResponse {
            success: true,
            entries,
            leader_commit,
            conflict_index: None,
            conflict_term: None,
            leader_last_index,
            leader_last_term,
            snapshot: None,
        });
    }

    pub fn enqueue_snapshot(
        &self,
        snapshot: LogSnapshot,
        leader_commit: LogIndex,
        leader_last_index: LogIndex,
        leader_last_term: Term,
    ) {
        self.enqueue(LogReplicationResponse {
            success: false,
            entries: Vec::new(),
            leader_commit,
            conflict_index: None,
            conflict_term: None,
            leader_last_index,
            leader_last_term,
            snapshot: Some(snapshot),
        });
    }

    pub fn requests(&self) -> Vec<LogReplicationRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl FollowerClient for ScriptedFollower {
    async fn request_log(
        &self,
        request: &ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        self.requests.lock().unwrap().push(request.payload.clone());
        let (response_term, response) = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| {
                (
                    None,
                    empty_replication_response(request.payload.prev_index, request.payload.prev_term),
                )
            });
        Ok(ClusterMessage::new(
            self.id.clone(),
            response_term.unwrap_or(request.metadata.term),
            response,
        ))
    }
}

#[async_trait]
impl CandidateClient for ScriptedFollower {
    async fn ask_for_vote(
        &self,
        _: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        unreachable!("scripted follower is only used for log replication")
    }
}

#[async_trait]
impl LeaderClient for ScriptedFollower {
    async fn append_entries(
        &self,
        _: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        unreachable!("scripted follower is only used for log replication")
    }

    async fn heartbeat(
        &self,
        _: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        unreachable!("scripted follower is only used for log replication")
    }
}

// ---------------------------------------------------------------------------
// Supervisor-backed peer transport
// ---------------------------------------------------------------------------

/// Routes the remote role RPCs directly to another node's supervisor handlers.
///
/// This lets a test wire a real follower to a real leader without a network
/// implementation: `request_log` reaches `handle_log_request`, `append_entries`
/// reaches `process_append_entries`, and so on.
#[derive(Debug)]
pub struct SupervisorPeer {
    pub id: NodeId,
    supervisor: Weak<NodeSupervisor>,
}

impl SupervisorPeer {
    pub fn new(id: &str, supervisor: &Arc<NodeSupervisor>) -> Arc<Self> {
        Arc::new(Self {
            id: node_id(id),
            supervisor: Arc::downgrade(supervisor),
        })
    }

    fn upgrade(&self) -> Option<Arc<NodeSupervisor>> {
        self.supervisor.upgrade()
    }
}

#[async_trait]
impl CandidateClient for SupervisorPeer {
    async fn ask_for_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        Ok(match self.upgrade() {
            Some(supervisor) => match supervisor.process_vote(request.clone()).await {
                Ok(response) => response,
                Err(_) => ClusterMessage::new(
                    self.id.clone(),
                    node_term(&supervisor.load()),
                    VoteResponse { voted: false },
                ),
            },
            None => ClusterMessage::new(self.id.clone(), request.metadata.term, VoteResponse { voted: false }),
        })
    }
}

#[async_trait]
impl FollowerClient for SupervisorPeer {
    async fn request_log(
        &self,
        request: &ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        Ok(match self.upgrade() {
            Some(supervisor) => supervisor.handle_log_request(request.clone()).await,
            None => ClusterMessage::new(
                self.id.clone(),
                request.metadata.term,
                LogReplicationResponse {
                    success: false,
                    entries: Vec::new(),
                    leader_commit: LogIndex::default(),
                    conflict_index: None,
                    conflict_term: None,
                    leader_last_index: LogIndex::default(),
                    leader_last_term: Term::default(),
                    snapshot: None,
                },
            ),
        })
    }
}

#[async_trait]
impl LeaderClient for SupervisorPeer {
    async fn append_entries(
        &self,
        request: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        Ok(match self.upgrade() {
            Some(supervisor) => supervisor.process_append_entries(request.clone()).await,
            None => ClusterMessage::new(
                self.id.clone(),
                request.metadata.term,
                AppendEntriesResponse {
                    success: false,
                    conflict_index: None,
                    conflict_term: None,
                },
            ),
        })
    }

    async fn heartbeat(
        &self,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        Ok(match self.upgrade() {
            Some(supervisor) => {
                let _ = supervisor.process_heartbeat(request.clone()).await;
                ClusterMessage::new(self.id.clone(), node_term(&supervisor.load()), HeartbeatResponse {})
            }
            None => ClusterMessage::new(self.id.clone(), request.metadata.term, HeartbeatResponse {}),
        })
    }
}

/// Builds a client whose only peer is a supervisor-backed transport.
pub fn supervisor_peer_client(local: &str, peer_id: &str, peer: &Arc<NodeSupervisor>) -> Arc<ClusterClient> {
    let transport = SupervisorPeer::new(peer_id, peer);
    let remote = RemoteNode::new(transport.clone(), transport.clone(), transport);
    let nodes = DashMap::from_iter([(node_id(peer_id), remote)]);
    Arc::new(ClusterClient::new(
        node_id(local),
        Arc::new(nodes),
        Duration::from_millis(40),
    ))
}

// ---------------------------------------------------------------------------
// Vote relay
// ---------------------------------------------------------------------------

/// A peer that grants every vote and wakes a test-supplied waiter as soon as the
/// request arrives.
///
/// This lets a test act while the reply is still on its way back to the candidate,
/// instead of racing on timing.
#[derive(Debug)]
pub struct VoteRelay {
    pub id: NodeId,
    pub counters: Arc<Counters>,
    asked: tokio::sync::Semaphore,
}

impl VoteRelay {
    pub fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: node_id(id),
            counters: Arc::new(Counters::default()),
            asked: tokio::sync::Semaphore::new(0),
        })
    }

    /// Resolves once a vote request has arrived; permits stay available, so a
    /// late waiter observes earlier requests too.
    pub async fn wait_until_asked(&self) {
        self.asked
            .acquire()
            .await
            .expect("the relay is never closed")
            .forget();
    }
}

#[async_trait]
impl CandidateClient for VoteRelay {
    async fn ask_for_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        self.counters.votes.fetch_add(1, Ordering::SeqCst);
        self.counters.record_term(request.metadata.term);
        self.asked.add_permits(1);
        Ok(ClusterMessage::new(
            self.id.clone(),
            request.metadata.term,
            VoteResponse { voted: true },
        ))
    }
}

#[async_trait]
impl FollowerClient for VoteRelay {
    async fn request_log(
        &self,
        _: &ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        unreachable!("the vote relay is only used for elections")
    }
}

#[async_trait]
impl LeaderClient for VoteRelay {
    async fn append_entries(
        &self,
        _: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        unreachable!("the vote relay is only used for elections")
    }

    async fn heartbeat(
        &self,
        _: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        unreachable!("the vote relay is only used for elections")
    }
}

/// Builds a client for `local` whose only peer is `relay`.
pub fn vote_relay_client(local: &str, relay: Arc<VoteRelay>) -> Arc<ClusterClient> {
    let id = relay.id.clone();
    let remote = RemoteNode::new(relay.clone(), relay.clone(), relay);
    Arc::new(ClusterClient::new(
        node_id(local),
        Arc::new(DashMap::from_iter([(id, remote)])),
        Duration::from_millis(40),
    ))
}

pub fn scripted_client(leader: &str, scripted: Arc<ScriptedFollower>) -> Arc<ClusterClient> {
    let node = RemoteNode::new(scripted.clone(), scripted.clone(), scripted);
    let nodes = DashMap::from_iter([(node_id(leader), node)]);
    Arc::new(ClusterClient::new(
        node_id("follower"),
        Arc::new(nodes),
        Duration::from_millis(40),
    ))
}

// ---------------------------------------------------------------------------
// Cluster configuration helpers
// ---------------------------------------------------------------------------

pub fn cluster_id(value: &str) -> ClusterId {
    ClusterId::new(value).unwrap()
}

pub fn address(value: &str) -> NodeAddress {
    value.parse().unwrap()
}

#[allow(clippy::type_complexity)]
pub fn configuration(
    cluster: &str,
    index: LogIndex,
    members: &[(&str, &str, fn(NodeId, NodeAddress) -> ClusterMember)],
) -> Valid<ClusterConfiguration> {
    ClusterConfiguration::new(
        cluster_id(cluster),
        index,
        members
            .iter()
            .map(|(id, addr, member_with)| member_with(node_id(id), address(addr))),
    )
    .unwrap()
}

/// Builds a client whose membership is explicit rather than derived from peer ids.
pub fn cluster_client_with_configuration(
    local: &str,
    configuration: Valid<ClusterConfiguration>,
    peers: &[(&str, Arc<Counters>, Behavior)],
) -> Arc<ClusterClient> {
    let nodes = DashMap::with_capacity(peers.len());
    for (id, counters, behavior) in peers {
        nodes.insert(node_id(id), remote_node(id, Arc::clone(counters), *behavior));
    }
    let membership = Arc::new(ClusterMembership::new(configuration));
    Arc::new(ClusterClient::with_membership(
        node_id(local),
        membership,
        Arc::new(nodes),
        Duration::from_millis(40),
    ))
}

/// A remote node whose join client is driven by `responder`.
pub fn joinable_remote(
    id: &str,
    counters: Arc<Counters>,
    behavior: Behavior,
    responder: Arc<JoinResponder>,
) -> RemoteNode {
    let recorder = Arc::new(Recorder {
        id: node_id(id),
        counters,
        behavior,
    });
    RemoteNode::with_join(recorder.clone(), recorder.clone(), recorder, responder)
}
