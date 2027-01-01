//! Real localhost tests for the default HTTP/JSON peer transport.
//!
//! Each test binds one or more ephemeral localhost listeners and drives the actual
//! client traits through them. The three-node test also runs the real lifecycle and
//! cluster client so elections, replication, and catch-up all cross real sockets.

use arc_swap::ArcSwap;
use axum::Router;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::Utc;
use dashmap::DashMap;
use di::ServiceProvider;
use kiwi::build_peer_router;
use kiwi::di_container::build_provider_for;
use kiwi::node::RunningNode;
use kiwi::transport::{HttpRemoteNodeFactory, HttpTransport, paths};
use rafty::cluster::{
    ClusterConfiguration, ClusterId, ClusterMember, ClusterMembership, ConfigChange, ConfigurationEntry, NodeAddress,
};
use rafty::config::Config;
use rafty::job::registry::JobRegistry;
use rafty::log::CommandLog;
use rafty::node_state::{Node, NodeId};
use rafty::remote_node::{
    CandidateClient, ClusterClient, ClusterClientError, FollowerClient, JoinClient, LeaderClient, RemoteNode,
    RemoteNodeError, RemoteNodeFactory,
};
use rafty::storage::Storage;
use rafty::supervisor::NodeSupervisor;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::log::{AppendEntriesRequest, LogReplicationRequest, LogReplicationResponse};
use rafty::transport::model::membership::{ConfigurationBroadcast, JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use rafty::transport::model::{Key, LogIndex, Term};
use std::future::IntoFuture;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const CLUSTER: &str = "kiwi-transport";

fn address(port: u16) -> NodeAddress {
    format!("127.0.0.1:{port}")
        .parse()
        .expect("test address must parse")
}

fn config(yaml: &str) -> Config {
    Config::from_yaml(yaml)
        .expect("test configuration must be valid")
        .into_inner()
}

fn test_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("the test HTTP client configuration must be valid")
}

fn test_transport(address: NodeAddress, timeout: Duration) -> HttpTransport {
    HttpTransport::new(test_client(), address, timeout)
}

fn test_factory(timeout: Duration) -> HttpRemoteNodeFactory {
    HttpRemoteNodeFactory::new(test_client(), timeout)
}

async fn bind_local() -> (TcpListener, NodeAddress) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral localhost port must be available");
    let address = listener
        .local_addr()
        .expect("listener must have an address");
    (
        listener,
        address
            .to_string()
            .parse()
            .expect("listener address must parse"),
    )
}

#[allow(clippy::too_many_arguments)]
fn config_yaml(
    cluster_id: &str,
    current: &str,
    listen: &NodeAddress,
    bootstrap: bool,
    request_timeout: &str,
    heartbeat_interval: &str,
    election_timeout: &str,
    nodes: &[(&str, &NodeAddress)],
) -> String {
    let mut yaml = format!(
        "config:\n  cluster-id: {cluster_id}\n  current-node: {current}\n  listen: {listen}\n  advertise: {listen}\n  request-timeout: {request_timeout}\n  heartbeat-interval: {heartbeat_interval}\n  election-timeout: {election_timeout}\n  bootstrap: {bootstrap}\n  nodes:\n"
    );
    for (id, node_address) in nodes {
        yaml.push_str(&format!("    {id}: \"{node_address}\"\n"));
    }
    yaml
}

/// Starts a configured node with a real peer listener. No consensus jobs run until
/// [`NodeServer::start_consensus`] is called.
async fn start_node(
    current: &str,
    bootstrap: bool,
    election_timeout: &str,
    peers: &[(&str, NodeAddress)],
) -> NodeServer {
    let (listener, listen) = bind_local().await;
    let mut nodes: Vec<(&str, &NodeAddress)> = vec![(current, &listen)];
    for (id, node_address) in peers {
        nodes.push((id, node_address));
    }
    let yaml = config_yaml(
        CLUSTER,
        current,
        &listen,
        bootstrap,
        "1s",
        "20ms",
        election_timeout,
        &nodes,
    );
    let config = config(&yaml);
    let provider = build_provider_for(&config);
    NodeServer::spawn(provider, config, listener, listen).await
}

async fn serve(provider: ServiceProvider, listener: TcpListener) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let app = build_peer_router(provider);
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = receiver.await;
            })
            .into_future()
            .await;
    });
    (shutdown, task)
}

async fn spawn_mock(app: Router) -> (NodeAddress, JoinHandle<()>) {
    let (listener, address) = bind_local().await;
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (address, task)
}

struct NodeServer {
    provider: ServiceProvider,
    config: Config,
    address: NodeAddress,
    running: Option<RunningNode>,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl NodeServer {
    async fn spawn(provider: ServiceProvider, config: Config, listener: TcpListener, address: NodeAddress) -> Self {
        let (shutdown, task) = serve(provider.clone(), listener).await;
        Self {
            provider,
            config,
            address,
            running: None,
            shutdown: Some(shutdown),
            task: Some(task),
        }
    }

    async fn start_consensus(&mut self) {
        self.running = Some(
            RunningNode::start(
                self.provider.get_required::<JobRegistry>(),
                self.config.node_id.clone(),
                self.config.clone(),
                self.provider.get_required::<NodeSupervisor>(),
                self.provider.get_required::<ClusterClient>(),
                self.provider.get_required::<dyn RemoteNodeFactory>(),
                self.provider.get_required::<DashMap<NodeId, RemoteNode>>(),
            )
            .await
            .expect("node must start"),
        );
    }

    async fn stop_server(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    async fn restart_server(&mut self) {
        let listener = TcpListener::bind((self.address.host(), self.address.port()))
            .await
            .expect("the node address must be reusable after its server stopped");
        let (shutdown, task) = serve(self.provider.clone(), listener).await;
        self.shutdown = Some(shutdown);
        self.task = Some(task);
    }

    async fn stop(mut self) {
        if let Some(running) = self.running.take() {
            running.shutdown().await;
        }
        self.stop_server().await;
    }
}

fn promote_to_leader(provider: &ServiceProvider) {
    let node = provider.get_required::<ArcSwap<Node>>();
    let current = node.load_full();
    let leader = match &*current {
        Node::Follower(follower) => follower.clone().into_candidate().into_leader(),
        Node::Candidate(candidate) => candidate.clone().into_leader(),
        Node::Leader(_) => return,
    };
    node.store(Arc::new(Node::Leader(leader)));
}

fn vote_request(candidate: &str, term: u64) -> ClusterMessage<VoteRequest> {
    ClusterMessage::new(
        NodeId::new(candidate),
        Term::new(term),
        VoteRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
        },
    )
}

fn heartbeat(leader: &str, term: u64) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        NodeId::new(leader),
        Term::new(term),
        HeartbeatRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
            commit_index: LogIndex::default(),
        },
    )
}

fn join_request(node: &str, node_address: NodeAddress) -> ClusterMessage<Arc<JoinRequest>> {
    ClusterMessage::new(
        NodeId::new(node),
        Term::default(),
        Arc::new(JoinRequest::new(
            ClusterId::new(CLUSTER).expect("static cluster id"),
            NodeId::new(node),
            node_address,
        )),
    )
}

#[tokio::test]
async fn vote_rpc_round_trips_over_http() {
    let server = start_node("node1", true, "200ms", &[("node2", address(1))]).await;
    let transport = test_transport(server.address.clone(), Duration::from_millis(500));

    let response = transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect("vote over HTTP must succeed");

    assert_eq!(response.metadata.node_id, NodeId::new("node1"));
    assert_eq!(response.metadata.term, Term::new(1));
    assert!(response.payload.voted);
    server.stop().await;
}

#[tokio::test]
async fn heartbeat_round_trips_and_stale_heartbeat_is_a_valid_rejection() {
    let server = start_node("node1", true, "200ms", &[]).await;
    let transport = test_transport(server.address.clone(), Duration::from_millis(500));

    let response = transport
        .heartbeat(&heartbeat("node2", 3))
        .await
        .expect("heartbeat over HTTP must succeed");
    assert_eq!(response.metadata.term, Term::new(3));

    let stale = transport
        .heartbeat(&heartbeat("node2", 2))
        .await
        .expect("a stale heartbeat is a Raft rejection, not a transport failure");
    assert_eq!(
        stale.metadata.term,
        Term::new(3),
        "the rejection must carry the receiver's higher term"
    );

    let node = server.provider.get_required::<ArcSwap<Node>>().load_full();
    match &*node {
        Node::Follower(follower) => {
            assert_eq!(follower.term(), Term::new(3));
            assert_eq!(follower.leader_id(), Some(&NodeId::new("node2")));
        }
        other => panic!("stale heartbeat must not change the role, got {other:?}"),
    }
    server.stop().await;
}

#[tokio::test]
async fn append_entries_round_trips_and_stale_term_is_rejected() {
    let server = start_node("node1", true, "200ms", &[]).await;
    let transport = test_transport(server.address.clone(), Duration::from_millis(500));
    let payload = AppendEntriesRequest {
        prev_index: LogIndex::default(),
        prev_term: Term::default(),
        entries: Vec::new(),
        leader_commit: LogIndex::default(),
    };

    let response = transport
        .append_entries(&ClusterMessage::new(
            NodeId::new("node2"),
            Term::new(2),
            payload.clone(),
        ))
        .await
        .expect("AppendEntries over HTTP must succeed");
    assert!(response.payload.success);
    assert_eq!(response.metadata.term, Term::new(2));

    let rejected = transport
        .append_entries(&ClusterMessage::new(NodeId::new("node2"), Term::new(1), payload))
        .await
        .expect("a stale append is a valid Raft rejection");
    assert!(!rejected.payload.success);
    assert_eq!(rejected.metadata.term, Term::new(2));
    server.stop().await;
}

#[tokio::test]
async fn log_request_transfers_entries_and_the_snapshot_over_http() {
    let server = start_node("node1", true, "200ms", &[]).await;
    promote_to_leader(&server.provider);
    let log = server.provider.get_required::<dyn CommandLog>();
    let entry = log
        .append(
            Term::new(1),
            Command::Set(Key::new("answer"), Payload::Integer(42), Utc::now()),
        )
        .expect("append must succeed");
    log.advance_commit(entry);
    log.advance_applied(entry);
    let transport = test_transport(server.address.clone(), Duration::from_millis(500));
    let request = ClusterMessage::new(
        NodeId::new("node2"),
        Term::default(),
        LogReplicationRequest {
            prev_index: LogIndex::default(),
            prev_term: Term::default(),
            chunk_size: 10,
        },
    );

    let entries_response: ClusterMessage<LogReplicationResponse> = transport
        .request_log(request.clone())
        .await
        .expect("log catch-up over HTTP must succeed");
    assert!(entries_response.payload.success);
    assert_eq!(entries_response.payload.entries.len(), 1);
    assert_eq!(entries_response.payload.entries[0].index, entry);

    let snapshot_index = server
        .provider
        .get_required::<NodeSupervisor>()
        .snapshot()
        .expect("snapshot must succeed")
        .expect("a snapshot must be produced");
    assert_eq!(snapshot_index, entry);

    let snapshot_response = transport
        .request_log(request)
        .await
        .expect("snapshot transfer over HTTP must succeed");
    let snapshot = snapshot_response
        .payload
        .snapshot
        .expect("the log response must carry the snapshot");
    assert_eq!(snapshot.last_included_index, entry);
    assert!(!snapshot.data.is_empty());
    server.stop().await;
}

#[tokio::test]
async fn join_rpc_admits_on_the_leader_and_redirects_from_a_follower() {
    let leader = start_node("node1", true, "200ms", &[]).await;
    promote_to_leader(&leader.provider);
    let transport = test_transport(leader.address.clone(), Duration::from_millis(500));
    let request = join_request("node4", address(4));

    let accepted = transport
        .join(&request)
        .await
        .expect("join over HTTP must succeed");
    match accepted.payload {
        JoinResponse::Accepted {
            leader_id,
            configuration,
            voter,
        } => {
            assert_eq!(leader_id, NodeId::new("node1"));
            assert!(!voter);
            assert!(configuration.is_learner(&NodeId::new("node4")));
        }
        other => panic!("expected an accepted join, got {other:?}"),
    }
    leader.stop().await;

    let follower = start_node("node2", true, "200ms", &[("node1", address(1))]).await;
    follower
        .provider
        .get_required::<NodeSupervisor>()
        .step_down(NodeId::new("node1"))
        .await
        .expect("a follower can record a known leader");
    let transport = test_transport(follower.address.clone(), Duration::from_millis(500));
    let redirected = transport
        .join(&request)
        .await
        .expect("join over HTTP must succeed");
    match redirected.payload {
        JoinResponse::Redirect {
            leader_id,
            address: leader_address,
        } => {
            assert_eq!(leader_id, NodeId::new("node1"));
            assert_eq!(leader_address, address(1));
        }
        other => panic!("expected a join redirect, got {other:?}"),
    }
    follower.stop().await;
}

#[tokio::test]
async fn configuration_broadcast_round_trips_and_stale_terms_are_rejected() {
    let server = start_node("node1", true, "200ms", &[]).await;
    let cluster_client = server.provider.get_required::<ClusterClient>();
    let current = cluster_client.configuration();
    let change = ConfigChange::AddLearner {
        node_id: NodeId::new("node4"),
        address: address(4),
    };
    let next = current.applied(&change).expect("the change must be valid");
    let entry = ConfigurationEntry::new(next.index, Term::new(1), change);
    let broadcast = ConfigurationBroadcast {
        entry,
        configuration: next,
    };
    let transport = test_transport(server.address.clone(), Duration::from_millis(500));

    let message = ClusterMessage::new(NodeId::new("node1"), Term::new(1), &broadcast);
    let ack = transport
        .install_configuration(&message)
        .await
        .expect("configuration replication over HTTP must succeed");
    assert!(ack.payload.is_accepted());
    let stored = cluster_client.configuration();
    assert!(stored.is_learner(&NodeId::new("node4")));
    assert_eq!(stored.index, LogIndex::new(1));

    let stale = ClusterMessage::new(NodeId::new("node1"), Term::default(), &broadcast);
    let ack = transport
        .install_configuration(&stale)
        .await
        .expect("a stale configuration is a valid Raft rejection");
    assert!(!ack.payload.is_accepted());
    assert!(
        ack.payload
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("stale term"))
    );
    server.stop().await;
}

#[tokio::test]
async fn transport_failures_are_distinct_from_raft_rejections() {
    // Connection refused: reserve and immediately release a localhost port.
    let closed = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port must be available");
    let closed_address: NodeAddress = closed
        .local_addr()
        .expect("listener must have an address")
        .to_string()
        .parse()
        .expect("listener address must parse");
    drop(closed);
    let unreachable_transport = test_transport(closed_address, Duration::from_millis(300));
    let error = unreachable_transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect_err("a refused connection must not look like a Raft response");
    assert!(
        matches!(error, RemoteNodeError::Unreachable(_)),
        "unexpected error: {error:?}"
    );

    // Timeout: the server accepts but does not answer before the transport deadline.
    let slow = Router::new().route(
        paths::VOTE,
        post(|| async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            axum::Json(ClusterMessage::new(
                NodeId::new("node2"),
                Term::new(1),
                VoteResponse { voted: true },
            ))
        }),
    );
    let (slow_address, slow_task) = spawn_mock(slow).await;
    let slow_transport = test_transport(slow_address, Duration::from_millis(80));
    let error = slow_transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect_err("a timeout must not look like a Raft response");
    assert!(matches!(error, RemoteNodeError::Timeout), "unexpected error: {error:?}");
    slow_task.abort();
    let _ = slow_task.await;

    // Non-2xx: the server answered, but not with a Raft response.
    let failing = Router::new().route(
        paths::VOTE,
        post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
    );
    let (failing_address, failing_task) = spawn_mock(failing).await;
    let failing_transport = test_transport(failing_address, Duration::from_millis(500));
    let error = failing_transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect_err("a non-2xx response must not look like a Raft response");
    match error {
        RemoteNodeError::HttpStatus { status, body } => {
            assert_eq!(status, 500);
            assert_eq!(body, "boom");
        }
        other => panic!("unexpected error: {other:?}"),
    }
    failing_task.abort();
    let _ = failing_task.await;

    // Invalid body: 2xx is not enough; the body must decode.
    let invalid = Router::new().route(paths::VOTE, post(|| async { (StatusCode::OK, "not json") }));
    let (invalid_address, invalid_task) = spawn_mock(invalid).await;
    let invalid_transport = test_transport(invalid_address, Duration::from_millis(500));
    let error = invalid_transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect_err("an invalid body must not look like a Raft response");
    assert!(
        matches!(error, RemoteNodeError::InvalidResponse(_)),
        "unexpected error: {error:?}"
    );
    invalid_task.abort();
    let _ = invalid_task.await;
}

#[tokio::test]
async fn the_di_owned_client_does_not_follow_redirects() {
    let (closed_listener, closed_address) = bind_local().await;
    drop(closed_listener);
    let location = format!("http://{closed_address}{}", paths::VOTE);
    let redirect = Router::new().route(
        paths::VOTE,
        post(move || {
            let location = location.clone();
            async move { axum::response::Redirect::temporary(&location) }
        }),
    );
    let (redirect_address, redirect_task) = spawn_mock(redirect).await;
    let provider = kiwi::di_container::build_provider("redirect-test");
    let transport = HttpTransport::new(
        provider.get_required::<reqwest::Client>().as_ref().clone(),
        redirect_address,
        Duration::from_millis(500),
    );

    let error = transport
        .ask_for_vote(&vote_request("node2", 1))
        .await
        .expect_err("a redirect must not be followed to a different endpoint");
    match error {
        RemoteNodeError::HttpStatus { status, .. } => assert_eq!(status, 307),
        other => panic!("unexpected error: {other:?}"),
    }

    redirect_task.abort();
    let _ = redirect_task.await;
}

#[tokio::test]
async fn transport_failures_do_not_count_toward_quorum() {
    let approving = start_node("node2", true, "200ms", &[("node1", address(1))]).await;
    let slow = Router::new().route(
        paths::VOTE,
        post(|| async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            axum::Json(ClusterMessage::new(
                NodeId::new("node3"),
                Term::new(99),
                VoteResponse { voted: true },
            ))
        }),
    );
    let (slow_address, slow_task) = spawn_mock(slow).await;
    let closed = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port must be available");
    let closed_address: NodeAddress = closed
        .local_addr()
        .expect("listener must have an address")
        .to_string()
        .parse()
        .expect("listener address must parse");
    drop(closed);

    let configuration = ClusterConfiguration::new(
        ClusterId::new(CLUSTER).expect("static cluster id"),
        LogIndex::default(),
        vec![
            ClusterMember::voter(NodeId::new("node1"), address(1)),
            ClusterMember::voter(NodeId::new("node2"), address(2)),
            ClusterMember::voter(NodeId::new("node3"), address(3)),
            ClusterMember::voter(NodeId::new("node4"), address(4)),
        ],
    )
    .expect("test configuration must be valid");
    let membership = Arc::new(ClusterMembership::new(configuration));
    let remotes = Arc::new(DashMap::new());
    for (id, remote_address, timeout) in [
        ("node2", approving.address.clone(), Duration::from_millis(300)),
        ("node3", slow_address, Duration::from_millis(300)),
        ("node4", closed_address, Duration::from_millis(300)),
    ] {
        let transport = Arc::new(test_transport(remote_address, timeout));
        remotes.insert(NodeId::new(id), transport.remote_node());
    }
    let client = ClusterClient::with_membership(NodeId::new("node1"), membership, remotes, Duration::from_millis(150));
    let term = AtomicU64::new(1);

    let error = client
        .ask_for_vote(&term, vote_request("node1", 1))
        .await
        .expect_err("one valid vote is below the two remote votes this quorum needs");
    assert!(
        matches!(error, ClusterClientError::RemoteCallFailed(_)),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        term.load(Ordering::Relaxed),
        1,
        "failed calls must not change the election term"
    );

    approving.stop().await;
    slow_task.abort();
    let _ = slow_task.await;
}

#[tokio::test]
async fn factory_creates_transports_for_runtime_added_members() {
    let peer = start_node("node2", true, "200ms", &[]).await;
    let local = ClusterConfiguration::new(
        ClusterId::new(CLUSTER).expect("static cluster id"),
        LogIndex::default(),
        vec![ClusterMember::voter(NodeId::new("node1"), address(1))],
    )
    .expect("test configuration must be valid");
    let remotes = Arc::new(DashMap::new());
    let client = ClusterClient::with_membership(
        NodeId::new("node1"),
        Arc::new(ClusterMembership::new(local)),
        Arc::clone(&remotes),
        Duration::from_millis(500),
    )
    .with_factory(Arc::new(test_factory(Duration::from_millis(500))));
    let next = ClusterConfiguration::new(
        ClusterId::new(CLUSTER).expect("static cluster id"),
        LogIndex::default(),
        vec![
            ClusterMember::voter(NodeId::new("node1"), address(1)),
            ClusterMember::learner(NodeId::new("node2"), peer.address.clone()),
        ],
    )
    .expect("test configuration must be valid")
    .into_inner();

    client
        .install_snapshot(next)
        .expect("installing the snapshot must build the new member's transport");
    assert!(
        remotes.contains_key(&NodeId::new("node2")),
        "the factory must install a transport for the runtime-added member"
    );

    client
        .heartbeat(heartbeat("node1", 1))
        .await
        .expect("the factory-built transport must reach the new member over HTTP");
    peer.stop().await;
}

fn leader_index(servers: &[NodeServer]) -> Vec<usize> {
    servers
        .iter()
        .enumerate()
        .filter(|(_, server)| {
            matches!(
                &*server.provider.get_required::<ArcSwap<Node>>().load_full(),
                Node::Leader(_)
            )
        })
        .map(|(index, _)| index)
        .collect()
}

async fn wait_for_single_leader(servers: &[NodeServer], timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let leaders = leader_index(servers);
        if leaders.len() == 1 {
            return leaders[0];
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for exactly one leader; leaders: {leaders:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn push_command(provider: &ServiceProvider, command: Command) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let node = provider.get_required::<ArcSwap<Node>>();
    loop {
        let leader = match &*node.load_full() {
            Node::Leader(leader) => Some(leader.clone()),
            _ => None,
        };
        if let Some(leader) = leader
            && leader.push(command.clone()).await.is_ok()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the current leader to commit a write"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_value(server: &NodeServer, key: &Key, expected: Payload, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if server
            .provider
            .get_required::<dyn Storage>()
            .get(key.clone())
            .expect("storage read must succeed")
            == Some(expected.clone())
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for [{key:?}] to reach every node"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_exchanges_peer_rpcs_over_http_and_catches_up() {
    let (listener1, address1) = bind_local().await;
    let (listener2, address2) = bind_local().await;
    let (listener3, address3) = bind_local().await;
    let addresses = [address1, address2, address3];
    let ids = ["node1", "node2", "node3"];
    let listeners = [listener1, listener2, listener3];
    // Node 1 should win first; node 3's long timeout keeps it from campaigning
    // while its listener is deliberately stopped in the catch-up phase.
    let elections = ["140ms", "500ms", "30s"];
    let mut servers = Vec::new();
    for (index, listener) in listeners.into_iter().enumerate() {
        let nodes: Vec<(&str, &NodeAddress)> = ids
            .iter()
            .enumerate()
            .map(|(node_index, id)| (*id, &addresses[node_index]))
            .collect();
        let yaml = config_yaml(
            "kiwi-cluster",
            ids[index],
            &addresses[index],
            true,
            "250ms",
            "20ms",
            elections[index],
            &nodes,
        );
        let node_config = config(&yaml);
        let provider = build_provider_for(&node_config);
        servers.push(NodeServer::spawn(provider, node_config, listener, addresses[index].clone()).await);
    }
    for server in &mut servers {
        server.start_consensus().await;
    }
    for server in &servers {
        assert_eq!(
            server
                .provider
                .get_required::<DashMap<NodeId, RemoteNode>>()
                .len(),
            2,
            "each node must seed transports for its two configured peers"
        );
    }

    let leader = wait_for_single_leader(&servers, Duration::from_secs(5)).await;
    assert_ne!(leader, 2, "node3 must not win this test's election");
    let leader_provider = servers[leader].provider.clone();

    let first_key = Key::new("first");
    push_command(
        &leader_provider,
        Command::Set(first_key.clone(), Payload::Integer(1), Utc::now()),
    )
    .await;
    for server in &servers {
        wait_for_value(server, &first_key, Payload::Integer(1), Duration::from_secs(5)).await;
    }

    // Take node3's inbound listener down. The remaining quorum can still commit;
    // node3 misses the append and must catch up through the leader's log endpoint
    // when its listener returns.
    servers[2].stop_server().await;
    let second_key = Key::new("second");
    push_command(
        &leader_provider,
        Command::Set(second_key.clone(), Payload::Integer(2), Utc::now()),
    )
    .await;
    wait_for_value(
        &servers[leader],
        &second_key,
        Payload::Integer(2),
        Duration::from_secs(5),
    )
    .await;
    let remaining = (leader + 1) % 2;
    wait_for_value(
        &servers[remaining],
        &second_key,
        Payload::Integer(2),
        Duration::from_secs(5),
    )
    .await;

    servers[2].restart_server().await;
    wait_for_value(&servers[2], &second_key, Payload::Integer(2), Duration::from_secs(10)).await;
    for server in &servers {
        wait_for_value(server, &second_key, Payload::Integer(2), Duration::from_secs(5)).await;
    }

    // A live fourth node joins through the cluster's HTTP join endpoint. The
    // leader admits it and broadcasts the configuration to the existing peers
    // over HTTP; the new member is then replicated to like any other peer.
    let (listener4, address4) = bind_local().await;
    let joiner_yaml = config_yaml(
        "kiwi-cluster",
        "node4",
        &address4,
        false,
        "250ms",
        "20ms",
        "30s",
        &[("node1", &addresses[0])],
    );
    let joiner_config = config(&joiner_yaml);
    let joiner_provider = build_provider_for(&joiner_config);
    let mut node4 = NodeServer::spawn(joiner_provider, joiner_config, listener4, address4).await;
    node4.start_consensus().await;
    let node4_id = NodeId::new("node4");
    let join_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let joined = servers.iter().all(|server| {
            server
                .provider
                .get_required::<ClusterClient>()
                .configuration()
                .contains(&node4_id)
        }) && node4
            .provider
            .get_required::<ClusterClient>()
            .exists(&node4_id);
        if joined {
            break;
        }
        assert!(
            Instant::now() < join_deadline,
            "timed out waiting for node4 to join and for the configuration broadcast"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let third_key = Key::new("third");
    push_command(
        &leader_provider,
        Command::Set(third_key.clone(), Payload::Integer(3), Utc::now()),
    )
    .await;
    wait_for_value(&node4, &third_key, Payload::Integer(3), Duration::from_secs(5)).await;

    node4.stop().await;
    for server in servers {
        server.stop().await;
    }
}
