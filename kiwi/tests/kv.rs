//! Client KV HTTP contract: real single-node consensus for set/get/delete,
//! invalid input without log changes, no-leader/not-leader routing errors, and
//! real HTTP forwarding of a lagging follower's requests to the leader.

use arc_swap::ArcSwap;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, Request, StatusCode, header};
use chrono::Utc;
use dashmap::DashMap;
use di::ServiceProvider;
use http_body_util::BodyExt;
use kiwi::build_peer_router;
use kiwi::build_router;
use kiwi::di_container::{build_provider, build_provider_for};
use kiwi::node::RunningNode;
use rafty::cluster::NodeAddress;
use rafty::config::Config;
use rafty::job::registry::JobRegistry;
use rafty::log::CommandLog;
use rafty::node_state::{Node, NodeId};
use rafty::remote_node::{ClusterClient, RemoteNode, RemoteNodeFactory};
use rafty::storage::Storage;
use rafty::supervisor::NodeSupervisor;
use rafty::transport::model::Key;
use rafty::transport::model::command::{Command, Payload};
use serde_json::{Value as JsonValue, json};
use std::future::IntoFuture;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower::ServiceExt;

const SINGLE_NODE_CONFIG: &str = r#"
config:
  cluster-id: kiwi-kv
  current-node: node1
  listen: 127.0.0.1:19101
  advertise: 127.0.0.1:19101
  request-timeout: 1s
  heartbeat-interval: 20ms
  election-timeout: 40ms
  bootstrap: true
  nodes:
    node1: "127.0.0.1:19101"
"#;

fn config(yaml: &str) -> Config {
    Config::from_yaml(yaml)
        .expect("test configuration must be valid")
        .into_inner()
}

fn put(uri: &str, body: impl Into<Body>) -> Request<Body> {
    Request::builder()
        .method("PUT")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.into())
        .unwrap()
}

fn get(uri: &str) -> Request<Body> {
    Request::get(uri).body(Body::empty()).unwrap()
}

fn delete(uri: &str) -> Request<Body> {
    Request::delete(uri).body(Body::empty()).unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = app.clone().oneshot(request).await.expect("router failed");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body failed")
        .to_bytes()
        .to_vec();
    (status, body)
}

fn json(body: &[u8]) -> JsonValue {
    serde_json::from_slice(body).expect("the response body must be JSON")
}

async fn wait_for_leader(provider: &ServiceProvider) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let node = provider.get_required::<ArcSwap<Node>>();
    loop {
        if matches!(&*node.load_full(), Node::Leader(_)) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for the single-node cluster to elect its leader"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn start_single_node() -> (Router, ServiceProvider, RunningNode) {
    let config = config(SINGLE_NODE_CONFIG);
    let provider = build_provider_for(&config);
    let app = build_router(provider.clone());
    let running = RunningNode::start(
        provider.get_required::<JobRegistry>(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        provider.get_required::<ClusterClient>(),
        provider.get_required::<dyn RemoteNodeFactory>(),
        provider.get_required::<DashMap<NodeId, RemoteNode>>(),
    )
    .await
    .expect("the single-node cluster must start");
    wait_for_leader(&provider).await;
    (app, provider, running)
}

#[tokio::test]
async fn set_get_delete_round_trip_uses_the_consensus_path() {
    let (app, provider, running) = start_single_node().await;
    let storage = provider.get_required::<dyn Storage>();

    // SET -> GET for every supported payload encoding.
    let values = [
        ("integer", r#"{"type":"integer","value":42}"#, "integer", json!(42)),
        ("float", r#"{"type":"float","value":1.5}"#, "float", json!(1.5)),
        (
            "string",
            r#"{"type":"string","value":"hello"}"#,
            "string",
            json!("hello"),
        ),
        (
            "datetime",
            r#"{"type":"datetime","value":"2026-12-31T15:00:00Z"}"#,
            "datetime",
            json!("2026-12-31T15:00:00Z"),
        ),
    ];
    for (key_name, body, kind, expected) in values {
        let uri = format!("/kv/{key_name}");
        let (status, response) = send(&app, put(&uri, body)).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "SET {key_name} failed: {}",
            String::from_utf8_lossy(&response)
        );
        let decoded = json(&response);
        assert_eq!(decoded["key"], key_name);
        assert_eq!(decoded["value"]["type"], kind);

        let (status, response) = send(&app, get(&uri)).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "GET {key_name} failed: {}",
            String::from_utf8_lossy(&response)
        );
        let decoded = json(&response);
        assert_eq!(decoded["key"], key_name);
        assert_eq!(decoded["value"]["type"], kind);
        assert_eq!(decoded["value"]["value"], expected);
    }

    // The values really reached the materialized state through apply.
    assert_eq!(storage.get(Key::new("integer")).unwrap(), Some(Payload::Integer(42)));

    let (status, response) = send(&app, delete("/kv/integer")).await;
    assert_eq!(status, StatusCode::OK);
    let decoded = json(&response);
    assert_eq!(decoded["key"], "integer");
    assert_eq!(decoded["deleted"], true);

    let (status, response) = send(&app, get("/kv/integer")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let decoded = json(&response);
    assert_eq!(decoded["code"], "KeyNotFound");
    assert_eq!(decoded["retryable"], false);

    // Deleting an absent key is idempotent once its delete command commits.
    let (status, _) = send(&app, delete("/kv/integer")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&app, get("/kv/integer")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    running.shutdown().await;
}

#[tokio::test]
async fn invalid_payloads_and_routes_are_4xx_without_log_or_state_changes() {
    let (app, provider, running) = start_single_node().await;
    let log = provider.get_required::<dyn CommandLog>();
    let storage = provider.get_required::<dyn Storage>();
    let before_log = log.last_index();
    let before_state = storage.snapshot().unwrap();

    for body in [
        "{",
        r#"{"type":"object"}"#,
        r#"{"type":"string","value":"x","timestamp":"2026-12-31T15:00:00Z"}"#,
        r#"{"type":"integer","value":"not-an-integer"}"#,
        r#"{"type":"unknown","value":1}"#,
    ] {
        let (status, response) = send(&app, put("/kv/key", body)).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "payload {body} must be rejected: {}",
            String::from_utf8_lossy(&response)
        );
        let decoded = json(&response);
        assert_eq!(decoded["code"], "InvalidPayload");
        assert_eq!(decoded["retryable"], false);
    }

    // Unknown route and unsupported method are 4xx as well.
    let (status, _) = send(&app, get("/kv/too/many")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &app,
        Request::post("/kv/key")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"type":"string","value":"x"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

    // A valid GET of a missing key is an explicit 404 and changes nothing.
    let (status, response) = send(&app, get("/kv/missing")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json(&response)["code"], "KeyNotFound");

    assert_eq!(
        log.last_index(),
        before_log,
        "rejected requests must not append to the log"
    );
    assert_eq!(
        storage.snapshot().unwrap(),
        before_state,
        "rejected requests must not change stored state"
    );

    running.shutdown().await;
}

#[tokio::test]
async fn follower_without_a_leader_reports_no_leader_and_never_writes_locally() {
    let provider = build_provider("node1");
    let app = build_router(provider.clone());
    let log = provider.get_required::<dyn CommandLog>();
    let storage = provider.get_required::<dyn Storage>();
    let before_log = log.last_index();

    for request in [
        put("/kv/key", r#"{"type":"string","value":"x"}"#),
        get("/kv/key"),
        delete("/kv/key"),
    ] {
        let (status, response) = send(&app, request).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let decoded = json(&response);
        assert_eq!(decoded["code"], "NoLeader");
        assert_eq!(decoded["retryable"], true);
    }
    assert_eq!(log.last_index(), before_log);
    assert_eq!(storage.get(Key::new("key")).unwrap(), None);

    // A follower that knows a leader but receives a request that was already
    // forwarded rejects it instead of forwarding again.
    let node = provider.get_required::<ArcSwap<Node>>();
    let stored = node.load_full();
    let mut follower = match &*stored {
        Node::Follower(follower) => follower.clone(),
        other => panic!("a fresh standalone node must be a follower, got {other:?}"),
    };
    follower.set_leader(NodeId::new("node2"));
    node.store(std::sync::Arc::new(Node::Follower(follower)));

    let mut request = put("/kv/key", r#"{"type":"string","value":"x"}"#);
    request
        .headers_mut()
        .insert("x-kiwi-forwarded", HeaderValue::from_static("1"));
    let (status, response) = send(&app, request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let decoded = json(&response);
    assert_eq!(decoded["code"], "NotLeader");
    assert_eq!(decoded["retryable"], true);
    assert_eq!(log.last_index(), before_log);
}

struct LeaderServer {
    provider: ServiceProvider,
    app: Router,
    running: RunningNode,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
    address: NodeAddress,
}

async fn start_leader_with_peer_server() -> LeaderServer {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral localhost port must be available");
    let address: NodeAddress = listener
        .local_addr()
        .expect("listener must have an address")
        .to_string()
        .parse()
        .expect("listener address must parse");
    let yaml = format!(
        "config:\n  cluster-id: kiwi-kv\n  current-node: node1\n  listen: {address}\n  advertise: {address}\n  request-timeout: 1s\n  heartbeat-interval: 20ms\n  election-timeout: 40ms\n  bootstrap: true\n  nodes:\n    node1: \"{address}\"\n"
    );
    let config = config(&yaml);
    let provider = build_provider_for(&config);
    let app = build_router(provider.clone());
    let peer_app = build_peer_router(provider.clone());
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, peer_app)
            .with_graceful_shutdown(async move {
                let _ = receiver.await;
            })
            .into_future()
            .await;
    });
    let running = RunningNode::start(
        provider.get_required::<JobRegistry>(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        provider.get_required::<ClusterClient>(),
        provider.get_required::<dyn RemoteNodeFactory>(),
        provider.get_required::<DashMap<NodeId, RemoteNode>>(),
    )
    .await
    .expect("the leader must start");
    wait_for_leader(&provider).await;
    LeaderServer {
        provider,
        app,
        running,
        shutdown,
        task,
        address,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_forwards_client_requests_to_the_leader_without_reading_stale_local_state() {
    let leader = start_leader_with_peer_server().await;

    // A second node's provider holds a stale materialized value and knows node1 as
    // their leader. No consensus jobs run for this node, so it cannot apply the
    // leader's new writes locally: any request it serves must reach the leader.
    let (node2_listener, node2_address) = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        (listener, address)
    };
    let follower_yaml = format!(
        "config:\n  cluster-id: kiwi-kv\n  current-node: node2\n  listen: {node2_address}\n  advertise: {node2_address}\n  request-timeout: 1s\n  heartbeat-interval: 20ms\n  election-timeout: 40ms\n  bootstrap: true\n  nodes:\n    node1: \"{}\"\n    node2: \"{node2_address}\"\n",
        leader.address
    );
    let follower_provider = build_provider_for(&config(&follower_yaml));
    let follower_node = follower_provider.get_required::<ArcSwap<Node>>();
    let stored = follower_node.load_full();
    let mut follower = match &*stored {
        Node::Follower(follower) => follower.clone(),
        other => panic!("the follower node must start as a follower, got {other:?}"),
    };
    follower.set_leader(NodeId::new("node1"));
    follower_node.store(std::sync::Arc::new(Node::Follower(follower)));
    let follower_storage = follower_provider.get_required::<dyn Storage>();
    follower_storage
        .apply(&Command::Set(
            Key::new("alpha"),
            Payload::String("stale".into()),
            Utc::now(),
        ))
        .expect("the stale test value must be stored");
    let follower_app = build_router(follower_provider.clone());
    let follower_log = follower_provider.get_required::<dyn CommandLog>();
    let follower_log_before = follower_log.last_index();
    let leader_storage = leader.provider.get_required::<dyn Storage>();

    // The follower forwards the write to the real leader over HTTP.
    let (status, response) = send(&follower_app, put("/kv/alpha", r#"{"type":"string","value":"fresh"}"#)).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "forwarded SET failed: {}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(json(&response)["value"]["value"], "fresh");
    assert_eq!(
        leader_storage.get(Key::new("alpha")).unwrap(),
        Some(Payload::String("fresh".into()))
    );
    assert_eq!(
        follower_storage.get(Key::new("alpha")).unwrap(),
        Some(Payload::String("stale".into())),
        "the follower must not have applied the write locally"
    );
    assert_eq!(
        follower_log.last_index(),
        follower_log_before,
        "a follower must never accept a client write into its own log"
    );

    // A GET through the lagging follower must return the leader's fresh value,
    // not its own stale local value.
    let (status, response) = send(&follower_app, get("/kv/alpha")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "forwarded GET failed: {}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(json(&response)["value"]["value"], "fresh");
    assert_eq!(
        follower_storage.get(Key::new("alpha")).unwrap(),
        Some(Payload::String("stale".into())),
        "the follower's local state is still lagging"
    );

    // Missing keys and deletes are resolved by the leader and relayed verbatim.
    let (status, response) = send(&follower_app, get("/kv/missing")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json(&response)["code"], "KeyNotFound");

    let (status, response) = send(&follower_app, delete("/kv/alpha")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&response)["deleted"], true);
    assert_eq!(leader_storage.get(Key::new("alpha")).unwrap(), None);
    let (status, response) = send(&follower_app, get("/kv/alpha")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json(&response)["code"], "KeyNotFound");

    // The leader's own router also serves the same contract.
    let (status, response) = send(&leader.app, get("/kv/alpha")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(json(&response)["code"], "KeyNotFound");

    drop(node2_listener);
    leader.running.shutdown().await;
    let _ = leader.shutdown.send(());
    let _ = leader.task.await;
}
