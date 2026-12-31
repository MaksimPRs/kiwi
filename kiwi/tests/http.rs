//! HTTP contract of the `kiwi` router, exercised in-process through `tower::ServiceExt`.

use arc_swap::ArcSwap;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use di::ServiceProvider;
use http_body_util::BodyExt;
use kiwi::build_router;
use kiwi::di_container::{build_provider, build_provider_for};
use rafty::config::Config;
use rafty::node_state::{Node, NodeId};
use rafty::storage::Storage;
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use rafty::transport::model::{ClusterMessage, Key, LogIndex, Term};
use serde_json::Value as JsonValue;
use std::sync::Arc;
use tower::ServiceExt;

const SINGLE_NODE_CONFIG: &str = r#"
config:
  cluster-id: kiwi-test
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  request-timeout: 2s
  heartbeat-interval: 150ms
  election-timeout: 1s
  bootstrap: true
  nodes:
    node1: "node1:1001"
"#;

const TWO_NODE_CONFIG: &str = r#"
config:
  cluster-id: kiwi-test
  current-node: node1
  listen: 0.0.0.0:1001
  advertise: node1:1001
  request-timeout: 2s
  heartbeat-interval: 150ms
  election-timeout: 1s
  bootstrap: true
  nodes:
    node1: "node1:1001"
    node2: "node2:1002"
"#;

fn app() -> (Router, ServiceProvider) {
    let provider = build_provider("node1");
    (build_router(provider.clone()), provider)
}

fn app_for(yaml: &str) -> (Router, ServiceProvider) {
    let config = Config::from_yaml(yaml).expect("test configuration must be valid");
    let provider = build_provider_for(&config);
    (build_router(provider.clone()), provider)
}

fn post(uri: &str, body: impl Into<Body>) -> Request<Body> {
    Request::post(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.into())
        .unwrap()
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

fn heartbeat(leader: &str, term: u64) -> String {
    serde_json::to_string(&ClusterMessage::new(
        NodeId::new(leader),
        Term::new(term),
        HeartbeatRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
            commit_index: LogIndex::default(),
        },
    ))
    .unwrap()
}

fn vote_request(candidate: &str, term: u64) -> String {
    serde_json::to_string(&ClusterMessage::new(
        NodeId::new(candidate),
        Term::new(term),
        VoteRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
        },
    ))
    .unwrap()
}

fn command() -> Command {
    Command::Set(Key::new("answer"), Payload::Integer(42), Utc::now())
}

fn error_body(body: &[u8]) -> JsonValue {
    serde_json::from_slice(body).expect("error body must be JSON")
}

fn node(provider: &ServiceProvider) -> Arc<ArcSwap<Node>> {
    provider.get_required::<ArcSwap<Node>>()
}

fn promote_to_leader(provider: &ServiceProvider) {
    let node = node(provider);
    let leader = match &*node.load_full() {
        Node::Follower(follower) => follower.clone().into_candidate().into_leader(),
        Node::Candidate(candidate) => candidate.clone().into_leader(),
        Node::Leader(_) => return,
    };
    node.store(Arc::new(Node::Leader(leader)));
}

#[tokio::test]
async fn health_endpoint_reports_ok() {
    let (app, _) = app();

    let (status, body) = send(&app, Request::get("/health").body(Body::empty()).unwrap()).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(String::from_utf8(body).unwrap(), "ok");
}

#[tokio::test]
async fn heartbeat_returns_the_receivers_metadata_and_merges_the_term() {
    let (app, _) = app();

    let (status, body) = send(&app, post("/follower/heartbeat", heartbeat("leader-a", 3))).await;

    assert_eq!(status, StatusCode::OK);
    let decoded: ClusterMessage<HeartbeatResponse> = serde_json::from_slice(&body).unwrap();
    assert_eq!(decoded.metadata.node_id, NodeId::new("node1"));
    assert_eq!(decoded.metadata.term, Term::new(3), "the heartbeat term must be merged");
}

#[tokio::test]
async fn first_heartbeat_from_an_unknown_leader_is_accepted_and_recorded() {
    let (app, provider) = app();

    let (status, _) = send(&app, post("/follower/heartbeat", heartbeat("leader-a", 1))).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a fresh follower must accept its first heartbeat"
    );

    let stored = node(&provider);
    let stored = stored.load_full();
    let follower = match &*stored {
        Node::Follower(follower) => follower,
        other => panic!("heartbeat must keep a fresh node a follower, got {other:?}"),
    };
    assert_eq!(follower.leader_id(), Some(&NodeId::new("leader-a")));
    assert_eq!(follower.term(), Term::new(1));
}

#[tokio::test]
async fn stale_heartbeat_returns_a_structured_error_and_does_not_change_state() {
    let (app, provider) = app();
    let (status, _) = send(&app, post("/follower/heartbeat", heartbeat("leader-a", 5))).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = send(&app, post("/follower/heartbeat", heartbeat("leader-b", 4))).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let decoded = error_body(&body);
    assert_eq!(decoded["code"], "InternalError");
    assert!(decoded["message"].as_str().unwrap().contains("lower"));

    let stored = node(&provider);
    let stored = stored.load_full();
    let follower = match &*stored {
        Node::Follower(follower) => follower,
        other => panic!("a stale heartbeat must not change the role, got {other:?}"),
    };
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), Some(&NodeId::new("leader-a")));
}

#[tokio::test]
async fn malformed_json_is_a_client_error() {
    let (app, _) = app();

    let (status, _) = send(&app, post("/follower/heartbeat", "{")).await;

    assert!(status.is_client_error(), "unexpected status: {status}");
}

#[tokio::test]
async fn missing_content_type_is_rejected() {
    let (app, _) = app();
    let request = Request::post("/follower/heartbeat")
        .body(Body::from(heartbeat("leader-a", 1)))
        .unwrap();

    let (status, _) = send(&app, request).await;

    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn command_on_a_follower_returns_a_structured_error_and_does_not_change_state() {
    let (app, provider) = app();
    let body = serde_json::to_string(&command()).unwrap();

    let (status, response) = send(&app, post("/follower/command", body)).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let decoded = error_body(&response);
    assert_eq!(decoded["code"], "InternalError");
    assert!(
        decoded["message"]
            .as_str()
            .unwrap()
            .contains("not the leader")
    );

    let stored = node(&provider);
    let stored = stored.load_full();
    let follower = match &*stored {
        Node::Follower(follower) => follower,
        other => panic!("a rejected command must not change the role, got {other:?}"),
    };
    assert_eq!(follower.term(), Term::new(0));
    assert_eq!(follower.leader_id(), None);
}

#[tokio::test]
async fn command_on_a_leader_stores_the_value() {
    let (app, provider) = app_for(SINGLE_NODE_CONFIG);
    promote_to_leader(&provider);
    let command = command();

    let (status, body) = send(
        &app,
        post("/follower/command", serde_json::to_string(&command).unwrap()),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected body: {}",
        String::from_utf8_lossy(&body)
    );
    let decoded: Command = serde_json::from_slice(&body).expect("command response must be JSON");
    assert_eq!(decoded, command);

    let storage = provider.get_required::<dyn Storage>();
    assert_eq!(
        storage
            .get(Key::new("answer"))
            .expect("storage read failed"),
        Some(Payload::Integer(42))
    );
}

#[tokio::test]
async fn vote_endpoint_returns_a_vote_response() {
    let (app, _) = app_for(TWO_NODE_CONFIG);

    let (status, body) = send(&app, post("/follower/vote", vote_request("node2", 1))).await;

    assert_eq!(status, StatusCode::OK);
    let decoded: ClusterMessage<VoteResponse> = serde_json::from_slice(&body).expect("vote response must be JSON");
    assert_eq!(decoded.metadata.node_id, NodeId::new("node1"));
    assert_eq!(decoded.metadata.term, Term::new(1));
    assert!(decoded.payload.voted);
}

#[tokio::test]
async fn unknown_route_returns_not_found() {
    let (app, _) = app();

    let (status, _) = send(&app, Request::get("/nope").body(Body::empty()).unwrap()).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn wrong_method_returns_method_not_allowed() {
    let (app, _) = app();

    let (status, _) = send(
        &app,
        Request::get("/follower/heartbeat")
            .body(Body::empty())
            .unwrap(),
    )
    .await;

    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn heartbeat_response_is_json() {
    let (app, _) = app();
    let response = app
        .clone()
        .oneshot(post("/follower/heartbeat", heartbeat("leader-a", 1)))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
}
