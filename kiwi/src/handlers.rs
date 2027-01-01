use crate::error::Error;
use crate::kv::{self, DeleteResponse, KvError, PayloadJson, ValueResponse};
use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::Path;
use axum::http::{HeaderMap, HeaderValue, Uri, header};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use di_axum::Inject;
use rafty::cluster::NodeAddress;
use rafty::node_state::{Node, NodeId, NodeStateError, State, states::Leader};
use rafty::remote_node::ClusterClient;
use rafty::supervisor::{NodeSupervisor, SupervisorError};
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::Key;
use rafty::transport::model::Term;
use rafty::transport::model::command::Command;
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use reqwest::Method;
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use std::time::Duration;

/// Marks a KV request that has already been forwarded once.
///
/// A follower that receives a marked request does not forward it again, so a
/// stale routing view cannot bounce a request around the cluster forever.
const FORWARDED_HEADER: &str = "x-kiwi-forwarded";

fn node_metadata(supervisor: &NodeSupervisor) -> (NodeId, Term) {
    let node = supervisor.load();
    match &*node {
        Node::Follower(state) => (state.node_id().clone(), state.term()),
        Node::Candidate(state) => (state.node_id().clone(), state.term()),
        Node::Leader(state) => (state.node_id().clone(), state.term()),
    }
}

/// Handles an inbound leader heartbeat through the supervisor.
///
/// The response carries this node's metadata read after the operation, so its term
/// reflects the term merged from the request.
pub async fn heartbeat(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<HeartbeatRequest>>,
) -> Result<Json<ClusterMessage<HeartbeatResponse>>, Error> {
    supervisor.process_heartbeat(request).await?;

    let (node_id, term) = node_metadata(&supervisor);
    Ok(Json(ClusterMessage::new(node_id, term, HeartbeatResponse {})))
}

/// Peer heartbeat endpoint: a stale-term heartbeat is a valid Raft rejection.
///
/// It still answers with this node's metadata (and therefore its higher term), so
/// the caller can step down. The transport must not confuse this with an HTTP
/// failure.
pub async fn peer_heartbeat(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<HeartbeatRequest>>,
) -> Result<Json<ClusterMessage<HeartbeatResponse>>, Error> {
    match supervisor.process_heartbeat(request).await {
        Ok(()) | Err(SupervisorError::StaleHeartbeat { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let (node_id, term) = node_metadata(&supervisor);
    Ok(Json(ClusterMessage::new(node_id, term, HeartbeatResponse {})))
}

/// Handles an inbound vote request through the supervisor.
pub async fn vote(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<VoteRequest>>,
) -> Result<Json<ClusterMessage<VoteResponse>>, Error> {
    match supervisor.process_vote(request).await {
        Ok(response) => Ok(Json(response)),
        // A vote from a node the receiver does not consider a member is a valid
        // rejection, not a transport failure.
        Err(SupervisorError::Node(NodeStateError::UnknownCandidate { .. })) => {
            let (node_id, term) = node_metadata(&supervisor);
            Ok(Json(ClusterMessage::new(node_id, term, VoteResponse { voted: false })))
        }
        Err(error) => Err(error.into()),
    }
}

/// Handles an inbound `AppendEntries` push through the supervisor.
pub async fn append_entries(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<AppendEntriesRequest>>,
) -> Json<ClusterMessage<AppendEntriesResponse>> {
    Json(supervisor.process_append_entries(request).await)
}

/// Serves a follower catch-up request through the supervisor.
///
/// The response carries both missing entries and, when the follower is below the
/// leader's snapshot boundary, the snapshot itself.
pub async fn log_request(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<LogReplicationRequest>>,
) -> Json<ClusterMessage<LogReplicationResponse>> {
    Json(supervisor.handle_log_request(request).await)
}

/// Handles a join request in the node's current role.
///
/// The leader performs the existing membership-change path; followers redirect and
/// candidates reject. Only a real operation failure becomes an HTTP error.
pub async fn join(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<JoinRequest>>,
) -> Result<Json<ClusterMessage<JoinResponse>>, Error> {
    let node = supervisor.load();
    Ok(Json(node.handle_join(request).await?))
}

/// Applies a replicated configuration entry through the existing node entry point.
pub async fn configuration(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<ConfigurationBroadcast>>,
) -> Json<ClusterMessage<ConfigurationAck>> {
    let node = supervisor.load();
    Json(node.apply_configuration(&request))
}

/// Applies a client command on the leader and echoes it back.
///
/// Followers and candidates reject the command without changing the node state.
pub async fn command(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(command): Json<Command>,
) -> Result<Json<Command>, Error> {
    let leader = match &*supervisor.load() {
        Node::Leader(leader) => leader.clone(),
        Node::Follower(follower) => {
            return Err(NodeStateError::NotLeader {
                node_id: follower.node_id().clone(),
            }
            .into());
        }
        Node::Candidate(candidate) => {
            return Err(NodeStateError::NotLeader {
                node_id: candidate.node_id().clone(),
            }
            .into());
        }
    };

    leader.push(command.clone()).await?;
    Ok(Json(command))
}

enum Route {
    Local(State<Leader>),
    Forward { leader_id: NodeId, address: NodeAddress },
}

/// Resolves where a client KV request should be handled.
///
/// Only the leader handles a request locally. A follower forwards to the leader
/// it knows, and a candidate or leaderless follower reports that no leader is
/// available. A forwarded request that arrives at a non-leader is rejected
/// instead of being forwarded again.
fn route_for_client(
    supervisor: &NodeSupervisor,
    cluster_client: &ClusterClient,
    forwarded: bool,
) -> Result<Route, KvError> {
    let node = supervisor.load();
    match &*node {
        Node::Leader(leader) => Ok(Route::Local(leader.clone())),
        Node::Follower(follower) => {
            let node_id = follower.node_id().clone();
            let Some(leader_id) = follower.leader_id().cloned() else {
                return Err(KvError::NoLeader);
            };
            if forwarded {
                return Err(KvError::NotLeader { node_id });
            }
            let Some(address) = cluster_client.address_of(&leader_id) else {
                return Err(KvError::LeaderUnavailable {
                    leader_id,
                    message: "no advertised address is known for the leader".to_owned(),
                });
            };
            Ok(Route::Forward { leader_id, address })
        }
        Node::Candidate(candidate) => {
            if forwarded {
                Err(KvError::NotLeader {
                    node_id: candidate.node_id().clone(),
                })
            } else {
                Err(KvError::NoLeader)
            }
        }
    }
}

fn path_and_query(uri: &Uri) -> String {
    uri.path_and_query()
        .map(|value| value.as_str().to_owned())
        .unwrap_or_else(|| uri.path().to_owned())
}

/// Forwards one client request to the leader's advertised peer address.
///
/// The leader's status and JSON body are relayed verbatim, so the caller sees
/// the leader's own `KeyNotFound`/`InvalidPayload`/`ApplyFailed` result. A
/// transport failure is reported as a retryable error; a timeout is `504`.
async fn forward_to_leader(
    client: &reqwest::Client,
    leader_id: NodeId,
    address: NodeAddress,
    timeout: Duration,
    method: Method,
    path_and_query: &str,
    body: Option<&[u8]>,
) -> Response {
    // The leader may need its full quorum timeout to answer; the forwarding hop
    // must not cut that answer off at the same deadline.
    let forward_timeout = timeout.saturating_mul(2);
    let response = match client
        .request(method, format!("http://{address}{path_and_query}"))
        .timeout(forward_timeout)
        .header(FORWARDED_HEADER, "1")
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .body(body.unwrap_or_default().to_vec())
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) if error.is_timeout() => return KvError::Timeout.into_response(),
        Err(error) => {
            return KvError::LeaderUnavailable {
                leader_id,
                message: format!("request to [{address}] failed: {error}"),
            }
            .into_response();
        }
    };
    let status = response.status();
    let bytes = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(error) if error.is_timeout() => return KvError::Timeout.into_response(),
        Err(error) => {
            return KvError::LeaderUnavailable {
                leader_id,
                message: format!("request to [{address}] failed: {error}"),
            }
            .into_response();
        }
    };
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

async fn handle_set(
    supervisor: &NodeSupervisor,
    cluster_client: &ClusterClient,
    timeout: Duration,
    client: &reqwest::Client,
    key: String,
    forwarded: bool,
    path: String,
    body: Bytes,
) -> Result<Response, KvError> {
    kv::validate_key(&key)?;
    let payload = kv::parse_payload(&body)?.into_payload();
    match route_for_client(supervisor, cluster_client, forwarded)? {
        Route::Local(leader) => {
            let command = Command::Set(Key::new(&key), payload.clone(), Utc::now());
            kv::validate_write_command(&command)?;
            leader.push(command).await?;
            let value = PayloadJson::from_payload(payload)?;
            Ok(Json(ValueResponse { key, value }).into_response())
        }
        Route::Forward { leader_id, address } => Ok(forward_to_leader(
            client,
            leader_id,
            address,
            timeout,
            Method::PUT,
            &path,
            Some(body.as_ref()),
        )
        .await),
    }
}

async fn handle_get(
    supervisor: &NodeSupervisor,
    cluster_client: &ClusterClient,
    timeout: Duration,
    client: &reqwest::Client,
    key: String,
    forwarded: bool,
    path: String,
) -> Result<Response, KvError> {
    kv::validate_key(&key)?;
    match route_for_client(supervisor, cluster_client, forwarded)? {
        Route::Local(leader) => {
            let value = leader
                .linearizable_get(Key::new(&key))
                .await
                .map_err(|error| match error {
                    NodeStateError::Storage(error) => KvError::StorageFailed(error.to_string()),
                    other => KvError::from(other),
                })?;
            let Some(payload) = value else {
                return Err(KvError::KeyNotFound { key });
            };
            let value = PayloadJson::from_payload(payload)?;
            Ok(Json(ValueResponse { key, value }).into_response())
        }
        Route::Forward { leader_id, address } => {
            Ok(forward_to_leader(client, leader_id, address, timeout, Method::GET, &path, None).await)
        }
    }
}

async fn handle_delete(
    supervisor: &NodeSupervisor,
    cluster_client: &ClusterClient,
    timeout: Duration,
    client: &reqwest::Client,
    key: String,
    forwarded: bool,
    path: String,
) -> Result<Response, KvError> {
    kv::validate_key(&key)?;
    match route_for_client(supervisor, cluster_client, forwarded)? {
        Route::Local(leader) => {
            let command = Command::Delete(Key::new(&key), Utc::now());
            kv::validate_write_command(&command)?;
            leader.push(command).await?;
            Ok(Json(DeleteResponse { key, deleted: true }).into_response())
        }
        Route::Forward { leader_id, address } => {
            Ok(forward_to_leader(client, leader_id, address, timeout, Method::DELETE, &path, None).await)
        }
    }
}

/// `PUT /kv/{key}` — sets the key to the JSON payload in the request body.
pub async fn kv_set(
    Inject(supervisor): Inject<NodeSupervisor>,
    Inject(cluster_client): Inject<ClusterClient>,
    Inject(timeout): Inject<Duration>,
    Inject(client): Inject<reqwest::Client>,
    Path(key): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    body: Bytes,
) -> Response {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    match handle_set(
        &supervisor,
        &cluster_client,
        *timeout,
        &client,
        key,
        forwarded,
        path_and_query(&uri),
        body,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

/// `GET /kv/{key}` — performs a linearizable read of the key.
pub async fn kv_get(
    Inject(supervisor): Inject<NodeSupervisor>,
    Inject(cluster_client): Inject<ClusterClient>,
    Inject(timeout): Inject<Duration>,
    Inject(client): Inject<reqwest::Client>,
    Path(key): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    match handle_get(
        &supervisor,
        &cluster_client,
        *timeout,
        &client,
        key,
        forwarded,
        path_and_query(&uri),
    )
    .await
    {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

/// `DELETE /kv/{key}` — deletes the key; deleting an absent key is idempotent.
pub async fn kv_delete(
    Inject(supervisor): Inject<NodeSupervisor>,
    Inject(cluster_client): Inject<ClusterClient>,
    Inject(timeout): Inject<Duration>,
    Inject(client): Inject<reqwest::Client>,
    Path(key): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    match handle_delete(
        &supervisor,
        &cluster_client,
        *timeout,
        &client,
        key,
        forwarded,
        path_and_query(&uri),
    )
    .await
    {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}
