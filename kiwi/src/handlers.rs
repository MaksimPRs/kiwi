use crate::error::Error;
use axum::Json;
use di_axum::Inject;
use rafty::node_state::{Node, NodeId, NodeStateError};
use rafty::supervisor::{NodeSupervisor, SupervisorError};
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::Term;
use rafty::transport::model::command::Command;
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};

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
    Json(node.apply_configuration(&request).await)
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
