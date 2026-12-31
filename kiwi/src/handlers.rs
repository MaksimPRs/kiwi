use crate::error::Error;
use axum::Json;
use di_axum::Inject;
use rafty::node_state::{Node, NodeStateError};
use rafty::supervisor::NodeSupervisor;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::command::Command;
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};

/// Handles an inbound leader heartbeat through the supervisor.
///
/// The response carries this node's metadata read after the operation, so its term
/// reflects the term merged from the request.
pub async fn heartbeat(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<HeartbeatRequest>>,
) -> Result<Json<ClusterMessage<HeartbeatResponse>>, Error> {
    supervisor.process_heartbeat(request).await?;

    let node = supervisor.load();
    let (node_id, term) = match &*node {
        Node::Follower(state) => (state.node_id().clone(), state.term()),
        Node::Candidate(state) => (state.node_id().clone(), state.term()),
        Node::Leader(state) => (state.node_id().clone(), state.term()),
    };
    Ok(Json(ClusterMessage::new(node_id, term, HeartbeatResponse {})))
}

/// Handles an inbound vote request through the supervisor.
pub async fn vote(
    Inject(supervisor): Inject<NodeSupervisor>,
    Json(request): Json<ClusterMessage<VoteRequest>>,
) -> Result<Json<ClusterMessage<VoteResponse>>, Error> {
    Ok(Json(supervisor.process_vote(request).await?))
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
