//! Default HTTP/JSON peer transport.
//!
//! This module owns the wire contract and the concrete client side of it. The
//! consensus rules stay in `rafty`: every endpoint only maps a JSON request onto an
//! existing owner operation, and every client trait returns a typed
//! [`RemoteNodeError`] when no trustworthy response was received.
//!
//! The HTTP exchange is performed by `reqwest`. The DI container builds the node's
//! single `reqwest::Client` with proxies and redirects disabled, and every transport
//! shares that client; this module never builds a client of its own.

use async_trait::async_trait;
use rafty::cluster::{ClusterMember, NodeAddress};
use rafty::remote_node::{
    CandidateClient, FollowerClient, JoinClient, LeaderClient, RemoteNode, RemoteNodeError, RemoteNodeFactory,
};
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::membership::{ConfigurationAck, ConfigurationBroadcast, JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use reqwest::Client;
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;

/// Canonical peer endpoints. Every request and response body is JSON.
pub mod paths {
    pub const VOTE: &str = "/raft/vote";
    pub const HEARTBEAT: &str = "/raft/heartbeat";
    pub const APPEND_ENTRIES: &str = "/raft/append-entries";
    pub const LOG: &str = "/raft/log";
    pub const JOIN: &str = "/raft/join";
    pub const CONFIGURATION: &str = "/raft/configuration";
}

/// Performs one JSON HTTP exchange and returns the raw status and body.
///
/// This is the shared wire implementation for the peer RPC client and for the
/// client-API follower forwarding path. It does not inspect the status code:
/// callers decide whether a non-2xx response is an RPC failure (peer calls) or a
/// response to relay verbatim (client forwarding). `headers` are additional
/// request headers; callers are responsible for using static, valid values. The
/// timeout covers the complete request and response body.
pub(crate) async fn request_json(
    client: &Client,
    address: &NodeAddress,
    timeout: Duration,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
) -> Result<(u16, Vec<u8>), RemoteNodeError> {
    let method = reqwest::Method::from_bytes(method.as_bytes()).map_err(RemoteNodeError::invalid_request)?;
    let mut request = client
        .request(method, format!("http://{address}{path}"))
        .timeout(timeout)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .body(body.unwrap_or_default().to_vec());
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.map_err(request_error)?;
    let status = response.status().as_u16();
    let body = response.bytes().await.map_err(request_error)?;
    Ok((status, body.to_vec()))
}

fn request_error(error: reqwest::Error) -> RemoteNodeError {
    if error.is_timeout() {
        RemoteNodeError::timeout()
    } else if error.is_connect() {
        RemoteNodeError::unreachable(error)
    } else {
        RemoteNodeError::transport(error)
    }
}

/// A peer transport that speaks the JSON contract over HTTP.
///
/// The same value implements every role-specific client trait; a [`RemoteNode`]
/// built from it therefore serves vote, heartbeat, append, catch-up, configuration,
/// and join calls. Snapshot transfer is part of the [`paths::LOG`] response.
#[derive(Clone, Debug)]
pub struct HttpTransport {
    client: Client,
    address: NodeAddress,
    timeout: Duration,
}

impl HttpTransport {
    /// Builds a transport that dials `address` through the node's shared client.
    pub fn new(client: Client, address: NodeAddress, timeout: Duration) -> Self {
        Self {
            client,
            address,
            timeout,
        }
    }

    /// The advertised address this transport dials.
    pub fn address(&self) -> &NodeAddress {
        &self.address
    }

    /// Builds a [`RemoteNode`] whose role clients all use this transport.
    pub fn remote_node(self: &Arc<Self>) -> RemoteNode {
        let candidate: Arc<dyn CandidateClient> = self.clone();
        let follower: Arc<dyn FollowerClient> = self.clone();
        let leader: Arc<dyn LeaderClient> = self.clone();
        let join: Arc<dyn JoinClient> = self.clone();
        RemoteNode::with_join(candidate, follower, leader, join)
    }

    async fn post<Req, Resp>(&self, path: &str, request: &Req) -> Result<ClusterMessage<Resp>, RemoteNodeError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = serde_json::to_vec(request).map_err(RemoteNodeError::invalid_request)?;
        let (status, body) = request_json(
            &self.client,
            &self.address,
            self.timeout,
            "POST",
            path,
            Some(&body),
            &[],
        )
        .await?;

        if !(200..=299).contains(&status) {
            return Err(RemoteNodeError::http_status(
                status,
                String::from_utf8_lossy(&body).into_owned(),
            ));
        }
        serde_json::from_slice(&body).map_err(RemoteNodeError::invalid_response)
    }
}

#[async_trait]
impl CandidateClient for HttpTransport {
    async fn ask_for_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        self.post(paths::VOTE, request).await
    }
}

#[async_trait]
impl FollowerClient for HttpTransport {
    async fn request_log(
        &self,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        self.post(paths::LOG, &request).await
    }
}

#[async_trait]
impl LeaderClient for HttpTransport {
    async fn append_entries(
        &self,
        request: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        self.post(paths::APPEND_ENTRIES, request).await
    }

    async fn heartbeat(
        &self,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        self.post(paths::HEARTBEAT, request).await
    }

    async fn install_configuration(
        &self,
        request: &ClusterMessage<&ConfigurationBroadcast>,
    ) -> Result<ClusterMessage<ConfigurationAck>, RemoteNodeError> {
        self.post(paths::CONFIGURATION, request).await
    }
}

#[async_trait]
impl JoinClient for HttpTransport {
    async fn join(
        &self,
        request: &ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, RemoteNodeError> {
        self.post(paths::JOIN, request).await
    }
}

/// Builds HTTP transports for members configured at startup or added at runtime.
#[derive(Clone, Debug)]
pub struct HttpRemoteNodeFactory {
    client: Client,
    timeout: Duration,
}

impl HttpRemoteNodeFactory {
    /// Builds a factory whose transports share `client` and use `timeout` per request.
    pub fn new(client: Client, timeout: Duration) -> Self {
        Self { client, timeout }
    }
}

impl RemoteNodeFactory for HttpRemoteNodeFactory {
    fn create(&self, member: &ClusterMember) -> Result<RemoteNode, RemoteNodeError> {
        let transport = Arc::new(HttpTransport::new(
            self.client.clone(),
            member.address.clone(),
            self.timeout,
        ));
        Ok(transport.remote_node())
    }
}
