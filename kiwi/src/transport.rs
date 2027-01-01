//! Default HTTP/JSON peer transport.
//!
//! This module owns the wire contract and the concrete client side of it. The
//! consensus rules stay in `rafty`: every endpoint only maps a JSON request onto an
//! existing owner operation, and every client trait returns a typed
//! [`RemoteNodeError`] when no trustworthy response was received.
//!
//! The client is a small HTTP/1.1 implementation over the runtime's TCP sockets so
//! the workspace does not need to pull in a separate HTTP client stack. Requests
//! use `Connection: close`; responses may carry `Content-Length`, chunked
//! encoding, or be delimited by the connection close.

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
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Canonical peer endpoints. Every request and response body is JSON.
pub mod paths {
    pub const VOTE: &str = "/raft/vote";
    pub const HEARTBEAT: &str = "/raft/heartbeat";
    pub const APPEND_ENTRIES: &str = "/raft/append-entries";
    pub const LOG: &str = "/raft/log";
    pub const JOIN: &str = "/raft/join";
    pub const CONFIGURATION: &str = "/raft/configuration";
}

fn invalid_body(message: impl Into<String>) -> RemoteNodeError {
    RemoteNodeError::invalid_response(io::Error::new(io::ErrorKind::InvalidData, message.into()))
}

/// Performs one JSON HTTP exchange and returns the raw status and body.
///
/// This is the shared wire implementation for the peer RPC client and for the
/// client-API follower forwarding path. It does not inspect the status code:
/// callers decide whether a non-2xx response is an RPC failure (peer calls) or a
/// response to relay verbatim (client forwarding). `headers` are additional
/// request headers; callers are responsible for using static, valid values.
// FIXME use reqwest instead of low-level code
pub(crate) async fn request_json(
    address: &NodeAddress,
    timeout: Duration,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
) -> Result<(u16, Vec<u8>), RemoteNodeError> {
    let body = body.unwrap_or(&[]);
    let mut message = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len(),
    )
    .into_bytes();
    for (name, value) in headers {
        message.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }
    message.extend_from_slice(b"\r\n");
    message.extend_from_slice(body);

    let deadline = tokio::time::Instant::now() + timeout;
    let mut stream = match tokio::time::timeout_at(deadline, TcpStream::connect((address.host(), address.port()))).await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => return Err(RemoteNodeError::unreachable(error)),
        Err(_) => return Err(RemoteNodeError::timeout()),
    };

    let exchange = async {
        stream
            .write_all(&message)
            .await
            .map_err(RemoteNodeError::transport)?;
        stream.flush().await.map_err(RemoteNodeError::transport)?;
        read_response(&mut stream).await
    };
    match tokio::time::timeout_at(deadline, exchange).await {
        Ok(result) => result,
        Err(_) => Err(RemoteNodeError::timeout()),
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn read_more(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> Result<usize, RemoteNodeError> {
    let mut chunk = [0u8; 4096];
    match stream.read(&mut chunk).await {
        Ok(0) => Ok(0),
        Ok(read) => {
            buffer.extend_from_slice(&chunk[..read]);
            Ok(read)
        }
        Err(error) => Err(RemoteNodeError::transport(error)),
    }
}

async fn read_response(stream: &mut TcpStream) -> Result<(u16, Vec<u8>), RemoteNodeError> {
    let mut received = Vec::new();
    let header_end = loop {
        if let Some(position) = find_subsequence(&received, b"\r\n\r\n") {
            break position;
        }
        if read_more(stream, &mut received).await? == 0 {
            return Err(invalid_body("connection closed before the response headers"));
        }
    };

    let head = std::str::from_utf8(&received[..header_end])
        .map_err(|error| invalid_body(format!("response headers are not UTF-8: {error}")))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| invalid_body("missing status line"))?;
    let mut status_parts = status_line.split_whitespace();
    let _version = status_parts.next();
    let status = status_parts
        .next()
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or_else(|| invalid_body(format!("invalid status line [{status_line}]")))?;

    let mut content_length = None;
    let mut chunked = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|error| invalid_body(format!("invalid content-length [{value}]: {error}")))?,
            );
        }
        if name.eq_ignore_ascii_case("transfer-encoding") && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
    }

    let mut body = received[header_end + 4..].to_vec();
    if chunked {
        let mut decoded = Vec::new();
        loop {
            let line_end = loop {
                if let Some(position) = find_subsequence(&body, b"\r\n") {
                    break position;
                }
                if read_more(stream, &mut body).await? == 0 {
                    return Err(invalid_body("chunked response ended before a chunk size"));
                }
            };
            let size_line = std::str::from_utf8(&body[..line_end])
                .map_err(|error| invalid_body(format!("chunk size is not UTF-8: {error}")))?;
            let size_text = size_line.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size_text, 16)
                .map_err(|error| invalid_body(format!("invalid chunk size [{size_text}]: {error}")))?;
            body.drain(..line_end + 2);
            if size == 0 {
                // Trailer section, terminated by the first empty line.
                loop {
                    if body.starts_with(b"\r\n") || find_subsequence(&body, b"\r\n\r\n").is_some() || body.is_empty() {
                        break;
                    }
                    if read_more(stream, &mut body).await? == 0 {
                        break;
                    }
                }
                break;
            }
            while body.len() < size + 2 {
                if read_more(stream, &mut body).await? == 0 {
                    return Err(invalid_body("chunked response ended before its data"));
                }
            }
            decoded.extend_from_slice(&body[..size]);
            body.drain(..size + 2);
        }
        return Ok((status, decoded));
    }

    if let Some(length) = content_length {
        while body.len() < length {
            if read_more(stream, &mut body).await? == 0 {
                return Err(invalid_body("response ended before content-length bytes"));
            }
        }
        body.truncate(length);
    } else {
        while read_more(stream, &mut body).await? != 0 {}
    }
    Ok((status, body))
}

/// A peer transport that speaks the JSON contract over HTTP.
///
/// The same value implements every role-specific client trait; a [`RemoteNode`]
/// built from it therefore serves vote, heartbeat, append, catch-up, configuration,
/// and join calls. Snapshot transfer is part of the [`paths::LOG`] response.
#[derive(Clone, Debug)]
pub struct HttpTransport {
    address: NodeAddress,
    timeout: Duration,
}

impl HttpTransport {
    /// Builds a transport that dials `address` with a per-request timeout.
    pub fn new(address: NodeAddress, timeout: Duration) -> Self {
        Self { address, timeout }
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
        let (status, body) = request_json(&self.address, self.timeout, "POST", path, Some(&body), &[]).await?;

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
    timeout: Duration,
}

impl HttpRemoteNodeFactory {
    /// Builds a factory whose transports use `timeout` for each request.
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl RemoteNodeFactory for HttpRemoteNodeFactory {
    fn create(&self, member: &ClusterMember) -> Result<RemoteNode, RemoteNodeError> {
        let transport = Arc::new(HttpTransport::new(member.address.clone(), self.timeout));
        Ok(transport.remote_node())
    }
}
