//! Client-facing JSON contract for the key-value API.
//!
//! The same routes are served by the API router and by the peer router, so a
//! follower can forward a client request to the leader's advertised address.
//! Routing and handlers live in `handlers`; this module owns the wire types,
//! validation, and HTTP error mapping.
//!
//! # Routes
//!
//! - `PUT /kv/{key}` sets `key` to the payload in the request body.
//! - `GET /kv/{key}` performs a linearizable read of `key`.
//! - `DELETE /kv/{key}` deletes `key`; deleting an absent key is idempotent.
//!
//! `key` is one percent-decoded URL path segment. It must not be empty.
//!
//! # Payload encoding
//!
//! A value is a tagged JSON object with exactly a `type` and a `value` field:
//!
//! ```json
//! {"type": "integer", "value": 42}
//! {"type": "float", "value": 1.5}
//! {"type": "string", "value": "hello"}
//! {"type": "datetime", "value": "2026-12-31T15:00:00Z"}
//! ```
//!
//! `datetime` uses RFC 3339. The `object` type is reserved by the library and
//! is rejected here, as is any unknown type or extra field. Invalid input is
//! rejected before a command is sent to the leader or appended to the log.
//!
//! # Responses
//!
//! `PUT` and `GET` return `{"key": "...", "value": <payload>}`. `DELETE`
//! returns `{"key": "...", "deleted": true}`. A missing key is an explicit
//! `404` with code `KeyNotFound`, not a successful `null` value.
//!
//! Timestamps are not part of the client contract. The leader assigns
//! `Utc::now()` to a `Set` or `Delete` when it constructs the replicated
//! command; clients cannot supply one, and the timestamp is neither stored in
//! the materialized value nor returned by `GET`.
//!
//! # Errors
//!
//! Every error response has the JSON body
//! `{"code": "<stable code>", "message": "<human message>", "retryable": <bool>}`.
//! Invalid input is `400`, a missing key is `404`, a leader that cannot confirm
//! leadership is normally `503`, a timed-out quorum is `504`, and an apply or
//! storage failure is `500`.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use rafty::node_state::{NodeId, NodeStateError};
use rafty::remote_node::{ClusterClientError, RemoteCallError, RemoteNodeError};
use rafty::transport::model::command::{Command, Payload};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;

/// The wire representation of a stored KV value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum PayloadJson {
    /// A signed 64-bit integer.
    Integer { value: i64 },
    /// A finite 64-bit floating-point number.
    Float { value: f64 },
    /// A UTF-8 string.
    String { value: String },
    /// An RFC 3339 timestamp.
    #[serde(rename = "datetime")]
    DateTime { value: DateTime<Utc> },
}

impl PayloadJson {
    /// Converts this wire value into a replicated `Payload`.
    ///
    /// The wire contract has no `Object` variant, so this conversion cannot
    /// produce the reserved WIP payload.
    pub fn into_payload(self) -> Payload {
        match self {
            Self::Integer { value } => Payload::Integer(value),
            Self::Float { value } => Payload::Float(value),
            Self::String { value } => Payload::String(Arc::from(value)),
            Self::DateTime { value } => Payload::DateTime(value),
        }
    }

    /// Converts a stored `Payload` into its wire representation.
    ///
    /// A value that the public contract cannot represent (reserved `Object` or
    /// a non-finite float) is an internal storage failure rather than a client
    /// error.
    pub fn from_payload(payload: Payload) -> Result<Self, KvError> {
        match payload {
            Payload::Integer(value) => Ok(Self::Integer { value }),
            Payload::Float(value) => {
                if value.is_finite() {
                    Ok(Self::Float { value })
                } else {
                    Err(KvError::StorageFailed(format!(
                        "stored float [{value}] cannot be encoded as JSON"
                    )))
                }
            }
            Payload::String(value) => Ok(Self::String {
                value: value.as_ref().to_owned(),
            }),
            Payload::DateTime(value) => Ok(Self::DateTime { value }),
            Payload::Object => Err(KvError::StorageFailed(
                "stored payload uses the unsupported Object variant".to_owned(),
            )),
        }
    }
}

/// Response body for a successful `PUT` or `GET`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValueResponse {
    pub key: String,
    pub value: PayloadJson,
}

/// Response body for a successful `DELETE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteResponse {
    pub key: String,
    pub deleted: bool,
}

/// Parses and validates a `PUT` request body.
///
/// Malformed JSON, unknown payload types (including the reserved `object`
/// type), and extra fields are all rejected here, before any command can reach
/// the leader or the log.
pub fn parse_payload(body: &[u8]) -> Result<PayloadJson, KvError> {
    let payload: PayloadJson =
        serde_json::from_slice(body).map_err(|error| KvError::InvalidPayload(error.to_string()))?;
    if let PayloadJson::Float { value } = &payload
        && !value.is_finite()
    {
        return Err(KvError::InvalidPayload("float payloads must be finite".to_owned()));
    }
    Ok(payload)
}

/// Validates a decoded URL key.
pub fn validate_key(key: &str) -> Result<(), KvError> {
    if key.is_empty() {
        return Err(KvError::InvalidKey("key must not be empty".to_owned()));
    }
    Ok(())
}

/// Rejects commands and payload variants the public KV contract does not expose.
///
/// The handlers only ever construct `Set` and `Delete`, and the wire parser
/// cannot produce `Payload::Object`. This guard is the final pre-append check:
/// it also makes `Get`, reserved `Update`, and internal `Noop` unrepresentable
/// as client writes.
pub fn validate_write_command(command: &Command) -> Result<(), KvError> {
    match command {
        Command::Set(_, Payload::Object, _) => Err(KvError::InvalidPayload(
            "the reserved object payload is not supported".to_owned(),
        )),
        Command::Set(_, Payload::Float(value), _) if !value.is_finite() => {
            Err(KvError::InvalidPayload("float payloads must be finite".to_owned()))
        }
        Command::Set(..) | Command::Delete(..) => Ok(()),
        Command::Get(_) => Err(KvError::UnsupportedCommand("Get is not a client write".to_owned())),
        Command::Update(..) => Err(KvError::UnsupportedCommand(
            "Update is reserved and unsupported".to_owned(),
        )),
        Command::Noop => Err(KvError::UnsupportedCommand(
            "Noop is an internal election command".to_owned(),
        )),
    }
}

/// A client-facing KV failure with a stable HTTP status and error code.
#[derive(Debug, Error)]
pub enum KvError {
    /// This node does not know a leader and cannot route the request.
    #[error("no leader is known; retry the request")]
    NoLeader,
    /// This node is not the leader and did not forward the request.
    #[error("node [{node_id}] is not the leader")]
    NotLeader { node_id: NodeId },
    /// The leader's term changed while the operation was in flight.
    #[error("leadership changed while the request was in flight; retry the request")]
    LeadershipChanged,
    /// The leader has not committed an entry from its own term yet.
    #[error("the leader has not committed an entry for its term yet; retry the request")]
    ReadNotReady,
    /// No quorum of voters confirmed or committed the operation.
    #[error("the leader could not confirm a quorum: {0}")]
    QuorumUnavailable(String),
    /// The operation exceeded the request timeout.
    #[error("the request timed out; retry the request")]
    Timeout,
    /// A follower could not forward the request to the leader.
    #[error("unable to reach leader [{leader_id}]: {message}")]
    LeaderUnavailable { leader_id: NodeId, message: String },
    /// The URL key is invalid.
    #[error("invalid key: {0}")]
    InvalidKey(String),
    /// The request body is not a supported payload.
    #[error("invalid payload: {0}")]
    InvalidPayload(String),
    /// The key is absent at the established read point.
    #[error("key [{key}] is not present")]
    KeyNotFound { key: String },
    /// The command is not exposed as a client operation.
    #[error("unsupported command: {0}")]
    UnsupportedCommand(String),
    /// Applying a committed command failed.
    #[error("failed to apply committed state: {0}")]
    ApplyFailed(String),
    /// Reading committed state or encoding a stored value failed.
    #[error("failed to read committed state: {0}")]
    StorageFailed(String),
    /// A log or other consensus operation failed.
    #[error("consensus operation failed: {0}")]
    ConsensusFailed(String),
    /// An unexpected internal failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl KvError {
    fn status(&self) -> StatusCode {
        match self {
            Self::NoLeader
            | Self::NotLeader { .. }
            | Self::LeadershipChanged
            | Self::ReadNotReady
            | Self::QuorumUnavailable(_)
            | Self::LeaderUnavailable { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::Timeout => StatusCode::GATEWAY_TIMEOUT,
            Self::InvalidKey(_) | Self::InvalidPayload(_) | Self::UnsupportedCommand(_) => StatusCode::BAD_REQUEST,
            Self::KeyNotFound { .. } => StatusCode::NOT_FOUND,
            Self::ApplyFailed(_) | Self::StorageFailed(_) | Self::ConsensusFailed(_) | Self::Internal(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }
    }

    /// The stable machine-readable error code returned in the JSON body.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NoLeader => "NoLeader",
            Self::NotLeader { .. } => "NotLeader",
            Self::LeadershipChanged => "LeadershipChanged",
            Self::ReadNotReady => "ReadNotReady",
            Self::QuorumUnavailable(_) => "QuorumUnavailable",
            Self::Timeout => "Timeout",
            Self::LeaderUnavailable { .. } => "LeaderUnavailable",
            Self::InvalidKey(_) => "InvalidKey",
            Self::InvalidPayload(_) => "InvalidPayload",
            Self::KeyNotFound { .. } => "KeyNotFound",
            Self::UnsupportedCommand(_) => "UnsupportedCommand",
            Self::ApplyFailed(_) => "ApplyFailed",
            Self::StorageFailed(_) => "StorageFailed",
            Self::ConsensusFailed(_) => "ConsensusFailed",
            Self::Internal(_) => "InternalError",
        }
    }

    /// Whether retrying the same request can reasonably succeed later.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::NoLeader
                | Self::NotLeader { .. }
                | Self::LeadershipChanged
                | Self::ReadNotReady
                | Self::QuorumUnavailable(_)
                | Self::Timeout
                | Self::LeaderUnavailable { .. }
        )
    }
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
    retryable: bool,
}

impl IntoResponse for KvError {
    fn into_response(self) -> Response {
        let status = self.status();
        let body = ErrorBody {
            code: self.code(),
            message: self.to_string(),
            retryable: self.retryable(),
        };
        (status, Json(body)).into_response()
    }
}

impl From<NodeStateError> for KvError {
    fn from(error: NodeStateError) -> Self {
        let message = error.to_string();
        match error {
            NodeStateError::NotLeader { node_id } => Self::NotLeader { node_id },
            NodeStateError::TermChanged { .. } => Self::LeadershipChanged,
            NodeStateError::ReadIndexNotReady { .. } => Self::ReadNotReady,
            NodeStateError::UnsupportedCommand { .. } => Self::UnsupportedCommand(message),
            NodeStateError::HeartbeatTimedOut(_) => Self::Timeout,
            NodeStateError::Cluster(error) => Self::from_cluster(error),
            NodeStateError::Storage(_) => Self::ApplyFailed(message),
            NodeStateError::Log(_) | NodeStateError::MissingLogEntry { .. } => Self::ConsensusFailed(message),
            _ => Self::Internal(message),
        }
    }
}

impl KvError {
    fn from_cluster(error: ClusterClientError) -> Self {
        let message = error.to_string();
        match error {
            ClusterClientError::LeaderNotFound { .. } => Self::NoLeader,
            ClusterClientError::RemoteCallFailed(RemoteCallError::Timeout(_)) => Self::Timeout,
            ClusterClientError::RemoteCallFailed(RemoteCallError::Transport(RemoteNodeError::Timeout)) => Self::Timeout,
            ClusterClientError::RemoteCallFailed(_)
            | ClusterClientError::QuorumNotReached { .. }
            | ClusterClientError::NoVoters => Self::QuorumUnavailable(message),
            _ => Self::ConsensusFailed(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rafty::transport::model::Key;

    #[test]
    fn payload_round_trips_every_supported_variant() {
        let values = [
            PayloadJson::Integer { value: -7 },
            PayloadJson::Float { value: 1.5 },
            PayloadJson::String {
                value: "hello".to_owned(),
            },
            PayloadJson::DateTime {
                value: "2026-12-31T15:00:00Z".parse().expect("valid timestamp"),
            },
        ];
        for value in values {
            let payload = value.clone().into_payload();
            assert_eq!(
                PayloadJson::from_payload(payload).expect("the payload is representable"),
                value
            );
        }
    }

    #[test]
    fn payload_parser_rejects_object_and_unknown_input_before_append() {
        for body in [
            br#"{"type":"object"}"#.as_slice(),
            br#"{"type":"string","value":"x","extra":1}"#.as_slice(),
            br#"{"type":"integer","value":"not-an-integer"}"#.as_slice(),
            br#"{"type":"float","value":1e400}"#.as_slice(),
            br#"{"value":"missing type"}"#.as_slice(),
            b"{".as_slice(),
        ] {
            let error = parse_payload(body).expect_err("invalid input must be rejected");
            assert!(matches!(error, KvError::InvalidPayload(_)), "got {error:?}");
            assert_eq!(error.status(), StatusCode::BAD_REQUEST);
            assert_eq!(error.code(), "InvalidPayload");
            assert!(!error.retryable());
        }
    }

    #[test]
    fn write_command_validation_rejects_unexposed_commands_and_object_payloads() {
        let timestamp = Utc::now();
        let rejected = [
            Command::Set(Key::new("k"), Payload::Object, timestamp),
            Command::Set(Key::new("k"), Payload::Float(f64::INFINITY), timestamp),
            Command::Get(Key::new("k")),
            Command::Update(Key::new("k"), timestamp),
            Command::Noop,
        ];
        for command in rejected {
            let error = validate_write_command(&command).expect_err("command must be rejected");
            assert_eq!(error.status(), StatusCode::BAD_REQUEST, "got {error:?}");
        }
        validate_write_command(&Command::Set(Key::new("k"), Payload::Integer(1), timestamp))
            .expect("Set is a client write");
        validate_write_command(&Command::Delete(Key::new("k"), timestamp)).expect("Delete is a client write");
    }

    #[test]
    fn consensus_and_storage_failures_map_to_clear_http_errors() {
        let cases = [
            (
                KvError::from(NodeStateError::NotLeader {
                    node_id: NodeId::new("node1"),
                }),
                StatusCode::SERVICE_UNAVAILABLE,
                "NotLeader",
                true,
            ),
            (
                KvError::from(NodeStateError::ReadIndexNotReady {
                    term: rafty::transport::model::Term::new(3),
                    commit_index: rafty::transport::model::LogIndex::default(),
                }),
                StatusCode::SERVICE_UNAVAILABLE,
                "ReadNotReady",
                true,
            ),
            (
                KvError::from(NodeStateError::TermChanged {
                    expected: rafty::transport::model::Term::new(3),
                    current: rafty::transport::model::Term::new(4),
                }),
                StatusCode::SERVICE_UNAVAILABLE,
                "LeadershipChanged",
                true,
            ),
            (
                KvError::from(NodeStateError::Cluster(ClusterClientError::RemoteCallFailed(
                    RemoteCallError::Transport(RemoteNodeError::Timeout),
                ))),
                StatusCode::GATEWAY_TIMEOUT,
                "Timeout",
                true,
            ),
            (
                KvError::from(NodeStateError::Cluster(ClusterClientError::QuorumNotReached {
                    request: "append".to_owned(),
                })),
                StatusCode::SERVICE_UNAVAILABLE,
                "QuorumUnavailable",
                true,
            ),
            (
                KvError::from(NodeStateError::Storage(rafty::storage::StorageError::new(
                    "injected failure",
                ))),
                StatusCode::INTERNAL_SERVER_ERROR,
                "ApplyFailed",
                false,
            ),
            (
                KvError::from(NodeStateError::MissingLogEntry {
                    index: rafty::transport::model::LogIndex::new(9),
                }),
                StatusCode::INTERNAL_SERVER_ERROR,
                "ConsensusFailed",
                false,
            ),
        ];
        for (error, status, code, retryable) in cases {
            assert_eq!(error.status(), status, "unexpected status for {error:?}");
            assert_eq!(error.code(), code, "unexpected code for {error:?}");
            assert_eq!(error.retryable(), retryable, "unexpected retryable for {error:?}");
        }
    }
}
