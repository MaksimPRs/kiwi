//! Typed errors returned by `rafty`.
//!
//! Every fallible public operation returns the error type for its domain instead of
//! an opaque `anyhow::Error`. This lets callers match on the failure they care about
//! (for example, a stale heartbeat) while still getting a descriptive message for
//! logging. [`Error`] aggregates all domains for applications that prefer one error
//! type at their boundary.

use crate::cluster::{ClusterId, NodeAddress};
use crate::node_state::NodeId;
use std::path::PathBuf;
use thiserror::Error;

/// Convenience result alias for `rafty` operations.
///
/// The error defaults to [`Error`], but every specific error type can be supplied:
/// `Result<T, NodeStateError>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// `Box<dyn Error + Send + Sync>` used by pluggable ports to preserve their source.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Top-level error aggregating every error domain in the crate.
#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    ClusterId(#[from] ClusterIdError),
    #[error(transparent)]
    NodeAddress(#[from] NodeAddressError),
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Membership(#[from] MembershipError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Duration(#[from] DurationError),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    RemoteNode(#[from] RemoteNodeError),
    #[error(transparent)]
    ClusterClient(#[from] ClusterClientError),
    #[error(transparent)]
    NodeState(#[from] NodeStateError),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
}

/// An invalid [`ClusterId`].
#[derive(Debug, Error)]
pub enum ClusterIdError {
    #[error("cluster id must not be empty")]
    Empty,
}

/// An invalid [`NodeAddress`].
#[derive(Debug, Error)]
pub enum NodeAddressError {
    #[error("node address host must not be empty")]
    EmptyHostInput,
    #[error("invalid node address [{value}]: {source}")]
    Invalid {
        value: String,
        #[source]
        source: http::uri::InvalidUri,
    },
    #[error("invalid node address [{value}]: host must not be empty")]
    EmptyHost { value: String },
    #[error("invalid node address [{value}]: expected host:port")]
    MissingPort { value: String },
}

/// A malformed or inconsistent cluster configuration.
#[derive(Debug, Error)]
pub enum ConfigurationError {
    #[error("duplicate node id [{node_id}] in cluster configuration")]
    DuplicateNodeId { node_id: NodeId },
    #[error("member key [{key}] does not match member id [{member_id}]")]
    MemberIdMismatch { key: NodeId, member_id: NodeId },
    #[error("duplicate node address [{address}]")]
    DuplicateAddress { address: NodeAddress },
    #[error("configuration index overflow")]
    IndexOverflow,
    #[error("node [{node_id}] is already a member")]
    NodeAlreadyMember { node_id: NodeId },
    #[error("node [{node_id}] has a non-dialable address [{address}]")]
    NonDialableAddress {
        node_id: NodeId,
        address: NodeAddress,
    },
    #[error("address [{address}] is already used by another member")]
    AddressAlreadyUsed { address: NodeAddress },
    #[error("node [{node_id}] is not a member")]
    NotAMember { node_id: NodeId },
    #[error("node [{node_id}] is already a voter")]
    AlreadyVoter { node_id: NodeId },
    #[error("cannot remove the last voter [{node_id}]")]
    LastVoter { node_id: NodeId },
}

/// A failure reported by a [`crate::cluster::ConfigurationJournal`] implementation.
#[derive(Debug, Error)]
pub enum JournalError {
    #[error("configuration journal is poisoned")]
    Poisoned,
    #[error("configuration journal operation failed: {0}")]
    Operation(#[source] BoxError),
}

impl JournalError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<BoxError>) -> Self {
        Self::Operation(error.into())
    }
}

/// A failed membership snapshot or configuration-entry application.
#[derive(Debug, Error)]
pub enum MembershipError {
    #[error(
        "configuration belongs to cluster [{snapshot_cluster_id}], local cluster is [{local_cluster_id}]"
    )]
    ClusterMismatch {
        snapshot_cluster_id: ClusterId,
        local_cluster_id: ClusterId,
    },
    #[error("refusing stale configuration snapshot: index {snapshot_index} < {current_index}")]
    StaleSnapshot {
        snapshot_index: u64,
        current_index: u64,
    },
    #[error("configuration entry gap: got index {got}, expected {expected}")]
    EntryGap { got: u64, expected: u64 },
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Journal(#[from] JournalError),
}

/// An invalid duration string.
#[derive(Debug, Error)]
pub enum DurationError {
    #[error("duration must not be empty")]
    Empty,
    #[error("invalid duration [{value}]: expected a positive number")]
    NotAPositiveNumber { value: String },
    #[error("invalid duration [{value}]: unknown unit [{unit}]")]
    UnknownUnit { value: String, unit: String },
    #[error("invalid duration [{value}]: value is too large")]
    TooLarge { value: String },
    #[error("invalid duration [{value}]: expected a unit after [{number}]")]
    MissingUnit { value: String, number: u64 },
}

/// An invalid bootstrap configuration.
#[derive(Debug, Error)]
pub enum ConfigValidationError {
    #[error("current-node must not be empty")]
    EmptyNodeId,
    #[error("listen address [{address}] must include a non-zero port")]
    ListenNotDialable { address: NodeAddress },
    #[error("advertise address [{address}] must include a non-zero port")]
    AdvertiseNotDialable { address: NodeAddress },
    #[error("advertise address [{address}] is a wildcard; other nodes cannot dial it")]
    WildcardAdvertise { address: NodeAddress },
    #[error("at least one node must be configured")]
    NoNodes,
    #[error("node id must not be empty")]
    EmptyNodeKey,
    #[error("node [{node_id}] has a non-dialable address [{address}]")]
    NodeNotDialable {
        node_id: NodeId,
        address: NodeAddress,
    },
    #[error("duplicate node address [{address}]")]
    DuplicateNodeAddress { address: NodeAddress },
    #[error(
        "current node [{node_id}] is configured at [{configured}] but advertises [{advertised}]"
    )]
    AdvertiseMismatch {
        node_id: NodeId,
        configured: NodeAddress,
        advertised: NodeAddress,
    },
    #[error("bootstrap node [{node_id}] must be present in the nodes list")]
    BootstrapNodeMissing { node_id: NodeId },
    #[error("heartbeat-interval must be greater than zero")]
    ZeroHeartbeatInterval,
    #[error(
        "election-timeout [{election_timeout:?}] must be greater than heartbeat-interval [{heartbeat_interval:?}]"
    )]
    ElectionTimeoutTooShort {
        election_timeout: std::time::Duration,
        heartbeat_interval: std::time::Duration,
    },
    #[error("request-timeout must be greater than zero")]
    ZeroRequestTimeout,
}

/// A failure while loading or parsing a bootstrap configuration.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("unable to read configuration [{}]: {source}", .path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid configuration [{}]: {source}", .path.display())]
    Invalid {
        path: PathBuf,
        #[source]
        source: Box<ConfigError>,
    },
    #[error("invalid configuration YAML: {0}")]
    Yaml(#[source] serde_saphyr::Error),
    #[error(transparent)]
    Validation(#[from] ConfigValidationError),
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
}

/// A failure reported by a [`crate::log::CommandLog`] implementation.
#[derive(Debug, Error)]
pub enum LogError {
    #[error("command log operation failed: {0}")]
    Operation(#[source] BoxError),
}

impl LogError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<BoxError>) -> Self {
        Self::Operation(error.into())
    }
}

/// A failure reported by a [`crate::storage::Storage`] implementation.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage operation failed: {0}")]
    Operation(#[source] BoxError),
}

impl StorageError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<BoxError>) -> Self {
        Self::Operation(error.into())
    }
}

/// A failure reported while building a remote-node transport.
#[derive(Debug, Error)]
pub enum RemoteNodeError {
    #[error("unable to create remote node transport: {0}")]
    Create(#[source] BoxError),
}

impl RemoteNodeError {
    /// Wraps an implementation-specific error, preserving it as the source.
    pub fn new(error: impl Into<BoxError>) -> Self {
        Self::Create(error.into())
    }
}

/// A failure of a cluster RPC or membership operation.
#[derive(Debug, Error)]
pub enum ClusterClientError {
    #[error("leader with id [{leader_id}] not found")]
    LeaderNotFound { leader_id: NodeId },
    #[error("seed node [{seed}] is not known to this node")]
    SeedUnknown { seed: NodeId },
    #[error("join request to [{seed}] timed out")]
    JoinTimedOut { seed: NodeId },
    #[error("another configuration change is already in progress")]
    ConfigurationChangeInProgress,
    #[error("cannot change the configuration of a cluster without voters")]
    NoVotersForConfigurationChange,
    #[error("cluster has no voters; the node has not joined yet")]
    NoVoters,
    #[error("remote call failed: {0}")]
    RemoteCallFailed(#[from] tokio::time::error::Elapsed),
    #[error("quorum has not been achieved for request: {request}")]
    QuorumNotReached { request: String },
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error(transparent)]
    Membership(#[from] MembershipError),
}

/// A failure in a node state operation.
#[derive(Debug, Error)]
pub enum NodeStateError {
    #[error("node [{candidate_id}] not found")]
    UnknownCandidate { candidate_id: NodeId },
    #[error("node's heartbeat term [{local_term}] is greater than request's [{request_term}]")]
    HeartbeatTermTooLow { local_term: u64, request_term: u64 },
    #[error("leader's id [{sender}] from request does not match local [{leader_id}]")]
    HeartbeatLeaderMismatch { leader_id: NodeId, sender: NodeId },
    #[error("leader's id is unknown for the term [{term}]")]
    HeartbeatLeaderUnknown { term: u64 },
    #[error("the leader is already a voter")]
    LeaderAlreadyVoter,
    #[error("node [{node_id}] is not a learner")]
    NotALearner { node_id: NodeId },
    #[error("the leader must step down before removing itself")]
    LeaderCannotRemoveItself,
    #[error("heartbeat request timed out")]
    HeartbeatTimedOut(#[source] tokio::time::error::Elapsed),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Cluster(#[from] ClusterClientError),
}

/// A failure in a supervised state transition or inbound RPC.
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("request's heartbeat term {request_term} is lower than node's term {local_term}")]
    StaleHeartbeat { request_term: u64, local_term: u64 },
    #[error(transparent)]
    Node(#[from] NodeStateError),
}
