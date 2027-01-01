//! Crate-level error aggregation.
//!
//! Domain errors live in the module that owns the failed abstraction:
//! [`crate::cluster`], [`crate::config`], [`crate::log`], [`crate::storage`],
//! [`crate::remote_node`], [`crate::node_state`], and [`crate::supervisor`].
//! This module only gathers them into one [`Error`] for applications that prefer a
//! single error type at their boundary.

use crate::cluster::{ClusterIdError, ConfigurationError, JournalError, MembershipError, NodeAddressError};
use crate::config::{ConfigError, DurationError};
use crate::log::LogError;
use crate::node_state::NodeStateError;
use crate::remote_node::{ClusterClientError, RemoteCallError, RemoteNodeError};
use crate::storage::StorageError;
use crate::supervisor::SupervisorError;
use thiserror::Error;

/// Convenience result alias for `rafty` operations.
///
/// The error defaults to [`Error`], but every specific error type can be supplied:
/// `Result<T, NodeStateError>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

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
    RemoteCall(#[from] RemoteCallError),
    #[error(transparent)]
    NodeState(#[from] NodeStateError),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
}
