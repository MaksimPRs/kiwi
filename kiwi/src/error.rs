//! Crate-level error returned by the HTTP layer.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use thiserror::Error;

/// A failure in the `kiwi` HTTP layer.
#[derive(Debug, Error)]
pub enum Error {
    /// The bootstrap configuration could not be read or parsed.
    #[error(transparent)]
    Config(#[from] rafty::config::ConfigError),
    /// The bootstrap configuration is invalid.
    #[error(transparent)]
    ConfigValidation(#[from] rafty::config::ConfigValidationError),
    /// A consensus state operation failed.
    #[error(transparent)]
    NodeState(#[from] rafty::node_state::NodeStateError),
    /// A supervised node operation failed.
    #[error(transparent)]
    Supervisor(#[from] rafty::supervisor::SupervisorError),
    /// A peer transport could not be created from the configuration.
    #[error(transparent)]
    Transport(#[from] rafty::remote_node::RemoteNodeError),
    /// An I/O operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The HTTP listener could not be bound.
    #[error("unable to bind HTTP listener [{address}]: {source}")]
    Bind {
        /// The address the listener was asked to bind.
        address: String,
        /// The underlying bind failure.
        #[source]
        source: std::io::Error,
    },
}

/// Convenience result alias for `kiwi` operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The JSON body returned by every error response.
#[derive(Debug, Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let body = ErrorBody {
            code: "InternalError",
            message: self.to_string(),
        };
        (StatusCode::INTERNAL_SERVER_ERROR, Json(body)).into_response()
    }
}
