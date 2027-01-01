//! The reference KV node: HTTP-facing layer, node composition, and handlers.
//!
//! The library exposes [`build_provider`] / [`build_router`] / [`build_peer_router`]
//! separately from the binary so that tests can construct the exact same applications
//! without binding a socket.

pub mod di_container;
pub mod error;
pub mod handlers;
pub mod kv;
pub mod node;
pub mod transport;

use axum::Router;
use axum::routing::{get, post};
use di::ServiceProvider;
use di_axum::prelude::RouterExt;
use di_container::build_provider;

fn peer_routes() -> Router {
    Router::new()
        .route(transport::paths::VOTE, post(handlers::vote))
        .route(transport::paths::HEARTBEAT, post(handlers::peer_heartbeat))
        .route(transport::paths::APPEND_ENTRIES, post(handlers::append_entries))
        .route(transport::paths::LOG, post(handlers::log_request))
        .route(transport::paths::JOIN, post(handlers::join))
        .route(transport::paths::CONFIGURATION, post(handlers::configuration))
}

fn kv_routes() -> Router {
    Router::new().route(
        "/kv/{key}",
        get(handlers::kv_get)
            .put(handlers::kv_set)
            .delete(handlers::kv_delete),
    )
}

/// Builds the router for an already configured node.
pub fn build_router(provider: ServiceProvider) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/follower/heartbeat", post(handlers::heartbeat))
        .route("/follower/command", post(handlers::command))
        .route("/follower/vote", post(handlers::vote))
        // .route("/cluster/command", post(cluster_command))
        .merge(peer_routes())
        .merge(kv_routes())
        .with_provider(provider)
}

/// Builds the router served on the peer listener.
///
/// The peer contract is also merged into [`build_router`] so in-process tests can
/// exercise the exact same handlers without binding a second socket.
pub fn build_peer_router(provider: ServiceProvider) -> Router {
    Router::new()
        .route("/health", get(health))
        .merge(peer_routes())
        // A follower forwards client KV requests to the leader's advertised
        // peer address, so the peer listener must serve the same contract.
        .merge(kv_routes())
        .with_provider(provider)
}

/// Builds a complete application for a node with the given id.
pub fn build_app(node_id: &str) -> Router {
    build_router(build_provider(node_id))
}

async fn health() -> &'static str {
    "ok"
}
