//! HTTP-facing layer of the node: routing, dependency-injection wiring and handlers.
//!
//! The library exposes [`build_provider`] / [`build_router`] separately from the binary so
//! that tests can construct the exact same application without binding a socket.

pub mod di_container;
pub mod error;
pub mod handlers;
pub mod node;

use axum::Router;
use axum::routing::{get, post};
use di::ServiceProvider;
use di_axum::prelude::RouterExt;
use di_container::build_provider;

/// Builds the router for an already configured node.
pub fn build_router(provider: ServiceProvider) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/follower/heartbeat", post(handlers::heartbeat))
        .route("/follower/command", post(handlers::command))
        .route("/follower/vote", post(handlers::vote))
        // .route("/cluster/command", post(cluster_command))
        .with_provider(provider)
}

/// Builds a complete application for a node with the given id.
pub fn build_app(node_id: &str) -> Router {
    build_router(build_provider(node_id))
}

async fn health() -> &'static str {
    "ok"
}
