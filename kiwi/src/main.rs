//! Node executable.
//!
//! The HTTP layer lives in the library so that tests can build the same router without
//! binding a socket. `clap` parses the flags and their `RAFTY_*` environment fallbacks;
//! the YAML file supplies the cluster topology. Precedence is CLI > environment >
//! YAML > defaults.
//!
//! The DI container builds and retains every shared service, including the default
//! HTTP/JSON peer transport. The binary resolves the services the lifecycle needs and
//! passes them explicitly; it owns both the client API and peer listeners, and the
//! graceful shutdown that stops every background job.

use clap::Parser;
use dashmap::DashMap;
use kiwi::di_container::build_provider_for;
use kiwi::node::RunningNode;
use kiwi::{build_peer_router, build_router};
use rafty::cluster::{ClusterId, NodeAddress};
use rafty::config::{Config, ConfigOverrides};
use rafty::job::registry::JobRegistry;
use rafty::node_state::NodeId;
use rafty::remote_node::{ClusterClient, RemoteNode, RemoteNodeFactory};
use rafty::supervisor::NodeSupervisor;
use std::future::IntoFuture;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(name = "kiwi", version, about = "Raft cluster node")]
struct Cli {
    /// Static bootstrap configuration file.
    #[arg(long, env = "RAFTY_CONFIG", default_value = "rafty/config.yaml")]
    config: PathBuf,

    /// Stable Raft identity; overrides `current-node`.
    #[arg(long, env = "RAFTY_NODE_ID")]
    node_id: Option<NodeId>,

    /// Cluster identifier; overrides `cluster-id`.
    #[arg(long, env = "RAFTY_CLUSTER_ID")]
    cluster_id: Option<ClusterId>,

    /// Peer bind address; overrides `listen`.
    #[arg(long, env = "RAFTY_LISTEN")]
    listen: Option<NodeAddress>,

    /// Address other nodes dial; overrides `advertise`.
    #[arg(long, env = "RAFTY_ADVERTISE")]
    advertise: Option<NodeAddress>,

    /// Whether this node forms the cluster on first start; overrides `bootstrap`.
    #[arg(long, env = "RAFTY_BOOTSTRAP")]
    bootstrap: Option<bool>,

    /// HTTP API bind address.
    #[arg(long, env = "RAFTY_HTTP_LISTEN", default_value = "0.0.0.0:8000")]
    http_listen: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    pretty_env_logger::init();
    dotenvy::dotenv().ok();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("kiwi: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), kiwi::error::Error> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)?;
    let config = config.apply_overrides(ConfigOverrides {
        cluster_id: cli.cluster_id,
        node_id: cli.node_id,
        listen: cli.listen,
        advertise: cli.advertise,
        bootstrap: cli.bootstrap,
    })?;

    log::info!(
        "starting node [{}] in cluster [{}] from [{}]",
        config.node_id,
        config.cluster_id,
        cli.config.display()
    );

    let config = config.into_inner();
    let provider = build_provider_for(&config);
    let app = build_router(provider.clone());
    let peer_app = build_peer_router(provider.clone());

    let api_listener = tokio::net::TcpListener::bind(&cli.http_listen)
        .await
        .map_err(|source| kiwi::error::Error::Bind {
            address: cli.http_listen.clone(),
            source,
        })?;
    let peer_address = config.listen.to_string();
    let peer_listener = tokio::net::TcpListener::bind((config.listen.host(), config.listen.port()))
        .await
        .map_err(|source| kiwi::error::Error::Bind {
            address: peer_address.clone(),
            source,
        })?;
    log::info!("HTTP API listening on [{}]", cli.http_listen);
    log::info!("peer RPC listener listening on [{}]", peer_address);

    let running = RunningNode::start(
        provider.get_required::<JobRegistry>(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        provider.get_required::<ClusterClient>(),
        provider.get_required::<dyn RemoteNodeFactory>(),
        provider.get_required::<DashMap<NodeId, RemoteNode>>(),
    )
    .await?;
    let served = serve_listeners(api_listener, app, peer_listener, peer_app).await;

    log::info!("shutdown requested; stopping background jobs");
    running.shutdown().await;
    served?;
    Ok(())
}

/// Serves both listeners and drains them together on the shutdown signal.
///
/// The watch channel gives both servers the same shutdown trigger. If either
/// listener stops on its own, the other one is told to stop as well; neither task
/// outlives this function.
async fn serve_listeners(
    api_listener: tokio::net::TcpListener,
    api: axum::Router,
    peer_listener: tokio::net::TcpListener,
    peer: axum::Router,
) -> std::io::Result<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let api = axum::serve(api_listener, api)
        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx.clone()))
        .into_future();
    let peer = axum::serve(peer_listener, peer)
        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx.clone()))
        .into_future();
    tokio::pin!(api);
    tokio::pin!(peer);

    tokio::select! {
        _ = shutdown_signal() => {
            let _ = shutdown_tx.send(true);
            api.await?;
            peer.await?;
        }
        result = &mut api => {
            let _ = shutdown_tx.send(true);
            let peer_result = peer.await;
            result?;
            peer_result?;
        }
        result = &mut peer => {
            let _ = shutdown_tx.send(true);
            let api_result = api.await;
            result?;
            api_result?;
        }
    }
    Ok(())
}

async fn wait_for_shutdown(mut receiver: tokio::sync::watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    // The sender lives for the duration of `serve_listeners`; a closed channel
    // means the coordinator is gone and the listener should drain.
    let _ = receiver.changed().await;
}

/// Resolves when the process is asked to stop, so the HTTP server can drain first.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            log::error!("unable to listen for Ctrl+C: {error}");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                log::error!("unable to listen for SIGTERM: {error}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    log::info!("received shutdown signal");
}
