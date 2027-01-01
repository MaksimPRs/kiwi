//! Node executable.
//!
//! The HTTP layer lives in the library so that tests can build the same router without
//! binding a socket. `clap` parses the flags and their `RAFTY_*` environment fallbacks;
//! the YAML file supplies the cluster topology. Precedence is CLI > environment >
//! YAML > defaults.
//!
//! The DI container builds and retains every shared service while the binary resolves the
//! services the lifecycle needs and passes them explicitly. The peer transport is
//! supplied by a separate module; this binary owns the HTTP API listener and the
//! graceful shutdown that stops every background job.

use clap::Parser;
use kiwi::build_router;
use kiwi::di_container::build_provider_for;
use kiwi::node::RunningNode;
use rafty::cluster::{ClusterId, NodeAddress};
use rafty::config::{Config, ConfigOverrides};
use rafty::job::registry::JobRegistry;
use rafty::node_state::NodeId;
use rafty::remote_node::ClusterClient;
use rafty::supervisor::NodeSupervisor;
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
    let listener = tokio::net::TcpListener::bind(&cli.http_listen)
        .await
        .map_err(|source| kiwi::error::Error::Bind {
            address: cli.http_listen.clone(),
            source,
        })?;
    log::info!("listening on [{}]", cli.http_listen);

    let running = RunningNode::start(
        provider.get_required::<JobRegistry>(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        provider.get_required::<ClusterClient>(),
    )
    .await?;
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    log::info!("shutdown requested; stopping background jobs");
    running.shutdown().await;
    served?;
    Ok(())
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
