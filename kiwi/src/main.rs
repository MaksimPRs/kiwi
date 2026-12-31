//! Node executable.
//!
//! The HTTP layer lives in the library so that tests can build the same router without
//! binding a socket. `clap` parses the flags and their `RAFTY_*` environment fallbacks;
//! the YAML file supplies the cluster topology. Precedence is CLI > environment >
//! YAML > defaults.
//!
//! The peer transport (heartbeat, log replication and join) is not wired to HTTP yet, so
//! the configuration currently initializes membership only.

use clap::Parser;
use kiwi::build_router;
use kiwi::di_container::build_provider_for;
use rafty::cluster::{ClusterId, NodeAddress};
use rafty::config::{Config, ConfigOverrides};
use rafty::node_state::NodeId;
use std::path::PathBuf;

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
async fn main() -> Result<(), kiwi::error::Error> {
    pretty_env_logger::init();
    dotenvy::dotenv().ok();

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

    let app = build_router(build_provider_for(&config));
    let listener = tokio::net::TcpListener::bind(&cli.http_listen)
        .await
        .map_err(|source| kiwi::error::Error::Bind {
            address: cli.http_listen.clone(),
            source,
        })?;
    log::info!("listening on [{}]", cli.http_listen);
    axum::serve(listener, app).await?;
    Ok(())
}
