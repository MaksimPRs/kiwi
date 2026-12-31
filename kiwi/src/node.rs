//! Node lifecycle: start the jobs, observe admission, and shut everything down.
//!
//! This module is deliberately transport-agnostic. It resolves the shared services
//! owned by the DI container and never reimplements consensus rules: the supervisor and
//! the jobs in `rafty` own those.

use crate::error::Error;
use di::ServiceProvider;
use rafty::config::Config;
use rafty::job::join::JoinJob;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::node_state::NodeId;
use rafty::remote_node::ClusterClient;
use rafty::supervisor::{NodeConfig, NodeSupervisor};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

/// Period used to observe that a joining node was admitted.
///
/// This is a polling interval for the composition layer, not a consensus timer. The
/// actual join attempts are scheduled by the `JobRegistry` and driven by `JoinJob`.
const ADMISSION_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Builds the library runtime configuration from the validated static configuration.
///
/// The YAML file exposes one election timeout value, so the randomized range is set to
/// that exact value. The chunk size and both snapshot settings map one-to-one to their
/// `NodeConfig` fields.
pub fn node_config_from(config: &Config) -> NodeConfig {
    NodeConfig {
        election_timeout: (config.election_timeout..=config.election_timeout).into(),
        heartbeat_interval: config.heartbeat_interval,
        replication_chunk_size: config.replication_chunk_size,
        snapshot_threshold: config.snapshot_threshold,
        snapshot_interval: config.snapshot_interval,
    }
}

/// A started node whose background work is owned by [`RunningNode`].
///
/// The provider is a clone of the DI container that owns every shared service. Dropping
/// this value does not stop the jobs; call [`RunningNode::shutdown`] so every
/// registry-owned task is awaited before the process exits.
pub struct RunningNode {
    provider: ServiceProvider,
    admission: Option<JoinHandle<()>>,
}

impl RunningNode {
    /// Starts the node according to its static bootstrap configuration.
    ///
    /// A bootstrapping node starts its role jobs immediately. A joining node first
    /// starts a `JoinJob`; its consensus jobs are started only after the node appears
    /// in the membership returned by a seed. This keeps a joiner from campaigning
    /// before it has been admitted.
    pub async fn start(provider: ServiceProvider) -> Result<Self, Error> {
        let config = provider.get::<Config>();
        let jobs = provider.get_required::<JobRegistry>();
        let supervisor = provider.get_required::<NodeSupervisor>();
        let node_id = provider.get_required::<NodeId>();
        match config.as_deref() {
            Some(config) if !config.bootstrap => {
                let seeds = config
                    .seed_ids()
                    .into_iter()
                    .cloned()
                    .collect::<Vec<NodeId>>();
                log::info!(
                    "node [{}] is joining cluster [{}] through {} seed(s)",
                    node_id.as_ref(),
                    config.cluster_id,
                    seeds.len()
                );
                let join = JoinJob::new(
                    provider.get_required::<ClusterClient>(),
                    node_id.as_ref().clone(),
                    config.join_request(),
                    seeds,
                    config.election_timeout,
                );
                jobs.register(Arc::new(join));
                jobs.start(JobKey::Join);
                let admission = tokio::spawn(wait_for_admission(provider.clone()));
                Ok(Self {
                    provider,
                    admission: Some(admission),
                })
            }
            Some(config) => {
                log::info!(
                    "node [{}] is bootstrapping cluster [{}] with {} configured voter(s)",
                    node_id.as_ref(),
                    config.cluster_id,
                    config.nodes.len()
                );
                supervisor.start().await?;
                Ok(Self {
                    provider,
                    admission: None,
                })
            }
            None => {
                supervisor.start().await?;
                Ok(Self {
                    provider,
                    admission: None,
                })
            }
        }
    }

    /// Stops the admission waiter and every registry-owned job.
    ///
    /// The join waiter is aborted first so it cannot start new jobs while the registry
    /// is being shut down. `JobRegistry::shutdown` then awaits every remaining job.
    pub async fn shutdown(self) {
        if let Some(admission) = self.admission {
            admission.abort();
            let _ = admission.await;
        }
        self.provider.get_required::<JobRegistry>().shutdown().await;
        let node_id = self.provider.get_required::<NodeId>();
        log::info!("node [{}] stopped", node_id.as_ref());
    }
}

/// Waits until admission put this node in the membership, then starts consensus jobs.
async fn wait_for_admission(provider: ServiceProvider) {
    let cluster_client = provider.get_required::<ClusterClient>();
    let node_id = provider.get_required::<NodeId>();
    let jobs = provider.get_required::<JobRegistry>();
    let mut ticker = tokio::time::interval(ADMISSION_POLL_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        if cluster_client.exists(node_id.as_ref()) {
            break;
        }
        ticker.tick().await;
    }

    log::info!("node [{}] was admitted; starting consensus jobs", node_id.as_ref());
    // The JoinJob may have finished on its own; stop also unregisters it and waits for
    // a still-running driver, which is safe here because this is not a job task.
    jobs.stop(JobKey::Join).await;
    if let Err(error) = provider.get_required::<NodeSupervisor>().start().await {
        log::error!(
            "node [{}] was admitted but its consensus jobs failed to start: {error}",
            node_id.as_ref()
        );
    }
}
