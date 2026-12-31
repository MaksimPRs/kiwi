//! Node composition: every shared handle and the startup/shutdown lifecycle.
//!
//! This module is deliberately transport-agnostic. It builds the consensus handles and
//! keeps them alive, but it never reimplements consensus rules: the supervisor and the
//! jobs in `rafty` own those. A peer transport (for example an HTTP factory) can be
//! supplied through [`NodeHandles::from_config_with_factory`] and then plugs into the
//! retained `remote_nodes` map.

use crate::error::Error;
use arc_swap::ArcSwap;
use dashmap::DashMap;
use rafty::cluster::{ClusterMember, ClusterMembership};
use rafty::config::Config;
use rafty::job::join::JoinJob;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::job::runtime::{NodeContext, NodeRuntime};
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{ApplySnapshot, LeaderWrite, Node, NodeId, State, states::Follower};
use rafty::remote_node::{ClusterClient, RemoteNode, RemoteNodeFactory};
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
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

/// All shared handles of one composed node.
///
/// Constructing the value creates the single `NodeRuntime` attachment for the node.
/// Cloning shares every handle instead of duplicating one; the caller retains the
/// value for as long as the node should stay alive.
#[derive(Clone)]
pub struct NodeHandles {
    /// The validated bootstrap configuration, or `None` for the in-process default
    /// used by tests that only exercise the router.
    pub config: Option<Arc<Config>>,
    pub node_id: NodeId,
    pub membership: Arc<ClusterMembership>,
    /// The peer map shared with the `ClusterClient`. A transport factory or a test can
    /// populate it; the map is expected to exclude the local node.
    pub remote_nodes: Arc<DashMap<NodeId, RemoteNode>>,
    pub cluster_client: Arc<ClusterClient>,
    /// The shared node slot that handlers and jobs observe.
    pub node: Arc<ArcSwap<Node>>,
    pub jobs: Arc<JobRegistry>,
    pub transition: Arc<AsyncMutex<Transition>>,
    pub apply: Arc<StdMutex<ApplySnapshot>>,
    pub writes: Arc<AsyncMutex<LeaderWrite>>,
    pub log: Arc<dyn CommandLog>,
    pub storage: Arc<dyn Storage>,
    pub node_config: Arc<NodeConfig>,
    pub context: Arc<NodeContext>,
    pub runtime: Arc<NodeRuntime>,
    pub supervisor: Arc<NodeSupervisor>,
    /// Concrete log reference retained for the DI trait registration.
    pub(crate) log_impl: Arc<InMemoryCommandLog>,
    /// Concrete storage reference retained for the DI trait registration.
    pub(crate) storage_impl: Arc<InMemoryStorage>,
}

impl NodeHandles {
    /// Builds the handles for a validated bootstrap configuration.
    ///
    /// The initial membership is the configuration's initial state: every listed node
    /// is a voter when `bootstrap` is true and the voter set is empty for a joiner,
    /// which waits to be admitted by a seed.
    pub fn from_config(config: &Config) -> Self {
        let membership = config
            .initial_membership()
            .expect("validated configuration has a valid initial membership");
        let remote_nodes = Arc::new(DashMap::new());
        let cluster_client = Arc::new(ClusterClient::with_membership(
            config.node_id.clone(),
            Arc::clone(&membership),
            Arc::clone(&remote_nodes),
            config.request_timeout,
        ));
        Self::assemble(Some(Arc::new(config.clone())), membership, remote_nodes, cluster_client)
    }

    /// Builds the handles from a configuration and a peer transport factory.
    ///
    /// Every configured peer other than this node gets a transport immediately, so a
    /// joining node can dial its seeds before any membership change has happened. The
    /// same factory is installed on the `ClusterClient` for members added later.
    pub async fn from_config_with_factory(config: &Config, factory: Arc<dyn RemoteNodeFactory>) -> Result<Self, Error> {
        let membership = config
            .initial_membership()
            .expect("validated configuration has a valid initial membership");
        let remote_nodes = Arc::new(DashMap::new());
        let cluster_client = Arc::new(
            ClusterClient::with_membership(
                config.node_id.clone(),
                Arc::clone(&membership),
                Arc::clone(&remote_nodes),
                config.request_timeout,
            )
            .with_factory(Arc::clone(&factory)),
        );

        let mut peers = Vec::new();
        for (id, address) in &config.nodes {
            if id == &config.node_id {
                continue;
            }
            let member = ClusterMember::voter(id.clone(), address.clone());
            peers.push((id.clone(), factory.create(&member).await?));
        }
        for (id, remote) in peers {
            remote_nodes.insert(id, remote);
        }

        Ok(Self::assemble(
            Some(Arc::new(config.clone())),
            membership,
            remote_nodes,
            cluster_client,
        ))
    }

    /// Builds test handles for a node id without a bootstrap configuration.
    ///
    /// This mirrors the historical in-process router default: a single-voter anonymous
    /// membership with no peer transports. It is not a substitute for loading a real
    /// configuration.
    pub fn standalone(node_id: &str) -> Self {
        let node_id = NodeId::new(node_id);
        let remote_nodes = Arc::new(DashMap::new());
        let cluster_client = Arc::new(ClusterClient::new(
            node_id,
            Arc::clone(&remote_nodes),
            rafty::config::DEFAULT_REQUEST_TIMEOUT,
        ));
        let membership = cluster_client.membership().clone();
        Self::assemble(None, membership, remote_nodes, cluster_client)
    }

    fn assemble(
        config: Option<Arc<Config>>,
        membership: Arc<ClusterMembership>,
        remote_nodes: Arc<DashMap<NodeId, RemoteNode>>,
        cluster_client: Arc<ClusterClient>,
    ) -> Self {
        let node_id = cluster_client.node_id().clone();
        let node_config = Arc::new(config.as_deref().map(node_config_from).unwrap_or_default());
        let log_impl = Arc::new(InMemoryCommandLog::default());
        let log: Arc<dyn CommandLog> = log_impl.clone();
        let storage_impl = Arc::new(InMemoryStorage::default());
        let storage: Arc<dyn Storage> = storage_impl.clone();
        let apply = Arc::new(StdMutex::new(ApplySnapshot));
        let writes = Arc::new(AsyncMutex::new(LeaderWrite));
        let context = Arc::new(NodeContext::new(
            node_id.clone(),
            Arc::clone(&cluster_client),
            Arc::clone(&log),
            Arc::clone(&storage),
            Arc::clone(&apply),
            Arc::clone(&writes),
        ));

        let follower = State::<Follower>::new(Arc::clone(&context));
        let node = Arc::new(ArcSwap::from_pointee(Node::Follower(follower)));
        let jobs = Arc::new(JobRegistry::from_current());
        let transition = Arc::new(AsyncMutex::new(Transition));
        let runtime = NodeRuntime::new(
            Arc::clone(&node),
            Arc::clone(&jobs),
            Arc::clone(&node_config),
            Arc::clone(&transition),
        );
        let supervisor = Arc::new(NodeSupervisor::new(Arc::clone(&runtime)));

        Self {
            config,
            node_id,
            membership,
            remote_nodes,
            cluster_client,
            node,
            jobs,
            transition,
            apply,
            writes,
            log,
            storage,
            node_config,
            context,
            runtime,
            supervisor,
            log_impl,
            storage_impl,
        }
    }
}

/// A started node whose background work is owned by [`RunningNode`].
///
/// Dropping this value does not stop the jobs; call [`RunningNode::shutdown`] so every
/// registry-owned task is awaited before the process exits.
pub struct RunningNode {
    handles: NodeHandles,
    admission: Option<JoinHandle<()>>,
}

impl RunningNode {
    /// Starts the node according to its static bootstrap configuration.
    ///
    /// A bootstrapping node starts its role jobs immediately. A joining node first
    /// starts a `JoinJob`; its consensus jobs are started only after the node appears
    /// in the membership returned by a seed. This keeps a joiner from campaigning
    /// before it has been admitted.
    pub async fn start(handles: NodeHandles) -> Result<Self, Error> {
        let config = handles.config.clone();
        match config.as_deref() {
            Some(config) if !config.bootstrap => {
                let seeds = config
                    .seed_ids()
                    .into_iter()
                    .cloned()
                    .collect::<Vec<NodeId>>();
                log::info!(
                    "node [{}] is joining cluster [{}] through {} seed(s)",
                    handles.node_id,
                    config.cluster_id,
                    seeds.len()
                );
                let join = JoinJob::new(
                    Arc::clone(&handles.cluster_client),
                    handles.node_id.clone(),
                    config.join_request(),
                    seeds,
                    config.election_timeout,
                );
                handles.jobs.register(Arc::new(join));
                handles.jobs.start(JobKey::Join);
                let admission = tokio::spawn(wait_for_admission(handles.clone()));
                Ok(Self {
                    handles,
                    admission: Some(admission),
                })
            }
            Some(config) => {
                log::info!(
                    "node [{}] is bootstrapping cluster [{}] with {} configured voter(s)",
                    handles.node_id,
                    config.cluster_id,
                    config.nodes.len()
                );
                handles.supervisor.start().await?;
                Ok(Self {
                    handles,
                    admission: None,
                })
            }
            None => {
                handles.supervisor.start().await?;
                Ok(Self {
                    handles,
                    admission: None,
                })
            }
        }
    }

    /// The shared handles of the running node.
    pub fn handles(&self) -> &NodeHandles {
        &self.handles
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
        self.handles.jobs.shutdown().await;
        log::info!("node [{}] stopped", self.handles.node_id);
    }
}

/// Waits until admission put this node in the membership, then starts consensus jobs.
async fn wait_for_admission(handles: NodeHandles) {
    let mut ticker = tokio::time::interval(ADMISSION_POLL_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        if handles.cluster_client.exists(&handles.node_id) {
            break;
        }
        ticker.tick().await;
    }

    log::info!("node [{}] was admitted; starting consensus jobs", handles.node_id);
    // The JoinJob may have finished on its own; stop also unregisters it and waits for
    // a still-running driver, which is safe here because this is not a job task.
    handles.jobs.stop(JobKey::Join).await;
    if let Err(error) = handles.supervisor.start().await {
        log::error!(
            "node [{}] was admitted but its consensus jobs failed to start: {error}",
            handles.node_id
        );
    }
}
