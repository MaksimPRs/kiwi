//! Dependency-injection wiring for one node.
//!
//! The DI container owns every shared allocation for a node. Membership, the cluster
//! client, the single HTTP client, log and storage, the consensus locks and context,
//! the node slot, the job registry, the runtime, and the supervisor are all singleton
//! services built from other services. Handlers resolve those services, and the binary
//! resolves the lifecycle's dependencies from the same singletons instead of building
//! a second set of handles.

use crate::node::node_config_from;
use crate::transport::HttpRemoteNodeFactory;
use arc_swap::ArcSwap;
use dashmap::DashMap;
use di::{Ref, ServiceCollection, ServiceProvider, existing_as_self, singleton, singleton_as_self, singleton_factory};
use rafty::config::{Config, DEFAULT_REQUEST_TIMEOUT};
use rafty::job::registry::JobRegistry;
use rafty::job::runtime::{NodeContext, NodeRuntime};
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{ApplySnapshot, LeaderWrite, Node, NodeId, State, states::Follower};
use rafty::remote_node::{ClusterClient, RemoteNode, RemoteNodeFactory};
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::sync::Mutex;

/// Builds the DI container for a node from a validated bootstrap configuration.
pub fn build_provider_for(config: &Config) -> ServiceProvider {
    assemble(
        Some(config.clone()),
        config.node_id.clone(),
        config.request_timeout,
        None,
    )
}

/// Builds the DI container for a configured node with an injected peer transport factory.
pub fn build_provider_for_with_factory(config: &Config, factory: Arc<dyn RemoteNodeFactory>) -> ServiceProvider {
    assemble(
        Some(config.clone()),
        config.node_id.clone(),
        config.request_timeout,
        Some(factory),
    )
}

/// Builds the DI container for an in-process node without a configuration file.
///
/// This is the lightweight path used by router tests; it still builds the full set of
/// shared services through the DI container.
pub fn build_provider(node_id: &str) -> ServiceProvider {
    assemble(None, NodeId::new(node_id), DEFAULT_REQUEST_TIMEOUT, None)
}

/// Builds the node's single shared HTTP client.
///
/// This is the one place where the client policy is configured. Cluster-internal
/// calls must not inherit system proxies or follow redirects, and they have no
/// client-wide timeout because every request carries its own deadline. TLS and
/// HTTP/2 are disabled at compile time by the workspace's `reqwest` feature
/// selection (`default-features = false`), so this client speaks plain HTTP/1.1.
fn peer_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("the node's peer HTTP client configuration is valid")
}

fn assemble(
    config: Option<Config>,
    node_id: NodeId,
    request_timeout: Duration,
    factory: Option<Arc<dyn RemoteNodeFactory>>,
) -> ServiceProvider {
    let node_config = config.as_ref().map(node_config_from).unwrap_or_default();
    let mut services = ServiceCollection::new();
    if let Some(config) = config {
        services.add(existing_as_self(config));
    }

    services
        .add(existing_as_self(node_id))
        .add(existing_as_self(request_timeout))
        .add(existing_as_self(node_config))
        .add(singleton_as_self::<reqwest::Client>().from(|_| Ref::new(peer_client())));
    match factory {
        Some(factory) => {
            services.add(singleton_factory::<dyn RemoteNodeFactory, _>(move |_| factory.clone()));
        }
        None => {
            services.add(
                singleton::<dyn RemoteNodeFactory, HttpRemoteNodeFactory>().from(|provider| {
                    Ref::new(HttpRemoteNodeFactory::new(
                        provider.get_required::<reqwest::Client>().as_ref().clone(),
                        *provider.get_required::<Duration>(),
                    ))
                }),
            );
        }
    }

    services
        .add(singleton_as_self::<DashMap<NodeId, RemoteNode>>().from(|_| Default::default()))
        .add(singleton_as_self::<ClusterClient>().from(cluster_client))
        .add(singleton_as_self::<InMemoryCommandLog>().from(|_| Ref::new(InMemoryCommandLog::default())))
        .add(
            singleton::<dyn CommandLog, InMemoryCommandLog>()
                .from(|provider| provider.get_required::<InMemoryCommandLog>()),
        )
        .add(singleton_as_self::<InMemoryStorage>().from(|_| Ref::new(InMemoryStorage::default())))
        .add(singleton::<dyn Storage, InMemoryStorage>().from(|provider| provider.get_required::<InMemoryStorage>()))
        .add(singleton_as_self::<StdMutex<ApplySnapshot>>().from(|_| Ref::new(StdMutex::new(ApplySnapshot))))
        .add(singleton_as_self::<Mutex<LeaderWrite>>().from(|_| Ref::new(Mutex::new(LeaderWrite))))
        .add(singleton_as_self::<JobRegistry>().from(|_| Ref::new(JobRegistry::from_current())))
        .add(singleton_as_self::<Mutex<Transition>>().from(|_| Ref::new(Mutex::new(Transition))))
        .add(singleton_as_self::<NodeContext>().from(node_context))
        .add(singleton_as_self::<ArcSwap<Node>>().from(node_slot))
        .add(singleton_as_self::<NodeRuntime>().from(node_runtime))
        .add(
            singleton_as_self::<NodeSupervisor>()
                .from(|provider| Ref::new(NodeSupervisor::new(provider.get_required::<NodeRuntime>()))),
        )
        .build_provider()
        .expect("Unable to create DI configuration")
}

fn cluster_client(provider: &ServiceProvider) -> Ref<ClusterClient> {
    let node_id = provider.get_required::<NodeId>();
    let remote_nodes = provider.get_required::<DashMap<NodeId, RemoteNode>>();
    let request_timeout = *provider.get_required::<Duration>();
    let client = match provider.get::<Config>() {
        Some(config) => {
            let membership = config
                .initial_membership()
                .expect("validated configuration has a valid initial membership");
            ClusterClient::with_membership(node_id.as_ref().clone(), membership, remote_nodes, request_timeout)
        }
        None => ClusterClient::new(node_id.as_ref().clone(), remote_nodes, request_timeout),
    };
    Ref::new(client.with_factory(provider.get_required::<dyn RemoteNodeFactory>()))
}

fn node_context(provider: &ServiceProvider) -> Ref<NodeContext> {
    Ref::new(NodeContext::new(
        provider.get_required::<NodeId>().as_ref().clone(),
        provider.get_required::<ClusterClient>(),
        provider.get_required::<dyn CommandLog>(),
        provider.get_required::<dyn Storage>(),
        provider.get_required::<StdMutex<ApplySnapshot>>(),
        provider.get_required::<Mutex<LeaderWrite>>(),
    ))
}

fn node_slot(provider: &ServiceProvider) -> Ref<ArcSwap<Node>> {
    let follower = State::<Follower>::new(provider.get_required::<NodeContext>());
    Ref::new(ArcSwap::from_pointee(Node::Follower(follower)))
}

fn node_runtime(provider: &ServiceProvider) -> Ref<NodeRuntime> {
    NodeRuntime::new(
        provider.get_required::<ArcSwap<Node>>(),
        provider.get_required::<JobRegistry>(),
        provider.get_required::<NodeConfig>(),
        provider.get_required::<Mutex<Transition>>(),
    )
}
