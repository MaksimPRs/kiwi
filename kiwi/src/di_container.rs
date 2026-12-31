use std::time::Duration;

use arc_swap::ArcSwap;
use dashmap::DashMap;
use di::{Ref, ServiceCollection, ServiceProvider, singleton, singleton_as_self};
use rafty::{
    config::{Config, DEFAULT_REQUEST_TIMEOUT},
    job::{
        registry::JobRegistry,
        runtime::{NodeContext, NodeRuntime},
    },
    log::{CommandLog, InMemoryCommandLog},
    node_state::{ApplySnapshot, LeaderWrite, Node, NodeId, State, states::Follower},
    remote_node::ClusterClient,
    storage::{InMemoryStorage, Storage},
    supervisor::{NodeConfig, NodeSupervisor, Transition},
};
use tokio::sync::Mutex;

/// Builds the DI container for one node.
///
/// # Panics
///
/// Panics when called outside of a Tokio runtime, because [`JobRegistry::from_current`]
/// needs the current runtime handle.
pub fn build_provider(node_id: &str) -> ServiceProvider {
    build_provider_with(node_id, None)
}

/// Builds the DI container from the static bootstrap configuration.
///
/// The membership starts at the configuration's initial state (all voters for a
/// bootstrap node, no voters for a joiner). Peer transports are still absent until the
/// HTTP transport is implemented.
pub fn build_provider_for(config: &Config) -> ServiceProvider {
    build_provider_with(config.node_id.as_str(), Some(config))
}

fn build_provider_with(node_id: &str, config: Option<&Config>) -> ServiceProvider {
    let configured_node_id = node_id.to_owned();
    let request_timeout = config
        .map(|config| config.request_timeout)
        .unwrap_or(DEFAULT_REQUEST_TIMEOUT);
    let node_config = config
        .map(|config| NodeConfig {
            heartbeat_interval: config.heartbeat_interval,
            election_timeout: (config.election_timeout..=config.election_timeout).into(),
            ..NodeConfig::default()
        })
        .unwrap_or_default();
    let membership = config
        .map(Config::initial_membership)
        .map(|config| config.expect("validated configuration"));

    ServiceCollection::new()
        .add(singleton::<dyn CommandLog, InMemoryCommandLog>().from(|_| Ref::new(InMemoryCommandLog::default())))
        .add(singleton::<dyn Storage, InMemoryStorage>().from(|_| Ref::new(InMemoryStorage::default())))
        .add(singleton_as_self::<JobRegistry>().from(|_| Ref::new(JobRegistry::from_current())))
        .add(singleton_as_self::<Duration>().from(move |_| Ref::new(request_timeout)))
        .add(singleton_as_self::<NodeConfig>().from(move |_| Ref::new(node_config.clone())))
        .add(singleton_as_self::<NodeId>().from(move |_| Ref::new(NodeId::new(&configured_node_id))))
        .add(singleton_as_self::<std::sync::Mutex<ApplySnapshot>>().from(|_| Default::default()))
        .add(singleton_as_self::<Mutex<LeaderWrite>>().from(|_| Default::default()))
        .add(singleton_as_self::<Mutex<Transition>>().from(|_| Default::default()))
        .add(singleton_as_self::<ClusterClient>().from(move |sp| {
            let node_id = sp.get_required::<NodeId>().as_ref().clone();
            let max_timeout = *sp.get_required::<Duration>();
            let remote_nodes = Ref::new(DashMap::new());
            Ref::new(match &membership {
                Some(membership) => {
                    ClusterClient::with_membership(node_id, Ref::clone(membership), remote_nodes, max_timeout)
                }
                None => ClusterClient::new(node_id, remote_nodes, max_timeout),
            })
        }))
        .add(singleton_as_self::<NodeContext>().from(|sp| {
            Ref::new(NodeContext::new(
                sp.get_required::<NodeId>().as_ref().clone(),
                sp.get_required::<ClusterClient>(),
                sp.get_required::<dyn CommandLog>(),
                sp.get_required::<dyn Storage>(),
                sp.get_required::<std::sync::Mutex<ApplySnapshot>>(),
                sp.get_required::<Mutex<LeaderWrite>>(),
            ))
        }))
        .add(singleton_as_self::<ArcSwap<Node>>().from(|sp| {
            let follower = State::<Follower>::new(sp.get_required());
            Ref::new(ArcSwap::from_pointee(Node::Follower(follower)))
        }))
        .add(singleton_as_self::<NodeRuntime>().from(|sp| {
            NodeRuntime::new(
                sp.get_required::<ArcSwap<Node>>(),
                sp.get_required::<JobRegistry>(),
                sp.get_required::<NodeConfig>(),
                sp.get_required::<Mutex<Transition>>(),
            )
        }))
        .add(singleton_as_self::<NodeSupervisor>().from(|sp| Ref::new(NodeSupervisor::new(sp.get_required()))))
        .build_provider()
        .expect("Unable to create DI configuration")
}
