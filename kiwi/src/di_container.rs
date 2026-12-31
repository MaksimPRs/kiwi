//! Dependency-injection wiring for one node.
//!
//! [`NodeHandles`] owns the actual allocations; this module only registers those same
//! shared handles with the DI container so handlers and future modules resolve the
//! node they are serving instead of constructing a second one.

use crate::node::NodeHandles;
use arc_swap::ArcSwap;
use di::{Ref, ServiceCollection, ServiceProvider, singleton, singleton_as_self};
use rafty::config::{Config, DEFAULT_REQUEST_TIMEOUT};
use rafty::job::registry::JobRegistry;
use rafty::job::runtime::{NodeContext, NodeRuntime};
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{ApplySnapshot, LeaderWrite, Node, NodeId};
use rafty::remote_node::ClusterClient;
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::sync::Mutex;

/// Builds the DI container for a node from a validated bootstrap configuration.
pub fn build_provider_for(config: &Config) -> ServiceProvider {
    build_provider_from_handles(NodeHandles::from_config(config))
}

/// Builds the DI container for an in-process node without a configuration file.
///
/// This is the lightweight path used by router tests; it still builds the full shared
/// handle set through [`NodeHandles::standalone`].
pub fn build_provider(node_id: &str) -> ServiceProvider {
    build_provider_from_handles(NodeHandles::standalone(node_id))
}

/// Registers one node's already-built shared handles with a DI container.
///
/// The caller keeps its own [`NodeHandles`] clone, so the node, supervisor, jobs, and
/// every lock are the exact allocations the handlers resolve.
pub fn build_provider_from_handles(handles: NodeHandles) -> ServiceProvider {
    let request_timeout = handles
        .config
        .as_ref()
        .map(|config| config.request_timeout)
        .unwrap_or(DEFAULT_REQUEST_TIMEOUT);

    ServiceCollection::new()
        .add(singleton::<dyn CommandLog, InMemoryCommandLog>().from({
            let log = handles.log_impl.clone();
            move |_| log.clone()
        }))
        .add(singleton::<dyn Storage, InMemoryStorage>().from({
            let storage = handles.storage_impl.clone();
            move |_| storage.clone()
        }))
        .add(singleton_as_self::<JobRegistry>().from({
            let jobs = handles.jobs.clone();
            move |_| jobs.clone()
        }))
        .add(singleton_as_self::<Duration>().from(move |_| Ref::new(request_timeout)))
        .add(singleton_as_self::<NodeConfig>().from({
            let config = handles.node_config.clone();
            move |_| config.clone()
        }))
        .add(singleton_as_self::<NodeId>().from({
            let node_id = handles.node_id.clone();
            move |_| Ref::new(node_id.clone())
        }))
        .add(singleton_as_self::<StdMutex<ApplySnapshot>>().from({
            let apply = handles.apply.clone();
            move |_| apply.clone()
        }))
        .add(singleton_as_self::<Mutex<LeaderWrite>>().from({
            let writes = handles.writes.clone();
            move |_| writes.clone()
        }))
        .add(singleton_as_self::<Mutex<Transition>>().from({
            let transition = handles.transition.clone();
            move |_| transition.clone()
        }))
        .add(singleton_as_self::<ClusterClient>().from({
            let client = handles.cluster_client.clone();
            move |_| client.clone()
        }))
        .add(singleton_as_self::<NodeContext>().from({
            let context = handles.context.clone();
            move |_| context.clone()
        }))
        .add(singleton_as_self::<ArcSwap<Node>>().from({
            let node = handles.node.clone();
            move |_| node.clone()
        }))
        .add(singleton_as_self::<NodeRuntime>().from({
            let runtime = handles.runtime.clone();
            move |_| runtime.clone()
        }))
        .add(singleton_as_self::<NodeSupervisor>().from({
            let supervisor = handles.supervisor.clone();
            move |_| supervisor.clone()
        }))
        .add(singleton_as_self::<NodeHandles>().from({
            let node = handles.clone();
            move |_| Ref::new(node.clone())
        }))
        .build_provider()
        .expect("Unable to create DI configuration")
}
