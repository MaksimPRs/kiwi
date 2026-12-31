//! Composition and lifecycle wiring: DI-owned services, config mapping, bootstrap and
//! join startup, and shutdown of every registry-owned job.

use arc_swap::ArcSwap;
use async_trait::async_trait;
use dashmap::DashMap;
use di::ServiceProvider;
use kiwi::di_container::{build_provider_for, build_provider_for_with_factory};
use kiwi::node::RunningNode;
use rafty::cluster::{ClusterConfiguration, ClusterId, ClusterMember, NodeAddress};
use rafty::config::Config;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::node_state::{Node, NodeId};
use rafty::remote_node::{
    CandidateClient, ClusterClient, FollowerClient, JoinClient, LeaderClient, RemoteNode, RemoteNodeError,
    RemoteNodeFactory,
};
use rafty::supervisor::NodeSupervisor;
use rafty::transport::model::common::{HeartbeatRequest, HeartbeatResponse};
use rafty::transport::model::log::{
    AppendEntriesRequest, AppendEntriesResponse, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::membership::{JoinRequest, JoinResponse};
use rafty::transport::model::vote::{VoteRequest, VoteResponse};
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const BOOTSTRAP_CONFIG: &str = r#"
config:
  cluster-id: kiwi-lifecycle
  current-node: node1
  listen: 127.0.0.1:11001
  advertise: node1:11001
  request-timeout: 200ms
  heartbeat-interval: 10ms
  election-timeout: 30ms
  replication-chunk-size: 17
  snapshot-threshold: 23
  snapshot-interval: 40ms
  bootstrap: true
  nodes:
    node1: "node1:11001"
"#;

const JOIN_CONFIG: &str = r#"
config:
  cluster-id: kiwi-lifecycle
  current-node: node4
  listen: 127.0.0.1:11004
  advertise: node4:11004
  request-timeout: 200ms
  heartbeat-interval: 10ms
  election-timeout: 30ms
  bootstrap: false
  nodes:
    node1: "node1:11001"
"#;

fn config(yaml: &str) -> Config {
    Config::from_yaml(yaml)
        .expect("test configuration must be valid")
        .into_inner()
}

async fn wait_until(description: &str, timeout: Duration, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting for {description}");
}

fn node_is_leader(provider: &ServiceProvider) -> bool {
    matches!(&*provider.get_required::<ArcSwap<Node>>().load_full(), Node::Leader(_))
}

#[tokio::test]
async fn bootstrap_node_starts_the_supervisor_and_runs_its_jobs() {
    let config = config(BOOTSTRAP_CONFIG);
    let provider = build_provider_for(&config);
    let cluster_client = provider.get_required::<ClusterClient>();
    let jobs = provider.get_required::<JobRegistry>();
    assert_eq!(cluster_client.membership().configuration().voter_count(), 1);

    let running = RunningNode::start(
        jobs.clone(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        cluster_client.clone(),
        provider.get_required::<dyn RemoteNodeFactory>(),
        provider.get_required::<DashMap<NodeId, RemoteNode>>(),
    )
    .await
    .expect("bootstrap node must start");
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(
        jobs.is_registered(JobKey::Join) == false,
        "a bootstrap node must not install a join job"
    );

    wait_until(
        "the single bootstrap voter to elect itself",
        Duration::from_secs(2),
        || node_is_leader(&provider),
    )
    .await;

    running.shutdown().await;
    for key in [
        JobKey::HeartbeatPooling,
        JobKey::ElectionCountdown,
        JobKey::LogReplication,
        JobKey::Join,
        JobKey::Snapshot,
    ] {
        assert!(!jobs.is_running(key), "{key:?} outlived shutdown");
    }
}

/// A peer transport whose join answer flips once the test lets it.
#[derive(Debug)]
struct FakePeer {
    ready: Arc<AtomicBool>,
    leader_id: NodeId,
    configuration: ClusterConfiguration,
}

impl FakePeer {
    fn join_response(&self) -> ClusterMessage<JoinResponse> {
        if self.ready.load(Ordering::Acquire) {
            ClusterMessage::new(
                self.leader_id.clone(),
                Term::default(),
                JoinResponse::Accepted {
                    leader_id: self.leader_id.clone(),
                    configuration: self.configuration.clone(),
                    voter: false,
                },
            )
        } else {
            ClusterMessage::new(
                self.leader_id.clone(),
                Term::default(),
                JoinResponse::Rejected {
                    reason: "leader is not ready yet".to_owned(),
                },
            )
        }
    }
}

#[async_trait]
impl JoinClient for FakePeer {
    async fn join(
        &self,
        _request: &ClusterMessage<Arc<JoinRequest>>,
    ) -> Result<ClusterMessage<JoinResponse>, RemoteNodeError> {
        Ok(self.join_response())
    }
}

#[async_trait]
impl CandidateClient for FakePeer {
    async fn ask_for_vote(
        &self,
        request: &ClusterMessage<VoteRequest>,
    ) -> Result<ClusterMessage<VoteResponse>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            self.leader_id.clone(),
            request.metadata.term,
            VoteResponse { voted: false },
        ))
    }
}

#[async_trait]
impl FollowerClient for FakePeer {
    async fn request_log(
        &self,
        request: ClusterMessage<LogReplicationRequest>,
    ) -> Result<ClusterMessage<LogReplicationResponse>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            self.leader_id.clone(),
            request.metadata.term,
            Default::default(),
        ))
    }
}

#[async_trait]
impl LeaderClient for FakePeer {
    async fn append_entries(
        &self,
        request: &ClusterMessage<AppendEntriesRequest>,
    ) -> Result<ClusterMessage<AppendEntriesResponse>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            self.leader_id.clone(),
            request.metadata.term,
            Default::default(),
        ))
    }

    async fn heartbeat(
        &self,
        request: &ClusterMessage<HeartbeatRequest>,
    ) -> Result<ClusterMessage<HeartbeatResponse>, RemoteNodeError> {
        Ok(ClusterMessage::new(
            self.leader_id.clone(),
            request.metadata.term,
            HeartbeatResponse {},
        ))
    }
}

/// Creates fake transports for the configured seed through the DI factory seam.
#[derive(Debug)]
struct FakeFactory {
    peer: Arc<FakePeer>,
}

#[async_trait]
impl RemoteNodeFactory for FakeFactory {
    async fn create(&self, _member: &ClusterMember) -> Result<RemoteNode, RemoteNodeError> {
        let peer = self.peer.clone();
        Ok(RemoteNode::with_join(peer.clone(), peer.clone(), peer.clone(), peer))
    }
}

fn joining_configuration() -> ClusterConfiguration {
    ClusterConfiguration::new(
        ClusterId::new("kiwi-lifecycle").expect("static cluster id"),
        LogIndex::default(),
        vec![
            ClusterMember::voter(NodeId::new("node1"), "node1:11001".parse().unwrap()),
            ClusterMember::learner(NodeId::new("node4"), "node4:11004".parse().unwrap()),
        ],
    )
    .expect("test configuration is valid")
    .into_inner()
}

#[tokio::test]
async fn joining_node_runs_join_until_admitted_then_starts_consensus_jobs() {
    let config = config(JOIN_CONFIG);
    let ready = Arc::new(AtomicBool::new(false));
    let peer = Arc::new(FakePeer {
        ready: Arc::clone(&ready),
        leader_id: NodeId::new("node1"),
        configuration: joining_configuration(),
    });
    let provider = build_provider_for_with_factory(
        &config,
        Arc::new(FakeFactory {
            peer: Arc::clone(&peer),
        }),
    );
    let cluster_client = provider.get_required::<ClusterClient>();
    let jobs = provider.get_required::<JobRegistry>();
    assert_eq!(
        cluster_client.membership().configuration().voter_count(),
        0,
        "a joiner must not start with a quorum"
    );

    let running = RunningNode::start(
        jobs.clone(),
        config.node_id.clone(),
        config,
        provider.get_required::<NodeSupervisor>(),
        cluster_client.clone(),
        provider.get_required::<dyn RemoteNodeFactory>(),
        provider.get_required::<DashMap<NodeId, RemoteNode>>(),
    )
    .await
    .expect("joining node must start its join flow");
    assert!(jobs.is_running(JobKey::Join));
    assert!(
        !jobs.is_running(JobKey::ElectionCountdown),
        "a joiner must not campaign before admission"
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !jobs.is_running(JobKey::ElectionCountdown),
        "a repeatedly rejected joiner must keep waiting"
    );
    assert!(jobs.is_running(JobKey::Join));

    ready.store(true, Ordering::Release);
    wait_until(
        "the admitted joiner to start its consensus jobs",
        Duration::from_secs(2),
        || jobs.is_running(JobKey::ElectionCountdown),
    )
    .await;
    assert_eq!(
        cluster_client
            .configuration()
            .get(&NodeId::new("node4"))
            .map(|member| member.is_learner()),
        Some(true)
    );
    assert!(
        !jobs.is_running(JobKey::Join),
        "the join job must be stopped after admission"
    );

    running.shutdown().await;
    assert!(!jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::Snapshot));
}

#[test]
fn join_config_maps_to_a_joiner_request() {
    let config = config(JOIN_CONFIG);

    assert!(!config.bootstrap);
    assert_eq!(config.seed_ids(), vec![&NodeId::new("node1")]);
    assert_eq!(config.join_request().node_id, NodeId::new("node4"));
    assert_eq!(
        config.join_request().address,
        "node4:11004".parse::<NodeAddress>().unwrap()
    );
    assert!(
        config
            .initial_membership()
            .unwrap()
            .configuration()
            .voter_count()
            == 0
    );
}

#[test]
fn invalid_config_is_reported_with_a_useful_message() {
    let error = Config::from_yaml(
        r#"
config:
  cluster-id: kiwi-lifecycle
  current-node: node1
  listen: 127.0.0.1:11001
  advertise: node1:11001
  heartbeat-interval: 200ms
  election-timeout: 100ms
  nodes:
    node1: "node1:11001"
"#,
    )
    .unwrap_err();
    let message = format!("{error:#}");

    assert!(message.contains("election-timeout"), "unexpected error: {message}");
    assert!(!message.is_empty());
}
