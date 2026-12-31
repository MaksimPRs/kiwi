//! A joining node is admitted as a learner. The automatic countdown must not let it
//! campaign until the configuration promotes it to a voter.

mod support;

use rafty::cluster::{ClusterConfiguration, ClusterId, ClusterMember};
use rafty::job::registry::JobKey;
use rafty::log::CommandLog;
use rafty::node_state::Node;
use rafty::transport::model::LogIndex;
use rafty::validation::Valid;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use support::*;
use tokio::time::Duration;

fn learner_configuration() -> Valid<ClusterConfiguration> {
    ClusterConfiguration::new(
        ClusterId::new("learner-election").expect("static cluster id"),
        LogIndex::default(),
        vec![
            ClusterMember::learner(node_id("node1"), "node1:1001".parse().unwrap()),
            ClusterMember::voter(node_id("node2"), "node2:1002".parse().unwrap()),
        ],
    )
    .expect("learner configuration is valid")
}

fn promoted_configuration() -> Valid<ClusterConfiguration> {
    ClusterConfiguration::new(
        ClusterId::new("learner-election").expect("static cluster id"),
        LogIndex::default(),
        vec![
            ClusterMember::voter(node_id("node1"), "node1:1001".parse().unwrap()),
            ClusterMember::voter(node_id("node2"), "node2:1002".parse().unwrap()),
        ],
    )
    .expect("promoted configuration is valid")
}

#[tokio::test(start_paused = true)]
async fn a_learner_countdown_does_not_campaign_until_it_is_promoted() {
    let peer = Arc::new(Counters::default());
    let jobs = test_registry();
    let client = cluster_client_with_configuration(
        "node1",
        learner_configuration(),
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state("node1", log, Arc::new(FakeStorage::default()), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(Node::Follower(state), jobs, config(PERIOD, HEARTBEAT_PERIOD));

    supervisor.start().await.unwrap();
    settle().await;
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    tokio::time::advance(PERIOD * 3).await;
    settle().await;
    assert!(
        matches!(&**handle.load(), Node::Follower(_)),
        "a learner must stay a follower"
    );
    assert_eq!(
        peer.votes.load(Ordering::SeqCst),
        0,
        "a learner must not send vote requests"
    );

    client
        .install_snapshot(promoted_configuration().into_inner())
        .await
        .expect("the promotion must install");
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::time::advance(PERIOD * 2).await;
    settle().await;
    assert!(
        peer.votes.load(Ordering::SeqCst) > 0,
        "a promoted voter must campaign on the next countdown"
    );

    jobs.shutdown().await;
}
