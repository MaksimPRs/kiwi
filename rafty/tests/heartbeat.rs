//! `Follower::process_heartbeat`: leader discovery, term handling and replication scheduling.

mod support;

use chrono::{DateTime, TimeDelta, Utc};
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::supervisor::NodeConfig;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::common::HeartbeatRequest;
use rstest::rstest;
use support::*;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn heartbeat(
    from: &str,
    term: u64,
    last_change: DateTime<Utc>,
) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        term,
        HeartbeatRequest {
            timestamp: Utc::now(),
            last_change,
        },
    )
}

#[rstest]
#[case::first_heartbeat_records_its_sender_as_leader(None, 1, "new-leader")]
#[case::heartbeat_from_the_known_leader_keeps_the_leader(Some("leader-a"), 2, "leader-a")]
#[case::heartbeat_advances_the_local_term(Some("leader-a"), 3, "leader-a")]
#[case::heartbeat_from_a_new_leader_replaces_the_stale_one(Some("old-leader"), 4, "new-leader")]
#[tokio::test]
async fn heartbeat_updates_on_leader_and_term(
    #[case] initial_leader: Option<&str>,
    #[case] term: u64,
    #[case] new_leader: &str,
) {
    let mut state = follower_state(
        "node1",
        FakeLog::without_last_change(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
        test_registry(),
    );
    let assigned_leader = initial_leader.map(node_id);
    if let Some(leader) = assigned_leader.clone() {
        state.set_leader(leader);
    }
    assert_eq!(state.leader_id(), assigned_leader);

    state
        .process_heartbeat(heartbeat(new_leader, term, Default::default()))
        .unwrap();

    assert_eq!(state.leader_id(), Some(node_id(new_leader)));
    assert_eq!(state.term(), term);
}

#[tokio::test]
async fn heartbeat_with_a_lower_term_is_rejected() {
    let mut state = follower_state(
        "node1",
        FakeLog::without_last_change(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
        test_registry(),
    );

    assert!(
        state
            .process_heartbeat(heartbeat("leader", 10, Default::default()))
            .is_ok()
    );
    assert!(
        state
            .process_heartbeat(heartbeat("stale-leader", 1, Default::default()))
            .is_err()
    );

    assert_eq!(state.leader_id(), Some(node_id("leader")));
}

#[rstest]
#[case::behind(Some(-5), Some(0), true)]
#[case::at_cursor(Some(0), Some(0), false)]
#[case::ahead(Some(5), Some(0), false)]
#[case::leader_has_no_cursor(None, None, false)]
#[case::fresh_follower(None, Some(0), true)]
#[tokio::test]
async fn replication_is_scheduled_only_when_the_follower_is_behind(
    #[case] local_offset_ms: Option<i64>,
    #[case] leader_offset_ms: Option<i64>,
    #[case] expected: bool,
) {
    let now = Utc::now();
    let registry = test_registry();
    let log = match local_offset_ms {
        Some(offset) => FakeLog::with_last_change(now + TimeDelta::milliseconds(offset)),
        None => FakeLog::empty(),
    };
    let mut state = follower_state(
        "node1",
        log,
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
        registry.clone(),
    );
    let leader_last_change = match leader_offset_ms {
        Some(offset) => now + TimeDelta::milliseconds(offset),
        None => Default::default(),
    };

    state
        .process_heartbeat(heartbeat("leader", 1, leader_last_change))
        .unwrap();

    for registered_and_running in [JobRegistry::is_registered, JobRegistry::is_running] {
        assert_eq!(
            registered_and_running(&registry, JobKey::LogReplication),
            expected,
            "unexpected registration for local offset {local_offset_ms:?} and leader offset {leader_offset_ms:?}"
        );
    }
}

#[tokio::test]
async fn replication_request_is_addressed_to_the_leader_node() {
    let now = Utc::now();
    let leader = Arc::new(Counters::default());
    let registry = test_registry();
    let mut state = follower_state(
        "node1",
        FakeLog::with_last_change(now),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[("leader", leader.clone(), Behavior::approve())]),
        registry,
    );

    state
        .process_heartbeat(heartbeat("leader", 1, now + Duration::from_millis(5)))
        .unwrap();
    settle().await;

    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn replication_chunk_size_is_taken_from_the_config() {
    let now = Utc::now();
    let leader = ScriptedFollower::new("leader");
    let config = Arc::new(NodeConfig {
        replication_chunk_size: 7,
        ..NodeConfig::default()
    });
    let mut state = follower_state_with_config(
        "node1",
        FakeLog::with_last_change(now),
        Arc::new(FakeStorage::default()),
        scripted_client("leader", leader.clone()),
        test_registry(),
        config,
    );

    state
        .process_heartbeat(heartbeat("leader", 1, now + Duration::from_millis(5)))
        .unwrap();
    settle().await;

    let requests = leader.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].chunk_size, 7,
        "the replication job must ask for the configured chunk size"
    );
}
