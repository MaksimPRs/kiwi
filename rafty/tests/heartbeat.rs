//! `Follower::process_heartbeat`: merging the term and recording the leader.
//!
//! The state only applies the message. Replication scheduling belongs to
//! `NodeSupervisor`; those tests live in `tests/supervisor.rs`.

mod support;

use chrono::{DateTime, Utc};
use rafty::error::NodeStateError;
use rafty::node_state::State;
use rafty::node_state::states::Follower;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::common::HeartbeatRequest;
use rstest::rstest;
use support::*;

use std::sync::Arc;

fn follower() -> State<Follower> {
    follower_state(
        "node1",
        FakeLog::without_last_change(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
    )
}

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
    let mut state = follower();
    let assigned_leader = initial_leader.map(node_id);
    if let Some(leader) = assigned_leader.clone() {
        state.set_leader(leader);
    }
    assert_eq!(state.leader_id(), assigned_leader.as_ref());

    state
        .process_heartbeat(heartbeat(new_leader, term, Default::default()))
        .unwrap();

    assert_eq!(state.leader_id(), Some(&node_id(new_leader)));
    assert_eq!(state.term(), term);
}

#[tokio::test]
async fn heartbeat_with_a_lower_term_is_rejected() {
    let mut state = follower();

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

    assert_eq!(state.leader_id(), Some(&node_id("leader")));
}

/// A heartbeat in the current term must come from the leader that term
/// installed: another sender is rejected instead of replacing it.
#[tokio::test]
async fn heartbeat_in_the_current_term_from_another_leader_is_rejected() {
    let mut state = follower();
    state
        .process_heartbeat(heartbeat("leader-a", 4, Default::default()))
        .unwrap();

    let error = state
        .process_heartbeat(heartbeat("impostor", 4, Default::default()))
        .unwrap_err();

    assert!(matches!(
        &error,
        NodeStateError::HeartbeatLeaderMismatch { leader_id, sender }
            if leader_id == &node_id("leader-a") && sender == &node_id("impostor")
    ));
    assert!(
        error.to_string().contains("does not match"),
        "unexpected error: {error}"
    );
    assert_eq!(state.leader_id(), Some(&node_id("leader-a")));
}

/// A node that took part in a term without ending up with a leader — a lost
/// election, or a step-down for a vote — rejects a heartbeat at that same term:
/// the leader it follows next must belong to a newer term.
#[tokio::test]
async fn heartbeat_in_the_current_term_without_a_known_leader_is_rejected() {
    let mut state = follower();
    state
        .process_heartbeat(heartbeat("leader-a", 2, Default::default()))
        .unwrap();
    let mut state = state
        .into_candidate()
        .into_leader()
        .into_follower_without_leader();

    let error = state
        .process_heartbeat(heartbeat("leader-b", 2, Default::default()))
        .unwrap_err();

    assert!(matches!(
        error,
        NodeStateError::HeartbeatLeaderUnknown { term: 2 }
    ));
    assert_eq!(state.leader_id(), None);
    assert_eq!(state.term(), 2);
}
