//! `Follower::process_heartbeat`: merging the term and recording the leader.
//!
//! The state only applies the message. Replication scheduling belongs to
//! `NodeSupervisor`; those tests live in `tests/supervisor.rs`.

mod support;

use rafty::node_state::State;
use rafty::node_state::states::Follower;
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
use rstest::rstest;
use support::*;

use std::sync::Arc;

fn follower() -> State<Follower> {
    follower_state(
        "node1",
        FakeLog::empty(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
    )
}

fn heartbeat(from: &str, term: Term) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        term,
        HeartbeatRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
            commit_index: LogIndex::default(),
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
        .process_heartbeat(heartbeat(new_leader, Term::new(term)))
        .unwrap();

    assert_eq!(state.leader_id(), Some(&node_id(new_leader)));
    assert_eq!(state.term().get(), term);
}

#[tokio::test]
async fn heartbeat_with_a_lower_term_is_rejected() {
    let mut state = follower();

    assert!(
        state
            .process_heartbeat(heartbeat("leader", Term::new(10)))
            .is_ok()
    );
    assert!(
        state
            .process_heartbeat(heartbeat("stale-leader", Term::new(1)))
            .is_err()
    );

    assert_eq!(state.leader_id(), Some(&node_id("leader")));
}

/// A non-stale heartbeat in the current term records its sender as the leader,
/// even when another leader was recorded for that term.
#[tokio::test]
async fn heartbeat_in_the_current_term_replaces_the_recorded_leader() {
    let mut state = follower();
    state
        .process_heartbeat(heartbeat("leader-a", Term::new(4)))
        .unwrap();

    state
        .process_heartbeat(heartbeat("leader-b", Term::new(4)))
        .unwrap();

    assert_eq!(state.leader_id(), Some(&node_id("leader-b")));
    assert_eq!(state.term().get(), 4);
}

/// A node that took part in a term without ending up with a leader — a lost
/// election, or a step-down for a vote — accepts the winner's heartbeat at that
/// same term and records it as the leader.
#[tokio::test]
async fn heartbeat_in_the_current_term_records_the_leader_when_none_is_known() {
    let mut state = follower();
    state
        .process_heartbeat(heartbeat("leader-a", Term::new(2)))
        .unwrap();
    let mut state = state
        .into_candidate()
        .into_leader()
        .into_follower_without_leader();

    state
        .process_heartbeat(heartbeat("leader-b", Term::new(2)))
        .unwrap();

    assert_eq!(state.leader_id(), Some(&node_id("leader-b")));
    assert_eq!(state.term().get(), 2);
}
