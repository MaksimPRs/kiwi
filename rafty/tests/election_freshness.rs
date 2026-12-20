//! Election log-freshness checks and the vote request built from the log.

mod support;

use chrono::Utc;
use rafty::log::{CommandLog, InMemoryCommandLog, LogSnapshot};
use rafty::node_state::State;
use rafty::node_state::states::Follower;
use rafty::storage::InMemoryStorage;
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::vote::VoteRequest;
use rafty::transport::model::{ClusterMessage, Key, LogIndex, Term};
use std::sync::Arc;
use support::*;

fn set(value: i64) -> Command {
    Command::Set(Key::new("k"), Payload::Integer(value), Utc::now())
}

fn index(value: u64) -> LogIndex {
    LogIndex::new(value)
}

fn term(value: u64) -> Term {
    Term::new(value)
}

fn voter(terms: &[u64]) -> State<Follower> {
    let log = Arc::new(InMemoryCommandLog::default());
    for (position, &term_value) in terms.iter().enumerate() {
        log.append(term(term_value), set(position as i64)).unwrap();
    }
    follower_state(
        "node1",
        log,
        Arc::new(InMemoryStorage::default()),
        cluster_client(
            "node1",
            &[(
                "candidate",
                Arc::new(Counters::default()),
                Behavior::approve(),
            )],
        ),
    )
}

fn vote(terms: &[u64], request_term: u64, last_index: u64, last_term: u64) -> bool {
    voter(terms)
        .process_vote(ClusterMessage::new(
            node_id("candidate"),
            term(request_term),
            VoteRequest {
                last_index: index(last_index),
                last_term: term(last_term),
            },
        ))
        .unwrap()
        .payload
        .voted
}

fn vote_with_log(
    log: Arc<InMemoryCommandLog>,
    request_term: u64,
    last_index: u64,
    last_term: u64,
) -> bool {
    follower_state(
        "node1",
        log,
        Arc::new(InMemoryStorage::default()),
        cluster_client(
            "node1",
            &[(
                "candidate",
                Arc::new(Counters::default()),
                Behavior::approve(),
            )],
        ),
    )
    .process_vote(ClusterMessage::new(
        node_id("candidate"),
        term(request_term),
        VoteRequest {
            last_index: index(last_index),
            last_term: term(last_term),
        },
    ))
    .unwrap()
    .payload
    .voted
}

#[test]
fn a_candidate_with_a_shorter_or_older_log_is_denied_votes() {
    // The voter's log is (index 2, term 2).
    assert!(
        !vote(&[1, 2], 1, 1, 1),
        "a candidate whose last term is older must be denied"
    );
    assert!(
        !vote(&[1, 2], 1, 1, 2),
        "a candidate with an equal last term but a shorter log must be denied"
    );
    assert!(
        !vote(&[1, 2], 1, 0, 0),
        "a new or restarted candidate with an empty log must be denied"
    );
}

#[test]
fn an_up_to_date_candidate_is_granted_a_vote() {
    assert!(
        vote(&[1, 2], 1, 2, 2),
        "a candidate with the same log must be granted a vote"
    );
    assert!(
        vote(&[1, 2], 1, 3, 2),
        "a candidate with a longer log at the same term must be granted a vote"
    );
    assert!(
        vote(&[1, 2], 1, 1, 3),
        "a candidate with a newer last term must be granted a vote even if shorter"
    );
}

#[tokio::test]
async fn a_candidate_builds_its_vote_request_from_the_log_entries() {
    let log = Arc::new(InMemoryCommandLog::default());
    log.append(term(1), set(1)).unwrap();
    log.append(term(3), set(2)).unwrap();
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let state = follower_state("node1", log, Arc::new(InMemoryStorage::default()), client);

    state.into_candidate().start_election().await.unwrap();

    let requests = peer.vote_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].last_index, index(2));
    assert_eq!(requests[0].last_term, term(3));
}

#[tokio::test]
async fn a_candidate_with_no_entries_reports_its_snapshot_boundary() {
    let log = Arc::new(InMemoryCommandLog::default());
    for position in 1..=3 {
        log.append(term(2), set(position)).unwrap();
    }
    log.advance_commit(index(3)).unwrap();
    log.advance_applied(index(3)).unwrap();
    log.compact(LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![1, 2, 3].into(),
    })
    .unwrap();
    assert_eq!(log.retained_len(), 0);

    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let state = follower_state("node1", log, Arc::new(InMemoryStorage::default()), client);

    state.into_candidate().start_election().await.unwrap();

    let requests = peer.vote_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].last_index, index(3));
    assert_eq!(requests[0].last_term, term(2));
}

#[test]
fn a_voter_with_a_compacted_log_compares_against_its_snapshot_boundary() {
    let log = Arc::new(InMemoryCommandLog::default());
    for position in 1..=3 {
        log.append(term(2), set(position)).unwrap();
    }
    log.advance_commit(index(3)).unwrap();
    log.advance_applied(index(3)).unwrap();
    log.compact(LogSnapshot {
        last_included_index: index(3),
        last_included_term: term(2),
        data: vec![1, 2, 3].into(),
    })
    .unwrap();
    assert_eq!(
        log.retained_len(),
        0,
        "the voter keeps only its snapshot boundary"
    );

    assert!(
        !vote_with_log(Arc::clone(&log), 1, 2, 2),
        "a candidate shorter than the voter's snapshot boundary must be denied"
    );
    assert!(
        vote_with_log(Arc::clone(&log), 1, 3, 2),
        "a candidate at the snapshot boundary is as up to date as the voter"
    );
    assert!(
        vote_with_log(Arc::clone(&log), 1, 1, 3),
        "a candidate with a newer last term is granted a vote even if shorter"
    );
}
