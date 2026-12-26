//! State machine, term and election behavior of [`rafty::node_state`].

mod support;

use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{NodeStateError, State, states::Follower};
use rafty::storage::InMemoryStorage;
use rafty::transport::model::command::Command;
use rafty::transport::model::vote::VoteRequest;
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
use support::*;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn plain_follower() -> State<Follower> {
    follower_state(
        "node1",
        FakeLog::empty(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[]),
    )
}

fn follower_with_peers(peers: &[(&str, Arc<Counters>, Behavior)]) -> State<Follower> {
    follower_state(
        "node1",
        FakeLog::empty(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", peers),
    )
}

/// A follower that knows `candidates` as peers, which `vote` requires before granting a vote.
fn follower_with_candidates(candidates: &[&str]) -> State<Follower> {
    let peers: Vec<(&str, Arc<Counters>, Behavior)> = candidates
        .iter()
        .map(|&id| (id, Arc::new(Counters::default()), Behavior::approve()))
        .collect();
    follower_with_peers(&peers)
}

#[tokio::test]
async fn transitions_preserve_node_id_and_share_the_term() {
    let follower = follower_with_candidates(&["peer"]);
    let candidate = follower.clone().into_candidate();

    assert_eq!(candidate.node_id(), follower.node_id());
    assert_eq!(candidate.term(), follower.term());

    // The term lives behind a shared pointer: bumping it through one handle is visible
    // through every other handle derived from the same node.
    let _ = follower.process_vote(vote_request("peer", Term::new(7)));
    assert_eq!(candidate.term().get(), 7);

    let leader = candidate.into_leader();
    assert_eq!(leader.node_id(), follower.node_id());
    assert_eq!(leader.term().get(), 7);
}

#[tokio::test]
async fn candidate_and_leader_can_step_down_to_a_known_leader() {
    let candidate = plain_follower().into_candidate();
    let follower = candidate.clone().into_follower(node_id("leader-a"));
    assert_eq!(follower.leader_id(), Some(&node_id("leader-a")));

    let leader = candidate.into_leader().into_follower(node_id("leader-b"));
    assert_eq!(leader.leader_id(), Some(&node_id("leader-b")));
}

#[tokio::test]
async fn vote_from_higher_term_is_granted_and_advances_the_term() {
    let state = follower_with_candidates(&["peer"]);

    let response = state
        .process_vote(vote_request("peer", Term::new(5)))
        .unwrap();

    assert!(response.payload.voted);
    assert_eq!(state.term().get(), 5);
    assert_eq!(response.metadata.term.get(), 5);
    assert_eq!(response.metadata.node_id, node_id("node1"));
}

#[rustfmt::skip]
#[tokio::test]
async fn second_vote_in_the_same_term_is_denied() {
    let state = follower_with_candidates(&["peer-a", "peer-b"]);

    assert!(state.process_vote(vote_request("peer-a", Term::new(5))).unwrap().payload.voted);
    assert!(!state.process_vote(vote_request("peer-b", Term::new(5))).unwrap().payload.voted);
    assert_eq!(state.term().get(), 5);
}

#[tokio::test]
async fn vote_from_lower_term_is_denied() {
    let state = follower_with_candidates(&["peer"]);
    let _ = state.process_vote(vote_request("peer", Term::new(10)));

    let response = state
        .process_vote(vote_request("peer", Term::new(3)))
        .unwrap();

    assert!(!response.payload.voted);
    assert_eq!(state.term().get(), 10);
}

#[tokio::test]
async fn vote_response_reports_the_responders_term() {
    let state = follower_with_candidates(&["peer"]);
    let _ = state.process_vote(vote_request("peer", Term::new(10)));

    let response = state
        .process_vote(vote_request("peer", Term::new(3)))
        .unwrap();

    assert!(!response.payload.voted);
    assert_eq!(
        response.metadata.term.get(),
        10,
        "a stale candidate must learn the current term"
    );
}

#[tokio::test]
async fn vote_from_an_unknown_candidate_is_rejected() {
    let state = plain_follower();

    let error = state
        .process_vote(vote_request("whoever", Term::new(1)))
        .unwrap_err();

    assert!(matches!(
        &error,
        NodeStateError::UnknownCandidate { candidate_id }
            if candidate_id == &node_id("whoever")
    ));
    assert!(
        error.to_string().contains("whoever"),
        "unexpected message: {error}"
    );
    assert_eq!(
        state.term().get(),
        0,
        "an unknown candidate must not advance the term"
    );
}

#[tokio::test]
async fn candidate_vote_uses_the_same_term_bookkeeping() {
    let candidate = follower_with_candidates(&["candidate2"]).into_candidate();

    assert!(
        candidate
            .process_vote(vote_request("candidate2", Term::new(2)))
            .unwrap()
            .payload
            .voted
    );
    assert!(
        !candidate
            .process_vote(vote_request("candidate2", Term::new(2)))
            .unwrap()
            .payload
            .voted
    );
    assert_eq!(candidate.term().get(), 2);
}

#[tokio::test]
async fn term_starts_at_zero() {
    assert_eq!(plain_follower().term().get(), 0);
}

#[tokio::test]
async fn election_is_won_when_peers_approve() {
    let approvals = Arc::new(Counters::default());
    let state = follower_with_peers(&[("node2", approvals.clone(), Behavior::approve())]);
    let candidate = state.into_candidate();

    let leader = candidate
        .start_election()
        .await
        .expect("election should succeed");

    assert_eq!(
        leader.term().get(),
        1,
        "an election must bump the term exactly once"
    );
    assert_eq!(approvals.votes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn election_is_lost_when_peers_reject() {
    let rejections = Arc::new(Counters::default());
    let state = follower_with_peers(&[("node2", rejections.clone(), Behavior::reject())]);
    let candidate = state.into_candidate();

    let result = candidate.start_election().await;

    assert!(
        result.is_err(),
        "a candidate with no yes-votes must not become leader"
    );
}

/// A candidate that is still waiting for vote replies must drop the ones that
/// belong to the term it campaigned in once it observes a higher term.
#[tokio::test(start_paused = true)]
async fn vote_responses_from_a_superseded_term_are_ignored() {
    const PEER_DELAY: Duration = Duration::from_millis(10);

    let peer = Arc::new(Counters::default());
    let state = follower_with_peers(&[("node2", peer.clone(), Behavior::delayed(PEER_DELAY))]);
    let candidate = state.into_candidate();
    // Shares the term and the cluster client with the candidate being elected.
    let probe = candidate.clone();

    let election = tokio::spawn(async move { candidate.start_election().await });

    // The yes-vote for term 1 is on its way back when a vote request for a
    // higher term reaches this node and advances the shared term.
    wait_until(|| peer.votes.load(Ordering::SeqCst) == 1).await;
    let higher = probe
        .process_vote(vote_request("node2", Term::new(2)))
        .unwrap();
    assert!(higher.payload.voted);
    assert_eq!(higher.metadata.term.get(), 2);

    tokio::time::advance(PEER_DELAY).await;
    settle().await;

    assert_eq!(
        peer.terms(),
        vec![Term::new(1)],
        "the pending reply was cast for the term the candidate campaigned in"
    );
    assert!(
        election.is_finished(),
        "the stale reply must be consumed, not waited out"
    );

    let follower = election
        .await
        .expect("election task panicked")
        .expect_err("a vote for the superseded term must not elect a leader");
    assert_eq!(
        follower.term().get(),
        2,
        "the node keeps the higher term it observed"
    );
    assert_eq!(
        follower.leader_id(),
        None,
        "the lost election leaves the node without a leader"
    );
}

/// A quorum counted in the campaign's term must not install a leader once the
/// node has adopted a higher term, even if the replies arrived first.
#[tokio::test]
async fn a_superseded_quorum_does_not_elect_a_leader() {
    let relay = VoteRelay::new("node2");
    let state = follower_state(
        "node1",
        FakeLog::empty(),
        Arc::new(FakeStorage::default()),
        vote_relay_client("node1", relay.clone()),
    );
    let candidate = state.into_candidate();
    // Shares the term and the cluster client with the candidate being elected.
    let probe = candidate.clone();

    let election = tokio::spawn(async move { candidate.start_election().await });

    // The yes-vote has already been counted when the vote request for a higher
    // term reaches this node, so the win belongs to a term the node left.
    relay.wait_until_asked().await;
    let higher = probe
        .process_vote(vote_request("node2", Term::new(2)))
        .unwrap();
    assert!(higher.payload.voted);

    let follower = election
        .await
        .expect("election task panicked")
        .expect_err("a quorum gathered in term 1 must not elect a leader in term 2");
    assert_eq!(
        follower.term().get(),
        2,
        "the node keeps the higher term it observed"
    );
    assert_eq!(
        follower.leader_id(),
        None,
        "the stale win must not install a leader"
    );
    assert_eq!(
        relay.counters.terms(),
        vec![Term::new(1)],
        "the counted vote was cast for the campaign's term"
    );
}

#[tokio::test(start_paused = true)]
async fn a_higher_term_during_the_election_noop_discards_the_win() {
    const PEER_DELAY: Duration = Duration::from_millis(10);

    let peer = Arc::new(Counters::default());
    let log = Arc::new(InMemoryCommandLog::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::delayed(PEER_DELAY))],
    );
    let state = follower_state(
        "node1",
        log.clone(),
        Arc::new(InMemoryStorage::default()),
        client,
    );
    let candidate = state.into_candidate();
    let probe = candidate.clone();
    let election = tokio::spawn(async move { candidate.start_election().await });

    wait_until(|| peer.votes.load(Ordering::SeqCst) == 1).await;
    tokio::time::advance(PEER_DELAY).await;
    settle().await;
    wait_until(|| peer.appends.load(Ordering::SeqCst) == 1).await;
    assert_eq!(log.last_index(), LogIndex::new(1));
    assert_eq!(
        log.entry(LogIndex::new(1)).unwrap().command,
        Command::Noop,
        "the no-op is appended before its replication response arrives"
    );
    assert_eq!(log.commit_index(), LogIndex::default());

    let higher = probe
        .process_vote(ClusterMessage::new(
            node_id("node2"),
            Term::new(2),
            VoteRequest {
                last_index: LogIndex::new(1),
                last_term: Term::new(1),
            },
        ))
        .unwrap();
    assert!(higher.payload.voted);
    assert_eq!(probe.term(), Term::new(2));

    tokio::time::advance(PEER_DELAY).await;
    settle().await;

    let follower = election
        .await
        .expect("election task panicked")
        .expect_err("a term change must fence the no-op commit and discard the win");
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), None);
    assert_eq!(log.last_index(), LogIndex::new(1));
    assert_eq!(log.commit_index(), LogIndex::default());
    assert_eq!(log.last_applied(), LogIndex::default());
}

#[tokio::test]
async fn election_is_lost_when_no_peer_can_be_reached() {
    let unreachable = Arc::new(Counters::default());
    let state = follower_with_peers(&[("node2", unreachable, Behavior::hanging())]);
    let candidate = state.into_candidate();

    let follower = candidate
        .start_election()
        .await
        .expect_err("an unreachable peer cannot form a quorum");

    assert_eq!(follower.term().get(), 1);
    assert_eq!(
        follower.leader_id(),
        None,
        "after a failed election the node must not claim a leader"
    );
}

#[tokio::test(start_paused = true)]
async fn election_times_out_when_peers_do_not_answer() {
    let unreachable = Arc::new(Counters::default());
    let state = follower_with_peers(&[("node2", unreachable, Behavior::hanging())]);
    let candidate = state.into_candidate();

    let election = tokio::spawn(async move { candidate.start_election().await });
    settle().await;
    tokio::time::advance(Duration::from_millis(501)).await;

    let result = election.await.expect("election task panicked");
    assert!(
        result.is_err(),
        "a hung peer must not keep the candidate waiting forever"
    );
}

#[tokio::test]
// FIXME [RAFTY-7] Term overflow
#[ignore = "known bug: AtomicU64::fetch_add wraps, so a term at u64::MAX becomes 0"]
async fn term_does_not_wrap_around() {
    let state = follower_with_candidates(&["peer"]);
    let _ = state.process_vote(vote_request("peer", Term::new(u64::MAX)));
    let observer = state.clone();
    let candidate = state.into_candidate();

    let _ = candidate.start_election().await;

    assert_eq!(
        observer.term().get(),
        u64::MAX,
        "terms must saturate instead of wrapping to zero"
    );
}
