//! Role transitions own the job lifecycle: stopping stale jobs and starting the
//! jobs of the new role.

mod support;

use chrono::{DateTime, TimeDelta, Utc};
use rafty::error::{NodeStateError, SupervisorError};
use rafty::job::registry::JobKey;
use rafty::log::CommandLog;
use rafty::node_state::Node;
use rafty::supervisor::NodeConfig;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::vote::VoteRequest;
use rstest::rstest;
use support::*;

use crate::test_registry;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn supervisor(peer: &Arc<Counters>, behavior: Behavior) -> NodeHarness {
    follower_supervisor(FakeLog::empty(), &[("node2", Arc::clone(peer), behavior)])
}

/// A follower whose log lags both peers, with two hanging leaders to dial.
fn follower_with_two_leaders(first: &Arc<Counters>, second: &Arc<Counters>) -> NodeHarness {
    follower_supervisor(
        FakeLog::without_last_change(),
        &[
            ("leader-a", Arc::clone(first), Behavior::hanging()),
            ("leader-b", Arc::clone(second), Behavior::hanging()),
        ],
    )
}

/// A heartbeat that describes a log ahead of the local one.
fn lagging_heartbeat(from: &str, term: u64) -> ClusterMessage<HeartbeatRequest> {
    heartbeat_at(from, term, Utc::now() + Duration::from_millis(1))
}

/// A heartbeat carrying an explicit log cursor.
fn heartbeat_at(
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

/// A supervisor over a follower whose log is `log` and whose peers are `peers`.
///
/// The cluster client, log and supervisor come from the same wiring the server
/// would use: the state and the supervisor share one client and one log.
fn follower_supervisor(
    log: Arc<dyn CommandLog>,
    peers: &[(&str, Arc<Counters>, Behavior)],
) -> NodeHarness {
    let jobs = test_registry();
    let client = cluster_client("node1", peers);
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    harness(
        Node::Follower(state),
        jobs,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    )
}

fn leader_supervisor(peer: &Arc<Counters>) -> NodeHarness {
    let jobs = test_registry();
    let client = cluster_client("node1", &[("node2", Arc::clone(peer), Behavior::approve())]);
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let leader = state.into_candidate().into_leader();
    harness(
        Node::Leader(leader),
        jobs,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    )
}

fn vote_request(from: &str, term: u64) -> ClusterMessage<VoteRequest> {
    ClusterMessage::new(node_id(from), term, VoteRequest)
}

fn heartbeat(from: &str, term: u64) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        term,
        HeartbeatRequest {
            timestamp: Utc::now(),
            last_change: Default::default(),
        },
    )
}

#[tokio::test(start_paused = true)]
async fn start_follower_runs_the_countdown() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = supervisor(&peer, Behavior::approve());

    supervisor.start().await.unwrap();
    settle().await;

    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(!jobs.is_running(JobKey::LogReplication));

    jobs.shutdown().await;
}

/// The countdown is the only trigger for an election: when it fires, the node
/// campaigns, and a won election replaces it with the leader's heartbeats.
#[tokio::test(start_paused = true)]
async fn a_fired_countdown_starts_an_election_and_hands_over_to_the_leader() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD).await;
    settle().await;

    assert!(is_leader(&handle.load()));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert!(
        !jobs.is_running(JobKey::ElectionCountdown),
        "the countdown must not survive the transition to leader"
    );
    assert!(
        jobs.is_running(JobKey::HeartbeatPooling),
        "the leader must start heartbeats"
    );

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn step_down_stops_heartbeats_and_restarts_the_countdown() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = leader_supervisor(&peer);
    supervisor.start().await.unwrap();
    settle().await;

    assert!(jobs.is_running(JobKey::HeartbeatPooling));

    supervisor.step_down(node_id("leader-b")).await.unwrap();
    settle().await;

    assert_eq!(
        expect_follower(&supervisor.load()).leader_id(),
        Some(&node_id("leader-b"))
    );
    assert!(
        !jobs.is_running(JobKey::HeartbeatPooling),
        "the old leader must not keep sending heartbeats"
    );
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "a follower must run the election countdown"
    );

    jobs.shutdown().await;
}

/// A lost election keeps the countdown run alive instead of replacing it, so
/// the same job times the next attempt.
#[tokio::test(start_paused = true)]
async fn a_lost_countdown_election_times_another_attempt() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::reject());
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD).await;
    settle().await;

    assert!(is_follower(&handle.load()));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "a failed election must leave a countdown behind"
    );
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    tokio::time::advance(PERIOD).await;
    settle().await;

    assert_eq!(
        peer.votes.load(Ordering::SeqCst),
        2,
        "the surviving countdown run must time the next attempt"
    );

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_resets_the_countdown() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    // The first heartbeat records the leader under the transition lock. Every
    // later heartbeat repeats it, so the deadline must be re-armed by the
    // lock-free path.
    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();
    settle().await;

    tokio::time::advance(PERIOD - Duration::from_millis(10)).await;
    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();
    settle().await;

    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        peer.votes.load(Ordering::SeqCst),
        0,
        "a heartbeat must restart the countdown"
    );

    tokio::time::advance(Duration::from_millis(2)).await;
    settle().await;
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn repeated_heartbeat_does_not_rewrite_the_node() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();
    let recorded = supervisor.load();

    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();
    settle().await;

    assert!(
        Arc::ptr_eq(&recorded, &supervisor.load()),
        "a repeated heartbeat must not replace the shared node"
    );
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

/// A heartbeat validated before a competing transition must be applied to the
/// state that transition committed, not to the snapshot it was validated
/// against.
///
/// `step_down` holds the transition lock, so an inbound heartbeat can pass its
/// lock-free validation and then wait behind the transition. It must re-read the
/// node after acquiring the lock; otherwise it stores its stale snapshot and
/// silently undoes the step-down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_heartbeat_does_not_undo_step_down() {
    for _ in 0..40 {
        let peer = Arc::new(Counters::default());
        let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
        supervisor.start().await.unwrap();

        // Record leader-a at term 1. The in-flight heartbeat below asks for a
        // catch-up round, which takes the transition lock.
        supervisor
            .process_heartbeat(heartbeat("leader-a", 1))
            .await
            .unwrap();

        let in_flight = ClusterMessage::new(
            node_id("leader-a"),
            1,
            HeartbeatRequest {
                timestamp: Utc::now(),
                last_change: Utc::now(),
            },
        );

        let step_down = {
            let supervisor = Arc::clone(&supervisor);
            tokio::spawn(async move { supervisor.step_down(node_id("leader-b")).await })
        };
        let inbound = {
            let supervisor = Arc::clone(&supervisor);
            tokio::spawn(async move { supervisor.process_heartbeat(in_flight).await })
        };

        step_down.await.unwrap().unwrap();
        // If the step-down committed first, the heartbeat names a leader the
        // node no longer follows and is rejected; if the heartbeat committed
        // first, the step-down overwrites it. Either way the step-down wins.
        let _ = inbound.await.unwrap();

        assert_eq!(
            expect_follower(&handle.load()).leader_id(),
            Some(&node_id("leader-b")),
            "an in-flight heartbeat overwrote the leader chosen by step_down"
        );

        jobs.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_steps_down_a_leader_with_a_newer_term() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = leader_supervisor(&peer);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat("new-leader", 5))
        .await
        .unwrap();
    settle().await;

    let follower = expect_follower(&handle.load());
    assert_eq!(
        follower.leader_id(),
        Some(&node_id("new-leader")),
        "the leader must step down"
    );
    assert_eq!(follower.term(), 5);
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

/// A leader that steps down for a heartbeat must keep the catch-up round that
/// the same heartbeat starts: the old role's jobs have to stop before the
/// request is applied to the new follower, not after it.
#[tokio::test(start_paused = true)]
async fn a_step_down_keeps_the_catch_up_round_started_by_the_heartbeat() {
    let peer = Arc::new(Counters::default());
    let jobs = test_registry();
    let client = cluster_client("node1", &[("new-leader", peer, Behavior::hanging())]);
    let log: Arc<dyn CommandLog> = FakeLog::without_last_change();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let leader = state.into_candidate().into_leader();
    let (supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        jobs,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;

    let now = Utc::now();
    supervisor
        .process_heartbeat(ClusterMessage::new(
            node_id("new-leader"),
            5,
            HeartbeatRequest {
                timestamp: now,
                last_change: now,
            },
        ))
        .await
        .unwrap();
    settle().await;

    assert!(is_follower(&handle.load()));
    assert!(
        jobs.is_running(JobKey::LogReplication),
        "the catch-up round started while stepping down must survive the stop"
    );
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stale_heartbeat_does_not_change_the_role() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat("leader-a", 5))
        .await
        .unwrap();
    let error = supervisor
        .process_heartbeat(heartbeat("stale-leader", 1))
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SupervisorError::StaleHeartbeat {
            request_term: 1,
            local_term: 5
        }
    ));
    let follower = expect_follower(&supervisor.load());
    assert_eq!(follower.leader_id(), Some(&node_id("leader-a")));
    assert_eq!(
        follower.term(),
        5,
        "the accepted heartbeat must advance the local term"
    );

    jobs.shutdown().await;
}

/// A heartbeat in the follower's current term is only accepted from the leader
/// it already follows: another sender is rejected before anything is committed.
#[tokio::test(start_paused = true)]
async fn a_same_term_heartbeat_from_another_leader_is_rejected() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();

    let error = supervisor
        .process_heartbeat(heartbeat("leader-b", 1))
        .await
        .unwrap_err();

    assert!(matches!(
        &error,
        SupervisorError::Node(NodeStateError::HeartbeatLeaderMismatch {
            leader_id,
            sender
        }) if leader_id == &node_id("leader-a") && sender == &node_id("leader-b")
    ));
    assert_eq!(
        expect_follower(&handle.load()).leader_id(),
        Some(&node_id("leader-a")),
        "the rejected heartbeat must not replace the installed leader"
    );
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stale_heartbeat_does_not_step_a_leader_down() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD).await;
    settle().await;
    assert!(is_leader(&handle.load()));
    let term = match &*supervisor.load() {
        Node::Follower(state) => state.term(),
        Node::Candidate(state) => state.term(),
        Node::Leader(state) => state.term(),
    };
    assert_eq!(term, 1);

    let error = supervisor
        .process_heartbeat(heartbeat("leader-a", 0))
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SupervisorError::StaleHeartbeat {
            request_term: 0,
            local_term: 1
        }
    ));
    assert!(
        is_leader(&handle.load()),
        "a stale heartbeat must not force a step down"
    );
    assert!(jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

/// A repeated heartbeat repeats the follower's term and leader, so it is served
/// without the transition lock; only a lagging cursor restarts the catch-up
/// round that has already finished. The first heartbeat installs the leader and
/// starts the round its transition owns.
#[rstest]
#[case::behind(Some(-5), Some(0), true)]
#[case::at_cursor(Some(0), Some(0), false)]
#[case::ahead(Some(5), Some(0), false)]
#[case::leader_has_no_cursor(None, None, false)]
#[case::fresh_follower(None, Some(0), true)]
#[tokio::test(start_paused = true)]
async fn a_repeated_heartbeat_starts_log_replication_only_when_the_log_is_behind(
    #[case] local_offset_ms: Option<i64>,
    #[case] leader_offset_ms: Option<i64>,
    #[case] starts_round: bool,
) {
    let now = Utc::now();
    let local_cursor = local_offset_ms.map(|offset| now + TimeDelta::milliseconds(offset));
    let leader_cursor = leader_offset_ms.map_or_else(Default::default, |offset| {
        now + TimeDelta::milliseconds(offset)
    });
    let log = match local_cursor {
        Some(cursor) => FakeLog::with_last_change(cursor),
        None => FakeLog::without_last_change(),
    };
    let leader = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) =
        follower_supervisor(log, &[("leader", Arc::clone(&leader), Behavior::approve())]);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, local_cursor.unwrap_or_default()))
        .await
        .unwrap();
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;
    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, leader_cursor))
        .await
        .unwrap();

    if starts_round {
        wait_until(|| leader.log_requests.load(Ordering::SeqCst) == 2).await;
    } else {
        settle().await;
    }

    assert_eq!(
        leader.log_requests.load(Ordering::SeqCst),
        usize::from(starts_round) + 1,
        "unexpected round for local cursor {local_offset_ms:?} and leader cursor {leader_offset_ms:?}"
    );

    jobs.shutdown().await;
}

/// A commit on the locked path starts the catch-up round even when the local log
/// is already caught up: the round asks after the local cursor and stops on the
/// empty reply. That costs one rare request, and it keeps the commit free of
/// job-registry checks.
#[tokio::test(start_paused = true)]
async fn a_locked_heartbeat_starts_log_replication_even_when_caught_up() {
    let now = Utc::now();
    let leader = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = follower_supervisor(
        FakeLog::with_last_change(now),
        &[("leader", Arc::clone(&leader), Behavior::hanging())],
    );
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, now))
        .await
        .unwrap();
    wait_until(|| leader.log_requests.load(Ordering::SeqCst) == 1).await;

    assert!(jobs.is_running(JobKey::LogReplication));

    jobs.shutdown().await;
}

/// A follower heartbeat is still a message from a leader: the commit re-registers
/// the round that is in flight for the leader it follows.
#[tokio::test(start_paused = true)]
async fn a_follower_heartbeat_re_registers_the_replication_round() {
    let now = Utc::now();
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = follower_supervisor(
        FakeLog::with_last_change(now),
        &[("leader", Arc::clone(&peer), Behavior::hanging())],
    );
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, now + Duration::from_millis(2)))
        .await
        .unwrap();
    wait_until(|| peer.log_requests.load(Ordering::SeqCst) == 1).await;

    // Same leader, newer term: the stored round is replaced by one registered
    // in the current transition.
    supervisor
        .process_heartbeat(heartbeat_at("leader", 2, now + Duration::from_millis(2)))
        .await
        .unwrap();
    wait_until(|| peer.log_requests.load(Ordering::SeqCst) == 2).await;

    assert_eq!(
        peer.terms(),
        vec![1, 2],
        "the replaced round must ask with the term it was registered in"
    );
    assert!(jobs.is_running(JobKey::LogReplication));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

/// The round asks for the configured chunk size, not a hardcoded one.
#[rstest]
#[case::custom(7)]
#[case::default(1000)]
#[tokio::test(start_paused = true)]
async fn the_catch_up_round_uses_the_configured_chunk_size(#[case] chunk_size: usize) {
    let now = Utc::now();
    let leader = ScriptedFollower::new("leader");
    let config = Arc::new(NodeConfig {
        replication_chunk_size: chunk_size,
        ..NodeConfig::default()
    });
    let jobs = test_registry();
    let client = scripted_client("leader", Arc::clone(&leader));
    let log: Arc<dyn CommandLog> = FakeLog::with_last_change(now);
    let follower = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let (supervisor, jobs, _handle) = harness(Node::Follower(follower), jobs, config, client, log);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, now + Duration::from_millis(1)))
        .await
        .unwrap();
    wait_until(|| !leader.requests().is_empty()).await;

    assert_eq!(leader.requests()[0].chunk_size, chunk_size);

    jobs.shutdown().await;
}

/// A heartbeat from a new leader must replace the catch-up round that was
/// started for the previous one: the job is bound to the leader it dials, so the
/// new round asks the new leader even when its cursor does not put the follower
/// behind.
#[rstest]
#[case::lagging(Some(1))]
#[case::caught_up(None)]
#[tokio::test(start_paused = true)]
async fn a_new_leader_replaces_the_in_flight_replication_round(
    #[case] current_offset_ms: Option<i64>,
) {
    let now = Utc::now();
    let current_cursor = current_offset_ms.map_or_else(Default::default, |offset| {
        now + TimeDelta::milliseconds(offset)
    });
    let previous = Arc::new(Counters::default());
    let current = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = follower_with_two_leaders(&previous, &current);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(lagging_heartbeat("leader-a", 1))
        .await
        .unwrap();
    wait_until(|| previous.log_requests.load(Ordering::SeqCst) == 1).await;

    supervisor
        .process_heartbeat(heartbeat_at("leader-b", 2, current_cursor))
        .await
        .unwrap();
    wait_until(|| current.log_requests.load(Ordering::SeqCst) == 1).await;

    assert_eq!(
        previous.log_requests.load(Ordering::SeqCst),
        1,
        "the round bound to the previous leader must not be retried"
    );
    assert!(jobs.is_running(JobKey::LogReplication));

    jobs.shutdown().await;
}

/// `step_down` re-registers the catch-up round when it changes the leader.
#[tokio::test(start_paused = true)]
async fn step_down_retargets_the_catch_up_round() {
    let previous = Arc::new(Counters::default());
    let current = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = follower_with_two_leaders(&previous, &current);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(lagging_heartbeat("leader-a", 1))
        .await
        .unwrap();
    wait_until(|| previous.log_requests.load(Ordering::SeqCst) == 1).await;

    supervisor.step_down(node_id("leader-b")).await.unwrap();
    wait_until(|| current.log_requests.load(Ordering::SeqCst) == 1).await;

    assert_eq!(
        expect_follower(&handle.load()).leader_id(),
        Some(&node_id("leader-b"))
    );
    assert!(jobs.is_running(JobKey::LogReplication));

    jobs.shutdown().await;
}

/// A vote request that arrives while an election is in flight must wait for the
/// transition instead of advancing the term under the candidate. It is answered
/// against the role the election installed: the winning candidate has become a
/// leader, and that leader steps down for the higher term before granting.
#[tokio::test(start_paused = true)]
async fn vote_during_an_election_waits_and_steps_the_winner_down() {
    const PEER_DELAY: Duration = Duration::from_millis(10);

    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::delayed(PEER_DELAY));
    supervisor.start().await.unwrap();
    settle().await;

    // The countdown fires and the election starts; the delayed peer keeps the
    // election in flight, holding the transition lock.
    tokio::time::advance(PERIOD).await;
    wait_until(|| peer.votes.load(Ordering::SeqCst) == 1).await;

    let vote = {
        let supervisor = Arc::clone(&supervisor);
        tokio::spawn(async move { supervisor.process_vote(vote_request("node2", 2)).await })
    };
    settle().await;

    assert!(
        !vote.is_finished(),
        "a vote must wait for the election instead of advancing the term under it"
    );

    tokio::time::advance(PEER_DELAY).await;
    settle().await;

    let response = vote
        .await
        .expect("vote task panicked")
        .expect("the vote is granted once the winner steps down");
    assert!(response.payload.voted);
    assert_eq!(response.metadata.term, 2);

    let node = handle.load();
    let follower = expect_follower(&node);
    assert_eq!(follower.term(), 2);
    assert_eq!(
        follower.leader_id(),
        None,
        "the stepped-down leader was not following anyone yet"
    );
    assert!(
        !jobs.is_running(JobKey::HeartbeatPooling),
        "the stepped-down leader must stop sending heartbeats"
    );
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "the follower must keep an election timer"
    );
}
