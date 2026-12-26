//! Role transitions own the job lifecycle: stopping stale jobs and starting the
//! jobs of the new role.

mod support;

use chrono::Utc;
use rafty::job::registry::JobKey;
use rafty::log::{CommandLog, LogEntry};
use rafty::node_state::Node;
use rafty::storage::Storage;
use rafty::supervisor::{NodeConfig, SupervisorError, Transition};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::log::{AppendEntriesRequest, LogReplicationRequest};
use rafty::transport::model::vote::VoteRequest;
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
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
        FakeLog::empty(),
        &[
            ("leader-a", Arc::clone(first), Behavior::hanging()),
            ("leader-b", Arc::clone(second), Behavior::hanging()),
        ],
    )
}

/// A heartbeat that describes a log ahead of the local one.
fn lagging_heartbeat(from: &str, term: u64) -> ClusterMessage<HeartbeatRequest> {
    heartbeat_at(from, term, 1, 1, 0)
}

/// A heartbeat carrying an explicit log position and commit index.
fn heartbeat_at(
    from: &str,
    term: u64,
    last_index: u64,
    last_term: u64,
    commit_index: u64,
) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        Term::new(term),
        HeartbeatRequest {
            last_index: LogIndex::new(last_index),
            last_term: Term::new(last_term),
            commit_index: LogIndex::new(commit_index),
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

fn heartbeat(from: &str, term: u64) -> ClusterMessage<HeartbeatRequest> {
    heartbeat_at(from, term, 0, 0, 0)
}

#[tokio::test(start_paused = true)]
async fn the_transition_lock_serializes_supervisor_writes() {
    let jobs = test_registry();
    let client = cluster_client("node1", &[]);
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let transition = Arc::new(tokio::sync::Mutex::new(Transition));
    let (supervisor, jobs, _handle) = harness_with_transition(
        Node::Follower(state),
        jobs,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
        Arc::clone(&transition),
    );

    let guard = transition.lock().await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            supervisor.step_down(node_id("leader"))
        )
        .await
        .is_err(),
        "a supervisor write must wait for the transition lock"
    );
    assert_eq!(expect_follower(&supervisor.load()).leader_id(), None);

    drop(guard);
    supervisor.step_down(node_id("leader")).await.unwrap();
    assert_eq!(
        expect_follower(&supervisor.load()).leader_id(),
        Some(&node_id("leader"))
    );
    jobs.shutdown().await;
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

/// A heartbeat validated before a competing higher-term transition must not
/// overwrite the state that transition committed.
///
/// The newer heartbeat holds the transition lock, so an inbound heartbeat can
/// pass its lock-free validation at the old term and then wait behind the
/// transition. Once the newer term and leader are installed, the stale
/// heartbeat must be rejected against the committed state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_stale_heartbeat_does_not_overwrite_a_newer_term_leader() {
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

        let in_flight = heartbeat_at("leader-a", 1, 1, 1, 0);

        let newer = {
            let supervisor = Arc::clone(&supervisor);
            tokio::spawn(async move {
                supervisor
                    .process_heartbeat(heartbeat_at("leader-b", 2, 0, 0, 0))
                    .await
            })
        };
        let inbound = {
            let supervisor = Arc::clone(&supervisor);
            tokio::spawn(async move { supervisor.process_heartbeat(in_flight).await })
        };

        newer.await.unwrap().unwrap();
        // If the higher-term heartbeat committed first, the old-term heartbeat
        // is stale and rejected; if the old heartbeat committed first, the
        // higher-term heartbeat replaces it. Either way the newer leader wins.
        let _ = inbound.await.unwrap();

        let follower = expect_follower(&handle.load());
        assert_eq!(follower.term().get(), 2);
        assert_eq!(follower.leader_id(), Some(&node_id("leader-b")));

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
    assert_eq!(follower.term().get(), 5);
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
    let log: Arc<dyn CommandLog> = FakeLog::empty();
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

    supervisor
        .process_heartbeat(heartbeat_at("new-leader", 5, 0, 0, 0))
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
            request_term,
            local_term,
        } if request_term.get() == 1 && local_term.get() == 5
    ));
    let follower = expect_follower(&supervisor.load());
    assert_eq!(follower.leader_id(), Some(&node_id("leader-a")));
    assert_eq!(
        follower.term().get(),
        5,
        "the accepted heartbeat must advance the local term"
    );

    jobs.shutdown().await;
}

/// A non-stale heartbeat in the follower's current term records its sender as
/// the leader, replacing a leader recorded for that same term.
#[tokio::test(start_paused = true)]
async fn a_same_term_heartbeat_replaces_the_recorded_leader() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat("leader-a", 1))
        .await
        .unwrap();

    supervisor
        .process_heartbeat(heartbeat("leader-b", 1))
        .await
        .unwrap();

    assert_eq!(
        expect_follower(&handle.load()).leader_id(),
        Some(&node_id("leader-b")),
        "a non-stale same-term heartbeat replaces the recorded leader"
    );
    assert_eq!(expect_follower(&handle.load()).term().get(), 1);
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
    assert_eq!(term.get(), 1);

    let error = supervisor
        .process_heartbeat(heartbeat("leader-a", 0))
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SupervisorError::StaleHeartbeat {
            request_term,
            local_term,
        } if request_term.get() == 0 && local_term.get() == 1
    ));
    assert!(
        is_leader(&handle.load()),
        "a stale heartbeat must not force a step down"
    );
    assert!(jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

/// A repeated heartbeat with the same term, leader, and matching log position
/// changes nothing in the shared node, so it is served without the transition
/// lock and does not restart the catch-up round.
#[tokio::test(start_paused = true)]
async fn a_repeated_matching_heartbeat_does_not_restart_catch_up() {
    let leader = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = follower_supervisor(
        FakeLog::empty(),
        &[("leader", Arc::clone(&leader), Behavior::approve())],
    );
    supervisor.start().await.unwrap();
    settle().await;

    // The first heartbeat installs term and leader and starts the catch-up round.
    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 0, 0, 0))
        .await
        .unwrap();
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;
    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 0, 0, 0))
        .await
        .unwrap();
    settle().await;

    assert_eq!(
        leader.log_requests.load(Ordering::SeqCst),
        1,
        "a matching steady-state heartbeat must not restart catch-up"
    );

    jobs.shutdown().await;
}

/// A heartbeat whose log position differs leaves commit alone and starts the
/// catch-up round again once the previous round has finished.
#[tokio::test(start_paused = true)]
async fn a_lagging_heartbeat_starts_catch_up_when_the_log_differs() {
    let leader = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) = follower_supervisor(
        FakeLog::empty(),
        &[("leader", Arc::clone(&leader), Behavior::approve())],
    );
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 0, 0, 0))
        .await
        .unwrap();
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;
    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 1, 1, 0))
        .await
        .unwrap();
    wait_until(|| leader.log_requests.load(Ordering::SeqCst) == 2).await;

    assert!(jobs.is_running(JobKey::ElectionCountdown));
    jobs.shutdown().await;
}

/// A heartbeat whose log position matches advances the follower's commit index
/// to the leader's commit and applies the committed prefix.
#[tokio::test(start_paused = true)]
async fn a_matching_heartbeat_advances_commit_and_applies() {
    let log = FakeLog::empty();
    log.append_entry(
        Term::new(1),
        Command::Set(key("greeting"), Payload::String("hello".into()), Utc::now()),
    );
    let storage = Arc::new(FakeStorage::default());
    let leader = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("leader", Arc::clone(&leader), Behavior::approve())],
    );
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, _handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log.clone(),
    );
    supervisor.start().await.unwrap();
    settle().await;

    assert_eq!(log.commit_index().as_u64(), 0);
    assert_eq!(log.last_applied().as_u64(), 0);

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 1, 1, 1))
        .await
        .unwrap();

    assert_eq!(log.commit_index().as_u64(), 1);
    assert_eq!(log.last_applied().as_u64(), 1);
    assert_eq!(storage.apply_count(), 1);
    assert_eq!(
        storage.get(key("greeting")).unwrap(),
        Some(Payload::String("hello".into()))
    );

    jobs.shutdown().await;
}

/// A leader heartbeat that carries a newer term replaces a catch-up round that
/// is still in flight for the same leader.
#[tokio::test(start_paused = true)]
async fn a_follower_heartbeat_re_registers_the_replication_round() {
    let log = FakeLog::empty();
    log.append_entry(Term::new(1), Command::Delete(key("k"), Utc::now()));
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, _handle) =
        follower_supervisor(log, &[("leader", Arc::clone(&peer), Behavior::hanging())]);
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(heartbeat_at("leader", 1, 1, 1, 0))
        .await
        .unwrap();
    wait_until(|| peer.log_requests.load(Ordering::SeqCst) == 1).await;

    // Same leader, newer term: the stored round is replaced by one registered
    // in the current transition.
    supervisor
        .process_heartbeat(heartbeat_at("leader", 2, 1, 1, 0))
        .await
        .unwrap();
    wait_until(|| peer.log_requests.load(Ordering::SeqCst) == 2).await;

    assert_eq!(
        peer.terms(),
        vec![Term::new(1), Term::new(2)],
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
    let leader = ScriptedFollower::new("leader");
    let config = Arc::new(NodeConfig {
        replication_chunk_size: chunk_size,
        ..NodeConfig::default()
    });
    let jobs = test_registry();
    let client = scripted_client("leader", Arc::clone(&leader));
    let log: Arc<dyn CommandLog> = FakeLog::empty();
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
        .process_heartbeat(heartbeat_at("leader", 1, 1, 1, 0))
        .await
        .unwrap();
    wait_until(|| !leader.requests().is_empty()).await;

    assert_eq!(leader.requests()[0].chunk_size, chunk_size);

    jobs.shutdown().await;
}

/// A heartbeat from a new leader must replace the catch-up round that was
/// started for the previous one: the job is bound to the leader it dials, so the
/// new round asks the new leader even when its heartbeat matches the local log.
#[rstest]
#[case::matching(0)]
#[case::lagging(1)]
#[tokio::test(start_paused = true)]
async fn a_new_leader_replaces_the_in_flight_replication_round(#[case] leader_last_index: u64) {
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
        .process_heartbeat(heartbeat_at("leader-b", 2, leader_last_index, 1, 0))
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
        tokio::spawn(async move {
            supervisor
                .process_vote(ClusterMessage::new(
                    node_id("node2"),
                    Term::new(2),
                    VoteRequest {
                        last_index: LogIndex::new(1),
                        last_term: Term::new(1),
                    },
                ))
                .await
        })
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
    assert_eq!(response.metadata.term.get(), 2);

    let node = handle.load();
    let follower = expect_follower(&node);
    assert_eq!(follower.term().get(), 2);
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

fn candidate_supervisor() -> NodeHarness {
    let jobs = test_registry();
    let client = cluster_client(
        "node1",
        &[("node2", Arc::new(Counters::default()), Behavior::approve())],
    );
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    state
        .process_vote(ClusterMessage::new(
            node_id("node2"),
            Term::new(1),
            VoteRequest {
                last_index: LogIndex::default(),
                last_term: Term::default(),
            },
        ))
        .unwrap();
    let candidate = state.into_candidate();
    assert_eq!(candidate.term().get(), 1);
    harness(
        Node::Candidate(candidate),
        jobs,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    )
}

#[rstest]
#[case::same_term(1)]
#[case::higher_term(2)]
#[tokio::test]
async fn a_heartbeat_steps_a_candidate_down(#[case] heartbeat_term: u64) {
    let (supervisor, jobs, handle) = candidate_supervisor();

    supervisor
        .process_heartbeat(heartbeat_at("leader", heartbeat_term, 0, 0, 0))
        .await
        .unwrap();

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term().get(), heartbeat_term);
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

#[rstest]
#[case::same_term(1)]
#[case::higher_term(2)]
#[tokio::test]
async fn an_append_entries_push_steps_a_candidate_down(#[case] request_term: u64) {
    let (supervisor, jobs, handle) = candidate_supervisor();

    let response = supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(request_term),
            AppendEntriesRequest {
                prev_index: LogIndex::default(),
                prev_term: Term::default(),
                entries: vec![LogEntry {
                    index: LogIndex::new(1),
                    term: Term::new(request_term),
                    command: Command::Set(
                        key("greeting"),
                        Payload::String("hello".into()),
                        Utc::now(),
                    ),
                }],
                leader_commit: LogIndex::new(1),
            },
        ))
        .await;

    assert!(response.payload.success);
    assert_eq!(response.metadata.term.get(), request_term);
    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term().get(), request_term);
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

#[rstest]
#[case::same_term(1, false)]
#[case::higher_term(2, true)]
#[tokio::test]
async fn a_candidate_does_not_serve_log_requests_and_steps_down_on_a_higher_term(
    #[case] request_term: u64,
    #[case] steps_down: bool,
) {
    let (supervisor, jobs, handle) = candidate_supervisor();

    let response = supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(request_term),
            LogReplicationRequest {
                prev_index: LogIndex::default(),
                prev_term: Term::default(),
                chunk_size: 10,
            },
        ))
        .await;

    assert!(!response.payload.success);
    assert_eq!(response.metadata.term.get(), request_term);
    if steps_down {
        let follower = expect_follower(&handle.load());
        assert_eq!(follower.term().get(), request_term);
        assert_eq!(follower.leader_id(), None);
        assert!(jobs.is_running(JobKey::ElectionCountdown));
    } else {
        let node = handle.load();
        assert!(matches!(node.as_ref(), Node::Candidate(_)));
        assert_eq!(node_term(&node).get(), 1);
    }

    jobs.shutdown().await;
}

/// A candidate that observes a higher term must step down to a follower, just
/// like it does for a heartbeat, append push, or log request.
#[tokio::test]
async fn a_higher_term_vote_steps_a_candidate_down() {
    let (supervisor, jobs, handle) = candidate_supervisor();

    let response = supervisor
        .process_vote(vote_request("node2", Term::new(2)))
        .await
        .unwrap();

    assert!(response.payload.voted);
    assert_eq!(response.metadata.term.get(), 2);
    let node = handle.load();
    assert!(
        is_follower(&node),
        "a candidate that observes a higher term must step down"
    );
    let follower = expect_follower(&node);
    assert_eq!(follower.term().get(), 2);
    assert_eq!(follower.leader_id(), None);
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}
