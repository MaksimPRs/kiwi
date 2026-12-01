//! Role transitions own the job lifecycle: stopping stale jobs and starting the
//! jobs of the new role.

mod support;

use chrono::Utc;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::node_state::{Node, State, states::Follower};
use rafty::supervisor::NodeConfig;
use rafty::transport::model::ClusterMessage;
use rafty::transport::model::common::HeartbeatRequest;
use support::*;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const PERIOD: Duration = Duration::from_millis(150);
const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);

fn config() -> NodeConfig {
    NodeConfig {
        election_timeout: (PERIOD..=PERIOD).into(),
        heartbeat_period: HEARTBEAT_PERIOD,
        replication_chunk_size: 1024,
    }
}

fn follower_with_peer(
    peer: &Arc<Counters>,
    behavior: Behavior,
) -> (State<Follower>, Arc<JobRegistry>) {
    let jobs = test_registry();
    let state = follower_state(
        "node1",
        FakeLog::empty(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[("node2", peer.clone(), behavior)]),
        Arc::clone(&jobs),
    );
    (state, jobs)
}

fn supervisor(peer: &Arc<Counters>, behavior: Behavior) -> NodeHarness {
    let (state, jobs) = follower_with_peer(peer, behavior);
    harness(Node::Follower(state), jobs, config())
}

fn leader_supervisor(peer: &Arc<Counters>) -> NodeHarness {
    let (state, jobs) = follower_with_peer(peer, Behavior::approve());
    let leader = state.into_candidate().into_leader();
    harness(Node::Leader(leader), jobs, config())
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

#[tokio::test(start_paused = true)]
async fn campaign_stops_the_countdown_and_starts_heartbeats() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor.campaign().await.unwrap();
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
        Some(node_id("leader-b"))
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

#[tokio::test(start_paused = true)]
async fn failed_campaign_restores_the_countdown() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::reject());
    supervisor.start().await.unwrap();
    settle().await;

    let error = supervisor.campaign().await.unwrap_err();
    settle().await;

    assert!(
        error.to_string().contains("election failed"),
        "unexpected error: {error}"
    );
    assert!(is_follower(&handle.load()));
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "a failed election must leave a countdown behind"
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

        // Record leader-a. The next heartbeat then only needs a catch-up round,
        // which takes the transition lock.
        supervisor
            .process_heartbeat(heartbeat("leader-a", 0))
            .await
            .unwrap();

        let in_flight = ClusterMessage::new(
            node_id("leader-a"),
            0,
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
        inbound.await.unwrap().unwrap();

        assert_eq!(
            expect_follower(&handle.load()).leader_id(),
            Some(node_id("leader-b")),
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
        Some(node_id("new-leader")),
        "the leader must step down"
    );
    assert_eq!(follower.term(), 5);
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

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

    assert!(
        error.to_string().contains("lower than node's term"),
        "unexpected error: {error}"
    );
    let follower = expect_follower(&supervisor.load());
    assert_eq!(follower.leader_id(), Some(node_id("leader-a")));
    assert_eq!(
        follower.term(),
        5,
        "the accepted heartbeat must advance the local term"
    );

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stale_heartbeat_does_not_step_a_leader_down() {
    let peer = Arc::new(Counters::default());
    let (supervisor, jobs, handle) = supervisor(&peer, Behavior::approve());
    supervisor.start().await.unwrap();
    supervisor.campaign().await.unwrap();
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

    assert!(
        error.to_string().contains("lower than node's term"),
        "unexpected error: {error}"
    );
    assert!(
        is_leader(&handle.load()),
        "a stale heartbeat must not force a step down"
    );
    assert!(jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stepping_down_stops_log_replication() {
    let peer = Arc::new(Counters::default());
    let now = Utc::now();
    let jobs = test_registry();
    let follower = follower_state(
        "node1",
        FakeLog::without_last_change(),
        Arc::new(FakeStorage::default()),
        cluster_client("node1", &[("leader", peer, Behavior::hanging())]),
        Arc::clone(&jobs),
    );
    let (supervisor, jobs, _handle) = harness(Node::Follower(follower), jobs, config());
    supervisor.start().await.unwrap();
    settle().await;

    supervisor
        .process_heartbeat(ClusterMessage::new(
            node_id("leader"),
            1,
            HeartbeatRequest {
                timestamp: now,
                last_change: now,
            },
        ))
        .await
        .unwrap();
    assert!(
        jobs.is_running(JobKey::LogReplication),
        "a lagging follower must start replication"
    );

    supervisor.step_down(node_id("leader")).await.unwrap();

    assert!(
        !jobs.is_running(JobKey::LogReplication),
        "leaving the follower's replication path must stop the old job"
    );

    jobs.shutdown().await;
}
