//! Time-driven registry, orchestrated by [`NodeSupervisor`].
//!
//! The registry owns the timers; each job only reacts when its tick fires. The
//! supervisor owns the role and is the only component that starts/stops registry.

mod support;

use rafty::job::registry::JobKey;
use rafty::log::CommandLog;
use rafty::node_state::{Node, State};
use support::*;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn leader_with_peer(
    peer: &Arc<Counters>,
    behavior: Behavior,
    heartbeat_period: Duration,
) -> NodeHarness {
    let jobs = test_registry();
    let client = cluster_client("node1", &[("node2", Arc::clone(peer), behavior)]);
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
        config(PERIOD, heartbeat_period),
        client,
        log,
    )
}

fn follower_supervisor(
    peer: &Arc<Counters>,
    behavior: Behavior,
    period: Duration,
    heartbeat_period: Duration,
) -> NodeHarness {
    let jobs = test_registry();
    let client = cluster_client("node1", &[("node2", Arc::clone(peer), behavior)]);
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    harness(
        Node::Follower(state),
        jobs,
        config(period, heartbeat_period),
        client,
        log,
    )
}

#[tokio::test(start_paused = true)]
async fn countdown_does_not_fire_before_the_period() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, handle) =
        follower_supervisor(&peer, Behavior::approve(), PERIOD, HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 0);
    assert!(!is_leader(&handle.load()));

    registry.stop(JobKey::ElectionCountdown).await;
}

#[tokio::test(start_paused = true)]
async fn countdown_starts_an_election_after_the_period() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, handle) =
        follower_supervisor(&peer, Behavior::approve(), PERIOD, HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert!(
        is_leader(&handle.load()),
        "a successful election must install the leader state"
    );
    assert!(
        !registry.is_running(JobKey::ElectionCountdown),
        "a leader stops the countdown"
    );
    assert!(
        registry.is_running(JobKey::HeartbeatPooling),
        "a leader starts heartbeat polling"
    );

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn countdown_honours_the_timeout_range() {
    const MIN_TIMEOUT: Duration = Duration::from_millis(100);
    const MAX_TIMEOUT: Duration = Duration::from_millis(300);

    let peer = Arc::new(Counters::default());
    let jobs = test_registry();
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let state = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let (supervisor, registry, handle) = harness(
        Node::Follower(state),
        jobs,
        range_config(MIN_TIMEOUT, MAX_TIMEOUT, HEARTBEAT_PERIOD),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(MIN_TIMEOUT - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(peer.votes.load(Ordering::SeqCst), 0);
    assert!(!is_leader(&handle.load()));

    tokio::time::advance(MAX_TIMEOUT - MIN_TIMEOUT + Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert!(is_leader(&handle.load()));

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reset_postpones_the_election() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) =
        follower_supervisor(&peer, Behavior::approve(), PERIOD, HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(Duration::from_millis(100)).await;
    registry.reset(JobKey::ElectionCountdown);
    settle().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    settle().await;

    assert_eq!(
        peer.votes.load(Ordering::SeqCst),
        0,
        "a heartbeat must restart the countdown"
    );

    tokio::time::advance(Duration::from_millis(60)).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn repeated_resets_are_coalesced() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) =
        follower_supervisor(&peer, Behavior::approve(), PERIOD, HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    registry.reset(JobKey::ElectionCountdown);
    registry.reset(JobKey::ElectionCountdown);
    registry.reset(JobKey::ElectionCountdown);
    settle().await;
    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 0);

    registry.stop(JobKey::ElectionCountdown).await;
}

#[tokio::test(start_paused = true)]
async fn stop_prevents_the_election() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, handle) =
        follower_supervisor(&peer, Behavior::approve(), PERIOD, HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    registry.stop(JobKey::ElectionCountdown).await;
    settle().await;
    tokio::time::advance(PERIOD * 3).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 0);
    assert!(!is_leader(&handle.load()));
}

#[tokio::test(start_paused = true)]
async fn a_leader_does_not_run_the_countdown() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, handle) =
        leader_with_peer(&peer, Behavior::approve(), HEARTBEAT_PERIOD);

    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 0);
    assert!(is_leader(&handle.load()));
    assert!(!registry.is_running(JobKey::ElectionCountdown));
    assert!(registry.is_running(JobKey::HeartbeatPooling));

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_election_is_retried() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) = follower_supervisor(
        &peer,
        Behavior::delayed(Duration::from_secs(1)),
        PERIOD,
        HEARTBEAT_PERIOD,
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);

    // Let the 500ms election timeout fire, then wait for another period.
    tokio::time::advance(Duration::from_millis(501)).await;
    settle().await;
    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(
        peer.votes.load(Ordering::SeqCst),
        2,
        "the watchdog must try again"
    );

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_polling_sends_on_every_tick() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) =
        leader_with_peer(&peer, Behavior::approve(), HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;
    assert_eq!(
        peer.heartbeats.load(Ordering::SeqCst),
        1,
        "the first tick is immediate"
    );

    for tick in 2..=5 {
        tokio::time::advance(HEARTBEAT_PERIOD).await;
        settle().await;
        assert_eq!(peer.heartbeats.load(Ordering::SeqCst), tick);
    }

    registry.stop(JobKey::HeartbeatPooling).await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_polling_keeps_running_without_configured_peers() {
    let registry = test_registry();
    let client = cluster_client("node1", &[]);
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let leader: State<rafty::node_state::states::Leader> = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    )
    .into_candidate()
    .into_leader();

    assert!(
        leader.send_heartbeat().await.is_ok(),
        "an empty peer set short-circuits to a successful no-op"
    );

    let (supervisor, registry, _handle) = harness(
        Node::Leader(leader),
        registry,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;
    tokio::time::advance(Duration::from_millis(300)).await;
    settle().await;

    assert!(
        registry.is_running(JobKey::HeartbeatPooling),
        "a no-op heartbeat must not terminate polling"
    );

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_polling_accepts_a_self_only_peer_set() {
    let local = Arc::new(Counters::default());
    let registry = test_registry();
    let client = cluster_client("node1", &[("node1", local.clone(), Behavior::approve())]);
    let log: Arc<dyn CommandLog> = FakeLog::empty();
    let leader: State<rafty::node_state::states::Leader> = follower_state(
        "node1",
        Arc::clone(&log),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    )
    .into_candidate()
    .into_leader();

    assert!(
        leader.send_heartbeat().await.is_ok(),
        "a peer set containing only the local node short-circuits instead of failing"
    );
    assert_eq!(
        local.heartbeats.load(Ordering::SeqCst),
        0,
        "the local node must never be contacted"
    );

    let (supervisor, registry, _handle) = harness(
        Node::Leader(leader),
        registry,
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;
    tokio::time::advance(HEARTBEAT_PERIOD * 3).await;
    settle().await;

    assert!(registry.is_running(JobKey::HeartbeatPooling));

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_polling_survives_an_unreachable_peer() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) =
        leader_with_peer(&peer, Behavior::hanging(), HEARTBEAT_PERIOD);

    supervisor.start().await.unwrap();
    settle().await;
    tokio::time::advance(HEARTBEAT_PERIOD).await;
    settle().await;

    assert!(
        registry.is_running(JobKey::HeartbeatPooling),
        "a timed-out heartbeat must not terminate polling"
    );
    assert!(
        peer.heartbeats.load(Ordering::SeqCst) >= 2,
        "every polling attempt still reaches the transport"
    );

    registry.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn aborting_heartbeat_polling_stops_the_ticks() {
    let peer = Arc::new(Counters::default());
    let (supervisor, registry, _handle) =
        leader_with_peer(&peer, Behavior::approve(), HEARTBEAT_PERIOD);
    supervisor.start().await.unwrap();
    settle().await;

    registry.stop(JobKey::HeartbeatPooling).await;
    settle().await;
    let after_abort = peer.heartbeats.load(Ordering::SeqCst);

    tokio::time::advance(Duration::from_millis(500)).await;
    settle().await;

    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), after_abort);
}
