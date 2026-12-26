//! Regression tests for the single `NodeRuntime` ownership boundary.
//!
//! These tests exercise the paths that used to be split between `State`,
//! `NodeSupervisor`, `NodeRuntime`, and the built-in jobs: standalone state
//! behavior, catch-up response-term handling, and role/job reconciliation.

mod support;

use arc_swap::ArcSwap;
use chrono::Utc;
use rafty::job::registry::JobKey;
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{Node, NodeStateError};
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor, Transition};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::log::LogReplicationResponse;
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::*;

fn long_config() -> Arc<NodeConfig> {
    Arc::new(NodeConfig {
        election_timeout: (Duration::from_secs(10)..=Duration::from_secs(10)).into(),
        heartbeat_period: Duration::from_secs(5),
        replication_chunk_size: 1024,
        snapshot_threshold: 1000,
        snapshot_interval: Duration::from_secs(3600),
    })
}

fn short_heartbeat_config() -> Arc<NodeConfig> {
    Arc::new(NodeConfig {
        election_timeout: (Duration::from_secs(10)..=Duration::from_secs(10)).into(),
        heartbeat_period: Duration::from_millis(50),
        replication_chunk_size: 1024,
        snapshot_threshold: 1000,
        snapshot_interval: Duration::from_secs(3600),
    })
}

fn set(name: &str, value: i64) -> Command {
    Command::Set(key(name), Payload::Integer(value), Utc::now())
}

fn heartbeat(
    from: &str,
    term: Term,
    last_index: LogIndex,
    last_term: Term,
    commit_index: LogIndex,
) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        term,
        HeartbeatRequest {
            last_index,
            last_term,
            commit_index,
        },
    )
}

fn catching_up_response() -> LogReplicationResponse {
    LogReplicationResponse {
        success: false,
        entries: Vec::new(),
        leader_commit: LogIndex::default(),
        conflict_index: None,
        conflict_term: None,
        leader_last_index: LogIndex::new(1),
        leader_last_term: Term::new(1),
        snapshot: None,
    }
}

#[tokio::test]
async fn standalone_state_operations_only_raise_the_shared_term() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::reporting_term(Term::new(4)),
        )],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), client);
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().into_leader();

    let error = leader
        .push(set("alpha", 1))
        .await
        .expect_err("the higher response term must fence the write");
    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(4)
    ));

    assert_eq!(
        leader.term(),
        Term::new(4),
        "a standalone owner mode raises the shared term"
    );
    assert_eq!(
        log.last_index(),
        LogIndex::new(1),
        "the command was appended before the response term arrived"
    );
    assert_eq!(log.commit_index(), LogIndex::default());
    assert_eq!(storage.get(key("alpha")).unwrap(), None);

    // The returned value is still the role value the caller held; a state
    // conversion is pure and shares the same raised term.
    let follower = leader.clone().into_follower_without_leader();
    assert_eq!(follower.term(), Term::new(4));
}

#[tokio::test]
async fn catch_up_higher_term_is_applied_by_the_owner_and_keeps_follower_jobs() {
    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue_with_term(Term::new(2), catching_up_response());
    let client = scripted_client("leader", Arc::clone(&scripted));
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state(
        "follower",
        log.clone(),
        storage.clone(),
        Arc::clone(&client),
    );
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );
    supervisor.start().await.unwrap();
    settle().await;

    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::LogReplication));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            LogIndex::new(1),
            Term::new(1),
            LogIndex::default(),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));
    assert_eq!(log.last_index(), LogIndex::default());
    assert_eq!(log.commit_index(), LogIndex::default());
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    // A stale response from the same leader must not undo the raised term or
    // replace the follower's job set.
    scripted.enqueue_with_term(Term::new(1), catching_up_response());
    supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(1),
            Term::new(1),
            LogIndex::default(),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 2).await;
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));
    assert_eq!(log.last_index(), LogIndex::default());
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_job_self_step_down_keeps_the_snapshot_and_follower_jobs() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::reporting_term(Term::new(5)),
        )],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().into_leader();
    let (supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        short_heartbeat_config(),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;

    wait_until(|| !jobs.is_running(JobKey::HeartbeatPooling)).await;

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), None);
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(
        jobs.is_running(JobKey::Snapshot),
        "the self-observed step-down must keep the snapshot job"
    );
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 1);

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn election_outcomes_reconcile_role_jobs_and_keep_the_snapshot_job() {
    let approving = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&approving), Behavior::approve())],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, Duration::from_secs(10)),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    tokio::time::advance(PERIOD).await;
    settle().await;
    assert!(is_leader(&handle.load()));
    assert!(jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(!jobs.is_running(JobKey::ElectionCountdown));
    assert!(!jobs.is_running(JobKey::LogReplication));
    jobs.shutdown().await;

    let rejecting = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&rejecting), Behavior::reject())],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, Duration::from_secs(10)),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD).await;
    settle().await;
    assert!(is_follower(&handle.load()));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert!(jobs.is_running(JobKey::Snapshot));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(!jobs.is_running(JobKey::LogReplication));
    assert_eq!(rejecting.votes.load(Ordering::SeqCst), 1);

    tokio::time::advance(PERIOD).await;
    settle().await;
    assert_eq!(
        rejecting.votes.load(Ordering::SeqCst),
        2,
        "the lost election must keep the same countdown run timing the next attempt"
    );
    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn operation_started_standalone_observes_a_supervisor_attached_before_the_response() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior {
                response_term: Some(Term::new(4)),
                delay: Some(Duration::from_millis(200)),
                ..Behavior::approve()
            },
        )],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().into_leader();
    let handle = Arc::new(ArcSwap::from_pointee(Node::Leader(leader.clone())));

    // The operation starts in standalone mode and captures that mode before
    // the supervisor exists. It must still resolve the attached owner when its
    // delayed higher-term response arrives.
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });
    wait_until(|| peer.appends.load(Ordering::SeqCst) == 1).await;

    let jobs = test_registry();
    let _supervisor = NodeSupervisor::new(
        Arc::clone(&handle),
        Arc::clone(&jobs),
        long_config(),
        client,
        log,
        Arc::new(tokio::sync::Mutex::new(Transition)),
    );

    tokio::time::advance(Duration::from_millis(200)).await;
    settle().await;
    let error = push
        .await
        .expect("push task panicked")
        .expect_err("the higher response term must fence the write");
    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(4)
    ));

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term(), Term::new(4));
    assert_eq!(follower.leader_id(), None);
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    jobs.shutdown().await;
}

#[tokio::test]
async fn a_supervisor_can_attach_after_the_previous_one_is_dropped() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::reporting_term(Term::new(5)),
        )],
    );
    let log: Arc<dyn CommandLog> = Arc::new(InMemoryCommandLog::default());
    let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", Arc::clone(&log), storage, Arc::clone(&client));
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().into_leader();
    let handle = Arc::new(ArcSwap::from_pointee(Node::Leader(leader)));

    let first_jobs = test_registry();
    let first = NodeSupervisor::new(
        Arc::clone(&handle),
        Arc::clone(&first_jobs),
        long_config(),
        Arc::clone(&client),
        Arc::clone(&log),
        Arc::new(tokio::sync::Mutex::new(Transition)),
    );
    drop(first);
    first_jobs.shutdown().await;

    let jobs = test_registry();
    let _second = NodeSupervisor::new(
        Arc::clone(&handle),
        Arc::clone(&jobs),
        long_config(),
        client,
        log,
        Arc::new(tokio::sync::Mutex::new(Transition)),
    );

    expect_leader(&handle.load())
        .send_heartbeat()
        .await
        .expect("the re-attached owner must observe the higher response term");

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), None);
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    jobs.shutdown().await;
}
