//! Outbound RPC responses that report a higher term drive the shared
//! transition through the supervisor runtime.

mod support;

use chrono::Utc;
use rafty::cluster::ClusterMember;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{Node, NodeStateError};
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::{Key, LogIndex, Term};
use rstest::rstest;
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

fn set(key: &str, value: i64) -> Command {
    Command::Set(Key::new(key), Payload::Integer(value), Utc::now())
}

struct LeaderFixture {
    supervisor: Arc<NodeSupervisor>,
    jobs: Arc<JobRegistry>,
    handle: Arc<arc_swap::ArcSwap<Node>>,
    log: Arc<InMemoryCommandLog>,
    storage: Arc<InMemoryStorage>,
}

fn leader_fixture(peers: &[(&str, Arc<Counters>, Behavior)], term: Term) -> LeaderFixture {
    let client = cluster_client("node1", peers);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    if term > Term::default() {
        state
            .process_vote(vote_request("node2", term))
            .expect("the peer is a configured voter");
    }
    let leader = state.into_candidate().into_leader();
    let (supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );
    LeaderFixture {
        supervisor,
        jobs,
        handle,
        log,
        storage,
    }
}

fn assert_leaderless_follower(node: &Node, term: Term) {
    let follower = expect_follower(node);
    assert_eq!(follower.term(), term);
    assert_eq!(follower.leader_id(), None);
}

#[tokio::test]
async fn leader_push_steps_down_on_a_higher_term_response() {
    let peer = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::reporting_term(Term::new(5)),
        )],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .push(set("alpha", 1))
        .await
        .expect_err("the old leader must not commit after the higher term");

    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(5)
    ));
    assert_leaderless_follower(&fixture.handle.load(), Term::new(5));
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::default());
    assert_eq!(fixture.log.last_applied(), LogIndex::default());
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);
    assert!(!fixture.jobs.is_running(JobKey::HeartbeatPooling));
    assert!(fixture.jobs.is_running(JobKey::ElectionCountdown));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn leader_push_observes_a_higher_term_after_a_quorum_success() {
    let approving = Arc::new(Counters::default());
    let higher = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[
            ("node2", Arc::clone(&approving), Behavior::approve()),
            (
                "node3",
                Arc::clone(&higher),
                Behavior {
                    accepts_append: false,
                    response_term: Some(Term::new(7)),
                    ..Behavior::default()
                },
            ),
        ],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .push(set("alpha", 1))
        .await
        .expect_err("the quorum success must not hide the higher response term");

    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(7)
    ));
    assert_leaderless_follower(&fixture.handle.load(), Term::new(7));
    assert_eq!(fixture.log.commit_index(), LogIndex::default());
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn leader_push_observes_a_higher_term_when_another_response_times_out() {
    let hung = Arc::new(Counters::default());
    let higher = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[
            ("node2", Arc::clone(&hung), Behavior::hanging()),
            (
                "node3",
                Arc::clone(&higher),
                Behavior::reporting_term(Term::new(7)),
            ),
        ],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .push(set("alpha", 1))
        .await
        .expect_err("the timed-out peer must not hide the higher response term");

    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(7)
    ));
    assert_leaderless_follower(&fixture.handle.load(), Term::new(7));
    assert_eq!(fixture.log.commit_index(), LogIndex::default());
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn leader_push_returns_promptly_then_observes_a_late_higher_term() {
    let approving = Arc::new(Counters::default());
    let higher = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[
            ("node2", Arc::clone(&approving), Behavior::approve()),
            (
                "node3",
                Arc::clone(&higher),
                Behavior {
                    response_term: Some(Term::new(7)),
                    delay: Some(Duration::from_millis(20)),
                    ..Behavior::default()
                },
            ),
        ],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let push = tokio::time::timeout(Duration::from_millis(1), leader.push(set("alpha", 1)))
        .await
        .expect("a formed quorum must return without waiting for the delayed peer");
    push.expect("the quorum write succeeds before the late response arrives");
    settle().await;

    assert!(is_leader(&fixture.handle.load()));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    tokio::time::advance(Duration::from_millis(20)).await;
    settle().await;
    wait_until(|| is_follower(&fixture.handle.load())).await;

    assert_leaderless_follower(&fixture.handle.load(), Term::new(7));
    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn leader_heartbeat_steps_down_on_a_higher_term_response() {
    let peer = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::reporting_term(Term::new(6)),
        )],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    leader
        .send_heartbeat()
        .await
        .expect("the heartbeat itself completed");

    assert_leaderless_follower(&fixture.handle.load(), Term::new(6));
    assert!(!fixture.jobs.is_running(JobKey::HeartbeatPooling));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn concurrent_higher_term_responses_repeat_no_transition() {
    let peer = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior {
                response_term: Some(Term::new(5)),
                delay: Some(Duration::from_millis(10)),
                ..Behavior::default()
            },
        )],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());
    let first = {
        let leader = leader.clone();
        tokio::spawn(async move { leader.send_heartbeat().await })
    };
    let second = tokio::spawn(async move { leader.send_heartbeat().await });

    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();

    assert_leaderless_follower(&fixture.handle.load(), Term::new(5));
    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 2);
    assert!(!fixture.jobs.is_running(JobKey::HeartbeatPooling));
    assert!(fixture.jobs.is_running(JobKey::ElectionCountdown));

    fixture.jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_polling_job_steps_down_without_stopping_itself() {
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

    assert_leaderless_follower(&handle.load(), Term::new(5));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 1);

    jobs.shutdown().await;
}

#[tokio::test]
async fn candidate_start_election_steps_down_on_a_higher_term_response() {
    let approving = Arc::new(Counters::default());
    let higher = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", Arc::clone(&approving), Behavior::approve()),
            (
                "node3",
                Arc::clone(&higher),
                Behavior {
                    response_term: Some(Term::new(9)),
                    ..Behavior::default()
                },
            ),
        ],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let candidate = state.into_candidate();
    let (_supervisor, jobs, handle) = harness(
        Node::Candidate(candidate),
        test_registry(),
        long_config(),
        client,
        log,
    );

    let result = expect_candidate(&handle.load()).start_election().await;
    assert!(
        result.is_err(),
        "a candidate that saw a higher term must not install a leader"
    );
    assert_leaderless_follower(&handle.load(), Term::new(9));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn election_countdown_job_steps_down_on_a_higher_term_response() {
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
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, HEARTBEAT_PERIOD),
        client,
        log,
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;

    assert_leaderless_follower(&handle.load(), Term::new(5));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn election_countdown_job_observes_a_late_higher_vote_response() {
    let approving = Arc::new(Counters::default());
    let higher = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", Arc::clone(&approving), Behavior::approve()),
            (
                "node3",
                Arc::clone(&higher),
                Behavior {
                    response_term: Some(Term::new(9)),
                    delay: Some(Duration::from_millis(20)),
                    ..Behavior::default()
                },
            ),
        ],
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

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;
    assert!(is_leader(&handle.load()));
    jobs.stop(JobKey::HeartbeatPooling).await;

    tokio::time::advance(Duration::from_millis(20)).await;
    settle().await;
    wait_until(|| is_follower(&handle.load())).await;

    assert_leaderless_follower(&handle.load(), Term::new(9));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    jobs.shutdown().await;
}

#[rstest]
#[case::stale_lower(Term::new(3))]
#[case::equal_to_advanced_term(Term::new(5))]
#[tokio::test]
async fn a_stale_response_after_a_local_term_advance_has_no_effect(#[case] response_term: Term) {
    let peer = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior {
                response_term: Some(response_term),
                delay: Some(Duration::from_millis(30)),
                ..Behavior::default()
            },
        )],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });

    wait_until(|| peer.appends.load(Ordering::SeqCst) == 1).await;
    fixture
        .supervisor
        .process_vote(vote_request("node2", Term::new(5)))
        .await
        .unwrap();

    let error = push
        .await
        .expect("push task panicked")
        .expect_err("the write must stay fenced by the advanced term");
    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(5)
    ));
    assert_leaderless_follower(&fixture.handle.load(), Term::new(5));
    assert_eq!(fixture.log.commit_index(), LogIndex::default());
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[rstest]
#[case::lower(Term::new(0))]
#[case::equal(Term::new(1))]
#[tokio::test]
async fn a_lower_or_equal_response_term_does_not_transition_a_leader(#[case] response_term: Term) {
    let peer = Arc::new(Counters::default());
    let fixture = leader_fixture(
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior {
                response_term: Some(response_term),
                ..Behavior::default()
            },
        )],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    leader.send_heartbeat().await.unwrap();
    leader.push(set("alpha", 1)).await.unwrap();

    let node = fixture.handle.load();
    let leader = expect_leader(&node);
    assert_eq!(leader.term(), Term::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_configuration_ack_with_a_higher_term_steps_the_leader_down() {
    let peer2 = Arc::new(Counters::default());
    let peer3 = Arc::new(Counters::default());
    let configuration = configuration(
        "demo",
        LogIndex::default(),
        &[
            ("node1", "node1:1001", ClusterMember::voter),
            ("node2", "node2:1002", ClusterMember::voter),
            ("node3", "node3:1003", ClusterMember::voter),
            ("node4", "node4:1004", ClusterMember::learner),
        ],
    );
    let client = cluster_client_with_configuration(
        "node1",
        configuration,
        &[
            (
                "node2",
                Arc::clone(&peer2),
                Behavior {
                    response_term: Some(Term::new(8)),
                    ..Behavior::default()
                },
            ),
            ("node3", Arc::clone(&peer3), Behavior::default()),
        ],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().into_leader();
    let (_supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        long_config(),
        client,
        log,
    );

    let promoted = expect_leader(&handle.load())
        .promote_member(node_id("node4"))
        .await;
    assert!(
        promoted.is_ok(),
        "the configuration change itself completed"
    );

    assert_leaderless_follower(&handle.load(), Term::new(8));
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_countdown_election_commits_its_noop_before_the_first_client_write() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, Duration::from_secs(10)),
        client,
        log.clone(),
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;
    wait_until(|| is_leader(&handle.load())).await;

    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert_eq!(peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(log.last_index(), LogIndex::new(1));
    assert_eq!(log.entry(LogIndex::new(1)).unwrap().command, Command::Noop);
    assert_eq!(log.commit_index(), LogIndex::new(1));
    assert_eq!(log.last_applied(), LogIndex::new(1));
    assert_eq!(storage.get(key("alpha")).unwrap(), None);

    expect_leader(&handle.load())
        .push(set("alpha", 1))
        .await
        .unwrap();

    assert_eq!(peer.appends.load(Ordering::SeqCst), 2);
    assert_eq!(log.last_index(), LogIndex::new(2));
    assert_eq!(log.commit_index(), LogIndex::new(2));
    assert_eq!(log.last_applied(), LogIndex::new(2));
    assert_eq!(
        storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1)),
        "the first client write must land after the committed election no-op"
    );

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_higher_term_noop_response_steps_down_without_reentrant_lock() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior {
                append_response_term: Some(Term::new(7)),
                ..Behavior::approve()
            },
        )],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, Duration::from_secs(10)),
        client,
        log.clone(),
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;
    wait_until(|| is_follower(&handle.load())).await;

    assert_leaderless_follower(&handle.load(), Term::new(7));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert_eq!(peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(log.last_index(), LogIndex::new(1));
    assert_eq!(log.entry(LogIndex::new(1)).unwrap().command, Command::Noop);
    assert_eq!(
        log.commit_index(),
        LogIndex::default(),
        "a higher-term no-op response must prevent the commit"
    );
    assert_eq!(log.last_applied(), LogIndex::default());
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    // The response drove exactly one transition and no duplicate no-op.
    settle().await;
    assert_leaderless_follower(&handle.load(), Term::new(7));
    assert_eq!(peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(log.last_index(), LogIndex::new(1));

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_late_higher_term_noop_response_steps_down_once_after_the_first_write() {
    let approving = Arc::new(Counters::default());
    let late = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", Arc::clone(&approving), Behavior::approve()),
            (
                "node3",
                Arc::clone(&late),
                Behavior {
                    append_response_term: Some(Term::new(7)),
                    delay: Some(Duration::from_millis(20)),
                    ..Behavior::approve()
                },
            ),
        ],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(PERIOD, Duration::from_secs(10)),
        client,
        log.clone(),
    );
    supervisor.start().await.unwrap();
    settle().await;

    tokio::time::advance(PERIOD + Duration::from_millis(1)).await;
    settle().await;
    wait_until(|| is_leader(&handle.load())).await;

    assert_eq!(log.last_index(), LogIndex::new(1));
    assert_eq!(log.entry(LogIndex::new(1)).unwrap().command, Command::Noop);
    assert_eq!(log.commit_index(), LogIndex::new(1));

    expect_leader(&handle.load())
        .push(set("alpha", 1))
        .await
        .unwrap();
    assert_eq!(log.last_index(), LogIndex::new(2));
    assert_eq!(log.commit_index(), LogIndex::new(2));
    assert_eq!(log.last_applied(), LogIndex::new(2));
    assert_eq!(
        storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    tokio::time::advance(Duration::from_millis(20)).await;
    settle().await;
    wait_until(|| is_follower(&handle.load())).await;

    assert_leaderless_follower(&handle.load(), Term::new(7));
    assert_eq!(log.last_index(), LogIndex::new(2));
    assert_eq!(log.commit_index(), LogIndex::new(2));
    assert_eq!(log.last_applied(), LogIndex::new(2));
    assert_eq!(
        storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1)),
        "the committed write must survive the late response-driven step-down"
    );
    assert!(!jobs.is_running(JobKey::HeartbeatPooling));
    assert!(jobs.is_running(JobKey::ElectionCountdown));

    // Both delayed append responses (no-op and client write) report term 7;
    // only the first may transition, and neither may append another no-op.
    let appends_after_step_down = late.appends.load(Ordering::SeqCst);
    settle().await;
    assert_leaderless_follower(&handle.load(), Term::new(7));
    assert_eq!(late.appends.load(Ordering::SeqCst), appends_after_step_down);
    assert_eq!(approving.appends.load(Ordering::SeqCst), 2);
    assert_eq!(log.last_index(), LogIndex::new(2));

    jobs.shutdown().await;
}
