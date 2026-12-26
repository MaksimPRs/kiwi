//! End-to-end replication, apply, catch-up, conflict repair, and snapshots.

mod support;

use arc_swap::ArcSwap;
use chrono::Utc;
use rafty::job::registry::{JobKey, JobRegistry};
use rafty::log::{CommandLog, InMemoryCommandLog, LogEntry, LogSnapshot};
use rafty::node_state::{Node, NodeStateError};
use rafty::remote_node::ClusterClient;
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor, SupervisorError};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::log::{
    AppendEntriesRequest, LogReplicationRequest, LogReplicationResponse,
};
use rafty::transport::model::{ClusterMessage, Key, LogIndex, Term};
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

fn set(key: &str, value: i64) -> Command {
    Command::Set(Key::new(key), Payload::Integer(value), Utc::now())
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

struct LeaderFixture {
    supervisor: Arc<NodeSupervisor>,
    jobs: Arc<JobRegistry>,
    handle: Arc<ArcSwap<Node>>,
    log: Arc<InMemoryCommandLog>,
    storage: Arc<InMemoryStorage>,
    peer: Arc<Counters>,
}

async fn leader_with(behavior: Behavior, config: Arc<NodeConfig>) -> LeaderFixture {
    let peer = Arc::new(Counters::default());
    let client = cluster_client("node1", &[("node2", Arc::clone(&peer), behavior)]);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let leader = state
        .into_candidate()
        .start_election()
        .await
        .expect("election should succeed");
    let (supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        config,
        client,
        log.clone(),
    );
    LeaderFixture {
        supervisor,
        jobs,
        handle,
        log,
        storage,
        peer,
    }
}

async fn leader_fixture() -> LeaderFixture {
    leader_with(Behavior::approve(), long_config()).await
}

struct FollowerFixture {
    supervisor: Arc<NodeSupervisor>,
    jobs: Arc<JobRegistry>,
    handle: Arc<ArcSwap<Node>>,
    log: Arc<InMemoryCommandLog>,
    storage: Arc<InMemoryStorage>,
}

fn follower_fixture(
    id: &str,
    client: Arc<ClusterClient>,
    log: Arc<InMemoryCommandLog>,
    storage: Arc<InMemoryStorage>,
    config: Arc<NodeConfig>,
) -> FollowerFixture {
    let state = follower_state(id, log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config,
        client,
        log.clone(),
    );
    FollowerFixture {
        supervisor,
        jobs,
        handle,
        log,
        storage,
    }
}

fn plain_follower(id: &str) -> FollowerFixture {
    let client = cluster_client(id, &[]);
    follower_fixture(
        id,
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    )
}

#[tokio::test]
async fn leader_appends_replicates_commits_and_applies_only_after_a_quorum() {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());

    let noop = fixture.log.entry(LogIndex::new(1)).unwrap();
    assert_eq!(noop.term, Term::new(1));
    assert_eq!(noop.command, Command::Noop);
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(fixture.peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    leader.push(set("alpha", 1)).await.unwrap();

    assert_eq!(fixture.peer.appends.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_term(), Term::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    // Reads are not logged; reserved updates are rejected.
    leader.push(Command::Get(key("alpha"))).await.unwrap();
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.peer.appends.load(Ordering::SeqCst), 2);

    let error = leader
        .push(Command::Update(key("alpha"), Utc::now()))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        NodeStateError::UnsupportedCommand { command: "Update" }
    ));
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));

    let error = leader.push(Command::Noop).await.unwrap_err();
    assert!(matches!(
        error,
        NodeStateError::UnsupportedCommand { command: "Noop" }
    ));
    assert_eq!(
        fixture.log.last_index(),
        LogIndex::new(2),
        "the internal no-op is not a client-writable command"
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_countdown_election_appends_exactly_one_noop_and_heartbeats_do_not_append_again() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let fixture = follower_fixture(
        "node1",
        client,
        log.clone(),
        storage.clone(),
        config(PERIOD, HEARTBEAT_PERIOD),
    );

    fixture.supervisor.start().await.unwrap();
    settle().await;
    assert_eq!(fixture.log.last_index(), LogIndex::default());

    tokio::time::advance(PERIOD).await;
    settle().await;

    assert!(is_leader(&fixture.handle.load()));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert_eq!(peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    let noop = fixture.log.entry(LogIndex::new(1)).unwrap();
    assert_eq!(noop.term, Term::new(1));
    assert_eq!(noop.command, Command::Noop);
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(fixture.storage.get(key("k")).unwrap(), None);

    // Heartbeat ticks repeat the leader's position but never append another no-op.
    let heartbeats_before = peer.heartbeats.load(Ordering::SeqCst);
    tokio::time::advance(HEARTBEAT_PERIOD).await;
    settle().await;
    assert!(peer.heartbeats.load(Ordering::SeqCst) > heartbeats_before);
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(peer.appends.load(Ordering::SeqCst), 1);

    fixture.jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_election_appends_no_noop_and_retries_without_advancing_the_log() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client("node1", &[("node2", Arc::clone(&peer), Behavior::reject())]);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let fixture = follower_fixture(
        "node1",
        client,
        log.clone(),
        storage.clone(),
        config(PERIOD, HEARTBEAT_PERIOD),
    );

    fixture.supervisor.start().await.unwrap();
    settle().await;
    tokio::time::advance(PERIOD).await;
    settle().await;

    assert!(is_follower(&fixture.handle.load()));
    assert_eq!(peer.votes.load(Ordering::SeqCst), 1);
    assert_eq!(peer.appends.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.log.last_index(), LogIndex::default());
    assert_eq!(fixture.log.commit_index(), LogIndex::default());
    assert_eq!(fixture.log.last_applied(), LogIndex::default());

    tokio::time::advance(PERIOD).await;
    settle().await;
    assert_eq!(peer.votes.load(Ordering::SeqCst), 2);
    assert_eq!(peer.appends.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.log.last_index(), LogIndex::default());

    fixture.jobs.shutdown().await;
}

#[rstest]
#[case::rejected(Behavior::rejecting_append())]
#[case::timed_out(Behavior::hanging_append())]
#[tokio::test]
async fn a_write_without_a_quorum_stays_uncommitted_and_unapplied(#[case] behavior: Behavior) {
    let fixture = leader_with(behavior, long_config()).await;
    let leader = expect_leader(&fixture.handle.load());

    let result = leader.push(set("alpha", 1)).await;

    assert!(result.is_err(), "a write without a quorum must fail");
    assert_eq!(fixture.peer.appends.load(Ordering::SeqCst), 2);
    assert_eq!(
        fixture.log.last_index(),
        LogIndex::new(2),
        "the entry stays in the log"
    );
    assert_eq!(
        fixture.log.entry(LogIndex::new(1)).unwrap().command,
        Command::Noop,
        "the election no-op stays in the log before the write"
    );
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(0));
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[derive(Clone, Copy)]
enum ReplicationInterruption {
    HigherTermVote,
    LeaderStepDown,
}

#[rstest]
#[case::higher_term_vote(ReplicationInterruption::HigherTermVote, Term::new(5))]
#[case::leader_step_down(ReplicationInterruption::LeaderStepDown, Term::new(2))]
#[tokio::test]
async fn a_term_change_during_replication_prevents_commit(
    #[case] interruption: ReplicationInterruption,
    #[case] expected_term: Term,
) {
    let fixture = leader_with(Behavior::delayed(Duration::from_millis(20)), long_config()).await;
    let leader = expect_leader(&fixture.handle.load());
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });

    wait_until(|| fixture.peer.appends.load(Ordering::SeqCst) == 2).await;
    match interruption {
        ReplicationInterruption::HigherTermVote => {
            fixture
                .supervisor
                .process_vote(vote_request("node2", expected_term))
                .await
                .unwrap();
        }
        ReplicationInterruption::LeaderStepDown => {
            fixture
                .supervisor
                .step_down(node_id("node2"))
                .await
                .unwrap();
        }
    }

    let error = push
        .await
        .expect("push task panicked")
        .expect_err("a term change must fail the in-flight write");
    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == expected_term
    ));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), expected_term);
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn follower_accepts_a_push_and_applies_once_the_commit_reaches_it() {
    let leader_peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node2",
        &[("leader", Arc::clone(&leader_peer), Behavior::approve())],
    );
    let fixture = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    let response = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(1),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: vec![LogEntry {
                    index: LogIndex::new(1),
                    term: Term::new(1),
                    command: set("alpha", 1),
                }],
                leader_commit: LogIndex::new(0),
            },
        ))
        .await;
    assert!(response.payload.success);
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(0));
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            LogIndex::new(1),
            Term::new(1),
            LogIndex::new(1),
        ))
        .await
        .unwrap();

    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_lagging_follower_catches_up_entries_by_index() {
    let leader = leader_fixture().await;
    let leader_state = expect_leader(&leader.handle.load());
    leader_state.push(set("one", 1)).await.unwrap();
    leader_state.push(set("two", 2)).await.unwrap();
    leader_state.push(set("three", 3)).await.unwrap();
    assert_eq!(leader.log.last_index(), LogIndex::new(4));

    let client = supervisor_peer_client("node2", "node1", &leader.supervisor);
    let follower = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    follower
        .supervisor
        .process_heartbeat(heartbeat(
            "node1",
            Term::new(1),
            LogIndex::new(4),
            Term::new(1),
            LogIndex::new(4),
        ))
        .await
        .unwrap();
    wait_until(|| {
        follower.log.last_index() == LogIndex::new(4)
            && follower.storage.get(key("three")).ok().flatten().is_some()
    })
    .await;
    wait_until(|| !follower.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(follower.log.last_index(), LogIndex::new(4));
    assert_eq!(follower.log.last_term(), Term::new(1));
    assert_eq!(follower.log.commit_index(), LogIndex::new(4));
    assert_eq!(follower.log.last_applied(), LogIndex::new(4));
    assert_eq!(
        follower.log.entry(LogIndex::new(1)).unwrap().command,
        Command::Noop,
        "the election no-op is a normal replicated entry"
    );
    assert_eq!(
        follower.storage.get(key("one")).unwrap(),
        Some(Payload::Integer(1))
    );
    assert_eq!(
        follower.storage.get(key("three")).unwrap(),
        Some(Payload::Integer(3))
    );

    follower.jobs.shutdown().await;
    leader.jobs.shutdown().await;
}

#[tokio::test]
async fn a_conflicting_uncommitted_suffix_is_repaired_without_losing_committed_entries() {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let first = set("a", 1);
    let conflicting = set("b", 999);
    let replacement = set("b", 2);
    log.append(Term::new(1), first.clone()).unwrap();
    log.append(Term::new(1), conflicting).unwrap();
    log.advance_commit(LogIndex::new(1));
    log.advance_applied(LogIndex::new(1));
    storage.apply(&first).unwrap();

    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue(LogReplicationResponse {
        success: false,
        entries: Vec::new(),
        leader_commit: LogIndex::new(1),
        conflict_index: Some(LogIndex::new(2)),
        conflict_term: Some(Term::new(2)),
        leader_last_index: LogIndex::new(2),
        leader_last_term: Term::new(2),
        snapshot: None,
    });
    scripted.enqueue_entries(
        vec![LogEntry {
            index: LogIndex::new(2),
            term: Term::new(2),
            command: replacement.clone(),
        }],
        LogIndex::new(2),
        LogIndex::new(2),
        Term::new(2),
    );
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::clone(&log),
        Arc::clone(&storage),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(2),
            Term::new(2),
            LogIndex::new(1),
        ))
        .await
        .unwrap();
    wait_until(|| {
        fixture.log.last_index() == LogIndex::new(2)
            && fixture.log.last_term() == Term::new(2)
            && fixture.log.last_applied() == LogIndex::new(2)
    })
    .await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    let requests = scripted.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].prev_index, LogIndex::new(2));
    assert_eq!(requests[0].prev_term, Term::new(1));
    assert_eq!(requests[1].prev_index, LogIndex::new(1));
    assert_eq!(requests[1].prev_term, Term::new(1));

    let committed = fixture.log.entry(LogIndex::new(1)).unwrap();
    assert_eq!(committed.term, Term::new(1));
    assert_eq!(committed.command, first);
    let repaired = fixture.log.entry(LogIndex::new(2)).unwrap();
    assert_eq!(repaired.term, Term::new(2));
    assert_eq!(repaired.command, replacement);
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(
        fixture.storage.get(key("a")).unwrap(),
        Some(Payload::Integer(1))
    );
    assert_eq!(
        fixture.storage.get(key("b")).unwrap(),
        Some(Payload::Integer(2))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn leader_serves_a_snapshot_and_follower_continues_from_its_boundary() {
    let leader = leader_fixture().await;
    let leader_state = expect_leader(&leader.handle.load());
    leader_state.push(set("one", 1)).await.unwrap();
    leader_state.push(set("two", 2)).await.unwrap();
    leader_state.push(set("three", 3)).await.unwrap();

    assert_eq!(
        leader.supervisor.snapshot().unwrap(),
        Some(LogIndex::new(4))
    );
    let stored = leader.log.snapshot().expect("snapshot stored");
    assert_eq!(stored.last_included_index, LogIndex::new(4));
    assert_eq!(leader.log.retained_len(), 0);

    leader_state.push(set("four", 4)).await.unwrap();
    leader_state.push(set("five", 5)).await.unwrap();
    assert_eq!(
        leader.log.retained_len(),
        2,
        "compaction bounds the retained tail"
    );

    let client = supervisor_peer_client("node2", "node1", &leader.supervisor);
    let follower = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    follower
        .supervisor
        .process_heartbeat(heartbeat(
            "node1",
            Term::new(1),
            LogIndex::new(6),
            Term::new(1),
            LogIndex::new(6),
        ))
        .await
        .unwrap();
    wait_until(|| {
        follower.log.last_index() == LogIndex::new(6)
            && follower.log.last_applied() == LogIndex::new(6)
            && follower.storage.get(key("five")).ok().flatten().is_some()
    })
    .await;
    wait_until(|| !follower.jobs.is_running(JobKey::LogReplication)).await;

    let installed = follower
        .log
        .snapshot()
        .expect("follower installed the leader snapshot");
    assert_eq!(installed.last_included_index, LogIndex::new(4));
    assert_eq!(follower.log.last_index(), LogIndex::new(6));
    assert_eq!(follower.log.commit_index(), LogIndex::new(6));
    assert_eq!(follower.log.last_applied(), LogIndex::new(6));
    assert_eq!(follower.log.retained_len(), 2);
    for (name, value) in [
        ("one", 1),
        ("two", 2),
        ("three", 3),
        ("four", 4),
        ("five", 5),
    ] {
        assert_eq!(
            follower.storage.get(key(name)).unwrap(),
            Some(Payload::Integer(value)),
            "missing value for [{name}] after snapshot catch-up"
        );
    }

    follower.jobs.shutdown().await;
    leader.jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn snapshot_job_compacts_once_the_threshold_is_reached() {
    let config = Arc::new(NodeConfig {
        election_timeout: (Duration::from_secs(10)..=Duration::from_secs(10)).into(),
        heartbeat_period: Duration::from_secs(5),
        replication_chunk_size: 1024,
        snapshot_threshold: 2,
        snapshot_interval: Duration::from_millis(100),
    });
    let fixture = leader_with(Behavior::approve(), config).await;
    fixture.supervisor.start().await.unwrap();
    settle().await;
    assert!(fixture.jobs.is_running(JobKey::Snapshot));

    let leader = expect_leader(&fixture.handle.load());
    leader.push(set("one", 1)).await.unwrap();
    leader.push(set("two", 2)).await.unwrap();
    leader.push(set("three", 3)).await.unwrap();
    assert!(fixture.log.snapshot().is_none());

    tokio::time::advance(Duration::from_millis(100)).await;
    settle().await;

    let stored = fixture
        .log
        .snapshot()
        .expect("threshold triggers a snapshot");
    assert_eq!(stored.last_included_index, LogIndex::new(4));
    assert_eq!(fixture.log.retained_len(), 0);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn snapshot_job_survives_role_transitions() {
    let fixture = leader_fixture().await;
    fixture.supervisor.start().await.unwrap();
    settle().await;
    assert!(fixture.jobs.is_running(JobKey::Snapshot));

    fixture
        .supervisor
        .step_down(node_id("node2"))
        .await
        .unwrap();
    settle().await;

    assert!(
        fixture.jobs.is_running(JobKey::Snapshot),
        "ordinary role transitions must not stop the snapshot job"
    );
    assert!(is_follower(&fixture.handle.load()));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_failed_compaction_keeps_the_old_snapshot_and_log() {
    let log = Arc::new(FakeLog::default());
    log.append_entry(Term::new(1), set("alpha", 1));
    log.advance_commit(LogIndex::new(1));
    log.advance_applied(LogIndex::new(1));
    log.fail_compact();
    let storage = Arc::new(FakeStorage::default());
    let client = cluster_client("node1", &[]);
    let state = follower_state("node1", log.clone(), storage, Arc::clone(&client));
    let (supervisor, jobs, _handle) = harness(
        Node::Follower(state),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );

    assert!(supervisor.snapshot().is_err());
    assert!(log.snapshot().is_none());
    assert_eq!(log.retained_len(), 1);
    assert_eq!(log.last_index(), LogIndex::new(1));

    jobs.shutdown().await;
}

#[tokio::test]
async fn a_stale_append_does_not_change_the_log_and_a_higher_term_advances_the_term() {
    let leader_peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node2",
        &[("leader", Arc::clone(&leader_peer), Behavior::approve())],
    );
    let fixture = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    let accepted = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(5),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: Vec::new(),
                leader_commit: LogIndex::new(0),
            },
        ))
        .await;
    assert!(accepted.payload.success);

    let stale = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(4),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: vec![LogEntry {
                    index: LogIndex::new(1),
                    term: Term::new(4),
                    command: set("stale", 1),
                }],
                leader_commit: LogIndex::new(1),
            },
        ))
        .await;
    assert!(!stale.payload.success);
    assert_eq!(stale.metadata.term, Term::new(5));
    assert_eq!(fixture.log.last_index(), LogIndex::new(0));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));

    let higher = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("new-leader"),
            Term::new(6),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: vec![LogEntry {
                    index: LogIndex::new(1),
                    term: Term::new(6),
                    command: set("new", 1),
                }],
                leader_commit: LogIndex::new(1),
            },
        ))
        .await;
    assert!(higher.payload.success);
    assert_eq!(higher.metadata.term, Term::new(6));
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(
        fixture.log.entry(LogIndex::new(1)).unwrap().term,
        Term::new(6)
    );
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(6));
    assert_eq!(follower.leader_id(), Some(&node_id("new-leader")));

    fixture.jobs.shutdown().await;
}

#[rstest]
#[case::same_term(Term::new(1), false, Term::new(2), None)]
#[case::higher_term(Term::new(5), true, Term::new(5), Some("new-leader"))]
#[tokio::test]
async fn an_append_entries_push_steps_a_leader_down(
    #[case] request_term: Term,
    #[case] expected_success: bool,
    #[case] expected_term: Term,
    #[case] expected_leader: Option<&str>,
) {
    let fixture = leader_fixture().await;

    let response = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("new-leader"),
            request_term,
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: Vec::new(),
                leader_commit: LogIndex::new(0),
            },
        ))
        .await;

    assert_eq!(response.payload.success, expected_success);
    assert_eq!(response.metadata.term, expected_term);
    let node = fixture.handle.load();
    let follower = expect_follower(&node);
    assert_eq!(follower.term(), expected_term);
    let expected_leader = expected_leader.map(node_id);
    assert_eq!(follower.leader_id(), expected_leader.as_ref());
    assert!(!fixture.jobs.is_running(JobKey::HeartbeatPooling));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_same_term_heartbeat_demotes_a_leader_and_advances_the_term() {
    let fixture = leader_fixture().await;
    assert!(is_leader(&fixture.handle.load()));

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "node2",
            Term::new(1),
            LogIndex::new(0),
            Term::new(0),
            LogIndex::new(0),
        ))
        .await
        .unwrap();

    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(
        follower.term(),
        Term::new(2),
        "a leader demotion must advance the term"
    );
    assert_eq!(
        follower.leader_id(),
        None,
        "the same-term sender is not a leader for the new term"
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_stale_log_request_is_rejected_and_a_higher_term_steps_the_leader_down() {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());
    leader.push(set("alpha", 1)).await.unwrap();
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));

    let stale = fixture
        .supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(0),
            LogReplicationRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                chunk_size: 10,
            },
        ))
        .await;
    assert!(!stale.payload.success);
    assert_eq!(stale.metadata.term, Term::new(1));
    assert!(is_leader(&fixture.handle.load()));
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));

    let higher = fixture
        .supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(5),
            LogReplicationRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                chunk_size: 10,
            },
        ))
        .await;
    assert!(!higher.payload.success);
    assert_eq!(higher.metadata.term, Term::new(5));
    let node = fixture.handle.load();
    let follower = expect_follower(&node);
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), None);
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_follower_does_not_accept_client_writes() {
    let fixture = plain_follower("node1");
    let follower = expect_follower(&fixture.handle.load());

    assert!(matches!(
        follower.push(set("alpha", 1)).await,
        Err(NodeStateError::NotLeader { .. })
    ));
    assert!(matches!(
        follower
            .push(Command::Update(key("alpha"), Utc::now()))
            .await,
        Err(NodeStateError::UnsupportedCommand { command: "Update" })
    ));
    assert!(matches!(
        follower.push(Command::Noop).await,
        Err(NodeStateError::UnsupportedCommand { command: "Noop" })
    ));
    assert!(follower.push(Command::Get(key("alpha"))).await.is_ok());
    assert_eq!(fixture.log.last_index(), LogIndex::new(0));

    fixture.jobs.shutdown().await;
}

#[rstest]
#[case::single_entry(&[("alpha", 1)])]
#[case::later_entries_untouched(&[("first", 1), ("second", 2)])]
#[tokio::test]
async fn a_failed_apply_stops_at_the_failing_entry_and_retries(#[case] commands: &[(&str, i64)]) {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(FakeStorage::default());
    let client = cluster_client("node1", &[]);
    let state = follower_state(
        "node1",
        log.clone(),
        Arc::clone(&storage) as Arc<dyn Storage>,
        Arc::clone(&client),
    );
    let (supervisor, jobs, _handle) = harness(
        Node::Follower(state),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );

    let entries: Vec<_> = commands
        .iter()
        .enumerate()
        .map(|(position, (name, value))| LogEntry {
            index: LogIndex::new(position as u64 + 1),
            term: Term::new(1),
            command: set(name, *value),
        })
        .collect();
    let last_index = LogIndex::new(commands.len() as u64);

    storage.fail_apply();
    let response = supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(1),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries,
                leader_commit: last_index,
            },
        ))
        .await;
    assert!(
        !response.payload.success,
        "the apply failure must fail the request"
    );
    assert_eq!(log.last_index(), last_index);
    assert_eq!(
        log.commit_index(),
        last_index,
        "the entries stay committed so a later attempt can retry"
    );
    assert_eq!(
        log.last_applied(),
        LogIndex::new(0),
        "the applied cursor must not pass the failing entry"
    );
    for &(name, _) in commands {
        assert_eq!(
            storage.get(key(name)).unwrap(),
            None,
            "[{name}] must not be applied past the failure"
        );
    }

    storage.allow_apply();
    supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            last_index,
            Term::new(1),
            last_index,
        ))
        .await
        .unwrap();

    assert_eq!(log.last_applied(), last_index);
    for &(name, value) in commands {
        assert_eq!(
            storage.get(key(name)).unwrap(),
            Some(Payload::Integer(value))
        );
    }

    jobs.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_leader_does_not_commit_before_the_quorum_reply() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[(
            "node2",
            Arc::clone(&peer),
            Behavior::delayed(Duration::from_millis(20)),
        )],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let leader = state.into_candidate().into_leader();
    let (_supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );
    let leader = expect_leader(&handle.load());
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });

    wait_until(|| peer.appends.load(Ordering::SeqCst) == 1).await;
    assert_eq!(
        log.last_index(),
        LogIndex::new(1),
        "the leader appended its entry"
    );
    assert_eq!(
        log.commit_index(),
        LogIndex::new(0),
        "the quorum reply is still in flight"
    );
    assert_eq!(log.last_applied(), LogIndex::new(0));
    assert_eq!(storage.get(key("alpha")).unwrap(), None);

    tokio::time::advance(Duration::from_millis(20)).await;
    settle().await;
    push.await.expect("push task panicked").unwrap();

    assert_eq!(log.commit_index(), LogIndex::new(1));
    assert_eq!(log.last_applied(), LogIndex::new(1));
    assert_eq!(
        storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    jobs.shutdown().await;
}

#[tokio::test]
async fn the_election_noop_commits_earlier_uncommitted_entries() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    log.append(Term::new(1), set("old", 1)).unwrap();

    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    // Learn term 1 without committing the entry that belongs to it.
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .unwrap();
    let leader = state.into_candidate().start_election().await.unwrap();
    let (_supervisor, jobs, handle) = harness(
        Node::Leader(leader),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );
    let leader = expect_leader(&handle.load());
    assert_eq!(leader.term(), Term::new(2));
    assert_eq!(log.entry(LogIndex::new(2)).unwrap().command, Command::Noop);
    assert_eq!(log.last_index(), LogIndex::new(2));
    assert_eq!(
        log.commit_index(),
        LogIndex::new(2),
        "committing the current-term no-op also commits the earlier entry"
    );
    assert_eq!(log.last_applied(), LogIndex::new(2));
    assert_eq!(storage.get(key("old")).unwrap(), Some(Payload::Integer(1)));
    assert_eq!(storage.get(key("new")).unwrap(), None);

    leader.push(set("new", 2)).await.unwrap();

    assert_eq!(log.last_index(), LogIndex::new(3));
    assert_eq!(log.commit_index(), LogIndex::new(3));
    assert_eq!(log.last_applied(), LogIndex::new(3));
    assert_eq!(storage.get(key("old")).unwrap(), Some(Payload::Integer(1)));
    assert_eq!(storage.get(key("new")).unwrap(), Some(Payload::Integer(2)));

    jobs.shutdown().await;
}

#[tokio::test]
async fn a_follower_applies_an_append_entries_push_once_the_leader_commit_covers_it() {
    let client = cluster_client("node2", &[]);
    let fixture = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    let response = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(1),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: vec![
                    LogEntry {
                        index: LogIndex::new(1),
                        term: Term::new(1),
                        command: set("alpha", 1),
                    },
                    LogEntry {
                        index: LogIndex::new(2),
                        term: Term::new(1),
                        command: set("beta", 2),
                    },
                ],
                leader_commit: LogIndex::new(2),
            },
        ))
        .await;

    assert!(response.payload.success);
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );
    assert_eq!(
        fixture.storage.get(key("beta")).unwrap(),
        Some(Payload::Integer(2))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_follower_rejects_a_mismatched_prefix_with_conflict_hints_and_starts_catch_up() {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let first = set("a", 1);
    log.append(Term::new(1), first.clone()).unwrap();
    log.append(Term::new(1), set("b", 2)).unwrap();
    log.advance_commit(LogIndex::new(1));
    log.advance_applied(LogIndex::new(1));
    storage.apply(&first).unwrap();

    let scripted = ScriptedFollower::new("leader");
    let client = scripted_client("leader", Arc::clone(&scripted));
    let mut state = follower_state(
        "follower",
        Arc::clone(&log) as Arc<dyn CommandLog>,
        Arc::clone(&storage) as Arc<dyn Storage>,
        Arc::clone(&client),
    );
    state
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            LogIndex::new(2),
            Term::new(1),
            LogIndex::new(1),
        ))
        .unwrap();
    assert_eq!(state.leader_id(), Some(&node_id("leader")));

    let (supervisor, jobs, _handle) = harness(
        Node::Follower(state),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );

    let response = supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("leader"),
            Term::new(1),
            AppendEntriesRequest {
                prev_index: LogIndex::new(1),
                prev_term: Term::new(9),
                entries: vec![LogEntry {
                    index: LogIndex::new(2),
                    term: Term::new(2),
                    command: set("replacement", 9),
                }],
                leader_commit: LogIndex::new(2),
            },
        ))
        .await;

    assert!(!response.payload.success);
    assert_eq!(response.payload.conflict_index, Some(LogIndex::new(1)));
    assert_eq!(response.payload.conflict_term, Some(Term::new(1)));
    assert_eq!(response.metadata.term, Term::new(1));
    assert_eq!(
        log.last_index(),
        LogIndex::new(2),
        "the rejected entry is not appended"
    );
    assert_eq!(log.last_term(), Term::new(1));
    assert_eq!(
        log.commit_index(),
        LogIndex::new(1),
        "a rejection does not advance commit"
    );
    assert_eq!(log.last_applied(), LogIndex::new(1));
    assert_eq!(storage.get(key("a")).unwrap(), Some(Payload::Integer(1)));
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "a rejected append still refreshes leader liveness"
    );

    wait_until(|| scripted.requests().len() == 1).await;
    let requests = scripted.requests();
    assert_eq!(
        requests[0].prev_index,
        LogIndex::new(2),
        "the rejected append starts the catch-up round"
    );
    assert_eq!(requests[0].prev_term, Term::new(1));
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;

    jobs.shutdown().await;
}

#[tokio::test]
async fn a_lagging_follower_truncates_an_uncommitted_suffix_when_the_leader_is_shorter() {
    let leader = leader_fixture().await;
    let leader_state = expect_leader(&leader.handle.load());
    let one = set("one", 1);
    let two = set("two", 2);
    leader_state.push(one.clone()).await.unwrap();
    leader_state.push(two.clone()).await.unwrap();
    assert_eq!(leader.log.last_index(), LogIndex::new(3));

    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    log.append(Term::new(1), Command::Noop).unwrap();
    log.append(Term::new(1), one.clone()).unwrap();
    log.append(Term::new(1), two.clone()).unwrap();
    log.append(Term::new(1), set("extra", 99)).unwrap();
    log.advance_commit(LogIndex::new(2));
    log.advance_applied(LogIndex::new(2));
    storage.apply(&one).unwrap();

    let client = supervisor_peer_client("node2", "node1", &leader.supervisor);
    let follower = follower_fixture(
        "node2",
        client,
        Arc::clone(&log),
        Arc::clone(&storage),
        long_config(),
    );

    follower
        .supervisor
        .process_heartbeat(heartbeat(
            "node1",
            Term::new(1),
            LogIndex::new(3),
            Term::new(1),
            LogIndex::new(3),
        ))
        .await
        .unwrap();
    wait_until(|| {
        follower.log.last_index() == LogIndex::new(3)
            && log.entry(LogIndex::new(4)).is_none()
            && !follower.jobs.is_running(JobKey::LogReplication)
    })
    .await;

    assert_eq!(log.last_index(), LogIndex::new(3));
    assert!(log.entry(LogIndex::new(4)).is_none());
    assert_eq!(
        log.entry(LogIndex::new(1)).unwrap().command,
        Command::Noop,
        "the election no-op prefix is preserved"
    );
    assert_eq!(
        log.entry(LogIndex::new(2)).unwrap().command,
        one,
        "the committed entry is preserved"
    );
    assert_eq!(log.commit_index(), LogIndex::new(3));
    assert_eq!(log.last_applied(), LogIndex::new(3));
    let second = log.entry(LogIndex::new(3)).unwrap();
    assert_eq!(second.term, Term::new(1));
    assert_eq!(second.command, two);
    assert_eq!(storage.get(key("extra")).unwrap(), None);
    assert_eq!(storage.get(key("two")).unwrap(), Some(Payload::Integer(2)));

    follower.jobs.shutdown().await;
    leader.jobs.shutdown().await;
}

#[rstest]
#[case::conflict_below_commit(LogIndex::new(2))]
#[case::leader_shorter_than_commit(LogIndex::new(1))]
#[tokio::test]
async fn a_catch_up_conflict_that_would_truncate_committed_entries_is_rejected(
    #[case] leader_last_index: LogIndex,
) {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    log.append(Term::new(1), set("committed", 1)).unwrap();
    log.append(Term::new(1), set("committed-2", 2)).unwrap();
    log.advance_commit(LogIndex::new(2));
    log.advance_applied(LogIndex::new(2));
    storage.apply(&set("committed", 1)).unwrap();
    storage.apply(&set("committed-2", 2)).unwrap();

    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue(LogReplicationResponse {
        success: false,
        entries: Vec::new(),
        leader_commit: LogIndex::new(2),
        conflict_index: Some(LogIndex::new(1)),
        conflict_term: Some(Term::new(1)),
        leader_last_index,
        leader_last_term: Term::new(2),
        snapshot: None,
    });
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::clone(&log),
        Arc::clone(&storage),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(2),
            Term::new(2),
            LogIndex::new(2),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(log.entry(LogIndex::new(1)).unwrap().term, Term::new(1));
    assert_eq!(log.entry(LogIndex::new(2)).unwrap().term, Term::new(1));
    assert_eq!(
        fixture.storage.get(key("committed")).unwrap(),
        Some(Payload::Integer(1))
    );
    assert_eq!(
        fixture.storage.get(key("committed-2")).unwrap(),
        Some(Payload::Integer(2))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_stale_heartbeat_does_not_advance_commit_or_change_the_log() {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    log.append(Term::new(1), set("one", 1)).unwrap();
    log.append(Term::new(1), set("two", 2)).unwrap();

    let scripted = ScriptedFollower::new("leader");
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::clone(&log),
        Arc::clone(&storage),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(2),
            Term::new(1),
            LogIndex::new(1),
        ))
        .await
        .unwrap();
    assert_eq!(log.commit_index(), LogIndex::new(1));
    assert_eq!(log.last_applied(), LogIndex::new(1));

    let error = fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "stale-leader",
            Term::new(1),
            LogIndex::new(2),
            Term::new(1),
            LogIndex::new(2),
        ))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SupervisorError::StaleHeartbeat {
            request_term,
            local_term
        } if request_term == Term::new(1) && local_term == Term::new(2)
    ));
    assert_eq!(log.last_index(), LogIndex::new(2));
    assert_eq!(
        log.commit_index(),
        LogIndex::new(1),
        "a stale heartbeat must not advance commit"
    );
    assert_eq!(log.last_applied(), LogIndex::new(1));
    assert_eq!(fixture.storage.get(key("two")).unwrap(), None);
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn snapshots_are_threshold_gated_and_can_be_forced_on_demand() {
    let fixture = leader_fixture().await;
    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        Some(LogIndex::new(1)),
        "the applied election no-op can be snapshotted even though it changed no KV state"
    );
    let noop_snapshot = fixture.log.snapshot().expect("no-op snapshot stored");
    assert_eq!(noop_snapshot.last_included_index, LogIndex::new(1));
    assert_eq!(noop_snapshot.last_included_term, Term::new(1));
    assert_eq!(fixture.log.retained_len(), 0);
    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        None,
        "nothing new has been applied since the no-op snapshot"
    );

    let leader = expect_leader(&fixture.handle.load());
    leader.push(set("one", 1)).await.unwrap();
    leader.push(set("two", 2)).await.unwrap();
    leader.push(set("three", 3)).await.unwrap();

    assert_eq!(
        fixture.supervisor.maybe_snapshot().unwrap(),
        None,
        "three applied entries are below the configured threshold"
    );
    assert_eq!(
        fixture
            .log
            .snapshot()
            .expect("the no-op snapshot is still stored")
            .last_included_index,
        LogIndex::new(1)
    );
    assert_eq!(fixture.log.retained_len(), 3);

    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        Some(LogIndex::new(4))
    );
    let stored = fixture.log.snapshot().expect("snapshot stored");
    assert_eq!(stored.last_included_index, LogIndex::new(4));
    assert_eq!(stored.last_included_term, Term::new(1));
    assert_eq!(fixture.log.retained_len(), 0);

    assert_eq!(fixture.supervisor.maybe_snapshot().unwrap(), None);
    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        None,
        "a second snapshot has no newly applied entries"
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn maybe_snapshot_takes_a_snapshot_at_the_threshold_boundary() {
    let config = Arc::new(NodeConfig {
        election_timeout: (Duration::from_secs(10)..=Duration::from_secs(10)).into(),
        heartbeat_period: Duration::from_secs(5),
        replication_chunk_size: 1024,
        snapshot_threshold: 2,
        snapshot_interval: Duration::from_secs(3600),
    });
    let fixture = leader_with(Behavior::approve(), config).await;
    let leader = expect_leader(&fixture.handle.load());

    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        Some(LogIndex::new(1))
    );

    leader.push(set("one", 1)).await.unwrap();
    assert_eq!(fixture.supervisor.maybe_snapshot().unwrap(), None);
    leader.push(set("two", 2)).await.unwrap();

    assert_eq!(
        fixture.supervisor.maybe_snapshot().unwrap(),
        Some(LogIndex::new(3)),
        "applied - snapshot == threshold triggers a snapshot"
    );
    assert_eq!(
        fixture
            .log
            .snapshot()
            .expect("snapshot stored")
            .last_included_index,
        LogIndex::new(3)
    );
    assert_eq!(fixture.log.retained_len(), 0);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_stale_catch_up_response_is_not_applied() {
    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue_with_term(
        Term::new(1),
        LogReplicationResponse {
            success: true,
            entries: vec![LogEntry {
                index: LogIndex::new(1),
                term: Term::new(1),
                command: set("stale", 1),
            }],
            leader_commit: LogIndex::new(1),
            conflict_index: None,
            conflict_term: None,
            leader_last_index: LogIndex::new(1),
            leader_last_term: Term::new(1),
            snapshot: None,
        },
    );
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(1),
            Term::new(1),
            LogIndex::new(1),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(
        fixture.log.last_index(),
        LogIndex::new(0),
        "a stale response must not append entries"
    );
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(0));
    assert_eq!(fixture.storage.get(key("stale")).unwrap(), None);
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_higher_term_catch_up_response_raises_the_local_term() {
    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue_with_term(
        Term::new(2),
        LogReplicationResponse {
            success: false,
            entries: Vec::new(),
            leader_commit: LogIndex::new(0),
            conflict_index: None,
            conflict_term: None,
            leader_last_index: LogIndex::new(1),
            leader_last_term: Term::new(1),
            snapshot: None,
        },
    );
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            LogIndex::new(1),
            Term::new(1),
            LogIndex::new(0),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(fixture.log.last_index(), LogIndex::new(0));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(
        follower.term(),
        Term::new(2),
        "a catch-up response's higher term is merged"
    );
    assert_eq!(follower.leader_id(), Some(&node_id("leader")));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_failed_snapshot_install_restores_the_previous_storage() {
    let log = Arc::new(FakeLog::default());
    let storage = Arc::new(FakeStorage::default());
    storage.apply(&set("kept", 1)).unwrap();

    let source = InMemoryStorage::default();
    source.apply(&set("from-snapshot", 2)).unwrap();
    let snapshot = LogSnapshot {
        last_included_index: LogIndex::new(3),
        last_included_term: Term::new(1),
        data: source.snapshot().unwrap(),
    };
    log.fail_install_snapshot();

    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue_snapshot(snapshot, LogIndex::new(3), LogIndex::new(3), Term::new(1));
    let client = scripted_client("leader", Arc::clone(&scripted));
    let state = follower_state(
        "follower",
        Arc::clone(&log) as Arc<dyn CommandLog>,
        Arc::clone(&storage) as Arc<dyn Storage>,
        Arc::clone(&client),
    );
    let (supervisor, jobs, _handle) = harness(
        Node::Follower(state),
        test_registry(),
        long_config(),
        client,
        Arc::clone(&log) as Arc<dyn CommandLog>,
    );

    supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(1),
            LogIndex::new(3),
            Term::new(1),
            LogIndex::new(3),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(log.snapshot(), None);
    assert_eq!(log.last_index(), LogIndex::new(0));
    assert_eq!(log.commit_index(), LogIndex::new(0));
    assert_eq!(log.last_applied(), LogIndex::new(0));
    assert_eq!(
        storage.get(key("kept")).unwrap(),
        Some(Payload::Integer(1)),
        "the previous storage is restored when installation fails"
    );
    assert_eq!(storage.get(key("from-snapshot")).unwrap(), None);

    jobs.shutdown().await;
}

#[tokio::test]
async fn a_catch_up_refuses_a_stale_snapshot_without_touching_storage() {
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let one = set("one", 1);
    let two = set("two", 2);
    log.append(Term::new(1), one.clone()).unwrap();
    log.append(Term::new(1), two.clone()).unwrap();
    log.advance_commit(LogIndex::new(2));
    log.advance_applied(LogIndex::new(2));
    storage.apply(&one).unwrap();
    storage.apply(&two).unwrap();

    let source = InMemoryStorage::default();
    source.apply(&set("stale", 9)).unwrap();
    let snapshot = LogSnapshot {
        last_included_index: LogIndex::new(1),
        last_included_term: Term::new(1),
        data: source.snapshot().unwrap(),
    };
    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue_snapshot(snapshot, LogIndex::new(1), LogIndex::new(2), Term::new(2));
    let client = scripted_client("leader", Arc::clone(&scripted));
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::clone(&log),
        Arc::clone(&storage),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(2),
            Term::new(2),
            LogIndex::new(2),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(fixture.log.snapshot(), None);
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(log.entry(LogIndex::new(1)).unwrap().command, one);
    assert_eq!(log.entry(LogIndex::new(2)).unwrap().command, two);
    assert_eq!(
        fixture.storage.get(key("one")).unwrap(),
        Some(Payload::Integer(1))
    );
    assert_eq!(
        fixture.storage.get(key("two")).unwrap(),
        Some(Payload::Integer(2))
    );
    assert_eq!(fixture.storage.get(key("stale")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[rstest]
#[case::same_term(Term::new(1))]
#[case::lower_term(Term::new(0))]
#[tokio::test]
async fn a_leader_denies_votes_at_its_own_or_lower_term_and_stays_leader(
    #[case] request_term: Term,
) {
    let fixture = leader_fixture().await;

    let response = fixture
        .supervisor
        .process_vote(vote_request("node2", request_term))
        .await
        .unwrap();

    assert!(!response.payload.voted);
    assert_eq!(response.metadata.term, Term::new(1));
    assert_eq!(response.metadata.node_id, node_id("node1"));
    assert!(is_leader(&fixture.handle.load()));
    assert_eq!(node_term(&fixture.handle.load()), Term::new(1));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_leader_returns_its_snapshot_for_a_mismatched_snapshot_boundary() {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());
    leader.push(set("one", 1)).await.unwrap();
    leader.push(set("two", 2)).await.unwrap();
    leader.push(set("three", 3)).await.unwrap();
    assert_eq!(
        fixture.supervisor.snapshot().unwrap(),
        Some(LogIndex::new(4))
    );
    let stored = fixture.log.snapshot().expect("snapshot stored");

    let response = fixture
        .supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(1),
            LogReplicationRequest {
                prev_index: LogIndex::new(4),
                prev_term: Term::new(99),
                chunk_size: 10,
            },
        ))
        .await;

    assert!(!response.payload.success);
    assert_eq!(response.payload.snapshot, Some(stored));
    assert!(response.payload.entries.is_empty());
    assert_eq!(response.payload.leader_last_index, LogIndex::new(4));
    assert_eq!(response.payload.leader_last_term, Term::new(1));
    assert_eq!(response.payload.leader_commit, LogIndex::new(4));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_leader_reports_a_conflict_for_a_mismatched_prev_term() {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());
    leader.push(set("one", 1)).await.unwrap();
    leader.push(set("two", 2)).await.unwrap();

    let response = fixture
        .supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(1),
            LogReplicationRequest {
                prev_index: LogIndex::new(1),
                prev_term: Term::new(9),
                chunk_size: 10,
            },
        ))
        .await;

    assert!(!response.payload.success);
    assert_eq!(response.payload.conflict_index, Some(LogIndex::new(1)));
    assert_eq!(response.payload.conflict_term, Some(Term::new(1)));
    assert_eq!(response.payload.leader_last_index, LogIndex::new(3));
    assert_eq!(response.payload.leader_last_term, Term::new(1));
    assert!(response.payload.entries.is_empty());
    assert!(response.payload.snapshot.is_none());

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_leader_returns_at_most_the_requested_chunk_size() {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());
    for position in 1..=5 {
        leader.push(set("k", position)).await.unwrap();
    }
    let request = |prev_index: LogIndex, prev_term: Term| {
        ClusterMessage::new(
            node_id("node2"),
            Term::new(1),
            LogReplicationRequest {
                prev_index,
                prev_term,
                chunk_size: 2,
            },
        )
    };

    let first = fixture
        .supervisor
        .handle_log_request(request(LogIndex::new(0), Term::new(0)))
        .await;
    assert!(first.payload.success);
    assert_eq!(
        first
            .payload
            .entries
            .iter()
            .map(|entry| entry.index.as_u64())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(first.payload.leader_last_index, LogIndex::new(6));
    assert_eq!(first.payload.leader_commit, LogIndex::new(6));

    let second = fixture
        .supervisor
        .handle_log_request(request(LogIndex::new(2), Term::new(1)))
        .await;
    assert_eq!(
        second
            .payload
            .entries
            .iter()
            .map(|entry| entry.index.as_u64())
            .collect::<Vec<_>>(),
        vec![3, 4]
    );

    let third = fixture
        .supervisor
        .handle_log_request(request(LogIndex::new(4), Term::new(1)))
        .await;
    assert_eq!(
        third
            .payload
            .entries
            .iter()
            .map(|entry| entry.index.as_u64())
            .collect::<Vec<_>>(),
        vec![5, 6]
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_catch_up_round_stops_when_the_leader_makes_no_progress() {
    let scripted = ScriptedFollower::new("leader");
    scripted.enqueue(LogReplicationResponse {
        success: true,
        entries: Vec::new(),
        leader_commit: LogIndex::new(0),
        conflict_index: None,
        conflict_term: None,
        leader_last_index: LogIndex::new(2),
        leader_last_term: Term::new(2),
        snapshot: None,
    });
    let client = scripted_client("leader", Arc::clone(&scripted));
    let log = Arc::new(InMemoryCommandLog::default());
    log.append(Term::new(1), set("one", 1)).unwrap();
    let fixture = follower_fixture(
        "follower",
        client,
        Arc::clone(&log),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "leader",
            Term::new(2),
            LogIndex::new(2),
            Term::new(2),
            LogIndex::new(0),
        ))
        .await
        .unwrap();
    wait_until(|| scripted.requests().len() == 1).await;
    wait_until(|| !fixture.jobs.is_running(JobKey::LogReplication)).await;

    assert_eq!(
        fixture.log.last_index(),
        LogIndex::new(1),
        "no entries were appended"
    );
    assert_eq!(fixture.log.last_term(), Term::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    assert_eq!(
        scripted.requests().len(),
        1,
        "the round stops instead of repeating the same request"
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_voter_that_grants_a_vote_accepts_the_winners_same_term_heartbeat_and_append() {
    let leader_peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node2",
        &[("node1", Arc::clone(&leader_peer), Behavior::approve())],
    );
    let fixture = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    let vote = fixture
        .supervisor
        .process_vote(vote_request("node1", Term::new(2)))
        .await
        .unwrap();
    assert!(vote.payload.voted);
    assert_eq!(vote.metadata.term, Term::new(2));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), None);

    let append = fixture
        .supervisor
        .process_append_entries(ClusterMessage::new(
            node_id("node1"),
            Term::new(2),
            AppendEntriesRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                entries: vec![LogEntry {
                    index: LogIndex::new(1),
                    term: Term::new(2),
                    command: set("greeting", 42),
                }],
                leader_commit: LogIndex::new(0),
            },
        ))
        .await;
    assert!(
        append.payload.success,
        "the winner's same-term append must be accepted after the vote"
    );
    assert_eq!(append.metadata.term, Term::new(2));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("node1")));
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(
        fixture.log.entry(LogIndex::new(1)).unwrap().term,
        Term::new(2)
    );
    assert_eq!(fixture.log.commit_index(), LogIndex::new(0));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(0));

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "node1",
            Term::new(2),
            LogIndex::new(1),
            Term::new(2),
            LogIndex::new(1),
        ))
        .await
        .unwrap();

    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(
        fixture.storage.get(key("greeting")).unwrap(),
        Some(Payload::Integer(42))
    );
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(follower.leader_id(), Some(&node_id("node1")));

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_same_term_winner_replaces_an_old_lower_term_leader() {
    let old_leader = Arc::new(Counters::default());
    let new_leader = Arc::new(Counters::default());
    let client = cluster_client(
        "node2",
        &[
            ("old-leader", Arc::clone(&old_leader), Behavior::approve()),
            ("node1", Arc::clone(&new_leader), Behavior::approve()),
        ],
    );
    let fixture = follower_fixture(
        "node2",
        client,
        Arc::new(InMemoryCommandLog::default()),
        Arc::new(InMemoryStorage::default()),
        long_config(),
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "old-leader",
            Term::new(1),
            LogIndex::new(0),
            Term::new(0),
            LogIndex::new(0),
        ))
        .await
        .unwrap();
    assert_eq!(
        expect_follower(&fixture.handle.load()).leader_id(),
        Some(&node_id("old-leader"))
    );

    let vote = fixture
        .supervisor
        .process_vote(vote_request("node1", Term::new(2)))
        .await
        .unwrap();
    assert!(vote.payload.voted);
    assert_eq!(vote.metadata.term, Term::new(2));
    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(
        follower.leader_id(),
        Some(&node_id("old-leader")),
        "a vote request is not a leader message"
    );

    fixture
        .supervisor
        .process_heartbeat(heartbeat(
            "node1",
            Term::new(2),
            LogIndex::new(0),
            Term::new(0),
            LogIndex::new(0),
        ))
        .await
        .unwrap();

    let follower = expect_follower(&fixture.handle.load());
    assert_eq!(follower.term(), Term::new(2));
    assert_eq!(
        follower.leader_id(),
        Some(&node_id("node1")),
        "the same-term winner must replace the lower-term leader"
    );

    fixture.jobs.shutdown().await;
}

#[derive(Clone, Copy)]
enum LeaderTermAdvance {
    DetachedVote,
    SupervisorStepDown,
}

#[rstest]
#[case::detached_higher_term_vote(LeaderTermAdvance::DetachedVote)]
#[case::supervisor_step_down(LeaderTermAdvance::SupervisorStepDown)]
#[tokio::test]
async fn a_leader_handle_cannot_write_after_the_shared_term_advances(
    #[case] advance: LeaderTermAdvance,
) {
    let fixture = leader_fixture().await;
    let leader = expect_leader(&fixture.handle.load());

    match advance {
        LeaderTermAdvance::DetachedVote => {
            let detached = leader.clone().into_follower(node_id("node2"));
            detached
                .process_vote(vote_request("node2", Term::new(2)))
                .unwrap();
            assert_eq!(detached.term(), Term::new(2));
            assert!(
                is_leader(&fixture.handle.load()),
                "the supervisor has not transitioned the role yet"
            );
        }
        LeaderTermAdvance::SupervisorStepDown => {
            fixture
                .supervisor
                .step_down(node_id("node2"))
                .await
                .unwrap();
            assert!(is_follower(&fixture.handle.load()));
        }
    }

    let error = leader.push(set("alpha", 1)).await.unwrap_err();
    assert!(matches!(
        error,
        NodeStateError::TermChanged { expected, current }
            if expected == Term::new(1) && current == Term::new(2)
    ));
    assert_eq!(fixture.peer.appends.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.log.last_index(), LogIndex::new(1));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));
    assert_eq!(fixture.storage.get(key("alpha")).unwrap(), None);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn a_leader_serves_a_consistent_log_response_while_a_write_is_in_flight() {
    let fixture = leader_with(Behavior::delayed(Duration::from_millis(20)), long_config()).await;
    let leader = expect_leader(&fixture.handle.load());
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });

    wait_until(|| fixture.peer.appends.load(Ordering::SeqCst) == 2).await;
    assert_eq!(fixture.log.last_index(), LogIndex::new(2));
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));

    let response = fixture
        .supervisor
        .handle_log_request(ClusterMessage::new(
            node_id("node2"),
            Term::new(1),
            LogReplicationRequest {
                prev_index: LogIndex::new(0),
                prev_term: Term::new(0),
                chunk_size: 10,
            },
        ))
        .await;

    assert!(response.payload.success);
    assert_eq!(response.payload.leader_last_index, LogIndex::new(2));
    assert_eq!(response.payload.leader_last_term, Term::new(1));
    assert_eq!(response.payload.leader_commit, LogIndex::new(1));
    assert_eq!(response.payload.entries.len(), 2);
    assert_eq!(response.payload.entries[0].index, LogIndex::new(1));
    assert_eq!(response.payload.entries[0].command, Command::Noop);
    assert_eq!(response.payload.entries[0].term, Term::new(1));
    assert_eq!(
        response.payload.leader_last_index,
        response.payload.entries.last().unwrap().index,
        "the response must describe one consistent log state"
    );

    push.await.expect("push task panicked").unwrap();
    assert_eq!(fixture.log.commit_index(), LogIndex::new(2));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(2));
    assert_eq!(
        fixture.storage.get(key("alpha")).unwrap(),
        Some(Payload::Integer(1))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_term_advance_waits_for_an_in_flight_commit() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::approve())],
    );
    let log = Arc::new(FakeLog::default());
    let state = follower_state(
        "node1",
        log.clone(),
        Arc::new(FakeStorage::default()),
        Arc::clone(&client),
    );
    let leader = state.into_candidate().start_election().await.unwrap();
    let (supervisor, jobs, handle) = harness(
        Node::Leader(leader.clone()),
        test_registry(),
        long_config(),
        client,
        log.clone(),
    );

    let gate = AdvanceCommitGate::new();
    log.block_next_advance_commit(Arc::clone(&gate));
    let push = tokio::spawn(async move { leader.push(set("alpha", 1)).await });
    gate.wait_until_entered().await;

    let mut step_down = tokio::spawn({
        let supervisor = Arc::clone(&supervisor);
        async move { supervisor.step_down(node_id("node2")).await }
    });
    let step_down_finished = tokio::time::timeout(Duration::from_millis(50), &mut step_down)
        .await
        .is_ok();
    assert!(
        !step_down_finished,
        "a demotion must wait for the in-flight commit instead of changing the term under it"
    );
    assert_eq!(
        expect_leader(&handle.load()).term(),
        Term::new(1),
        "the shared term must not advance while the write owns the apply lock"
    );

    gate.release();
    push.await.expect("push task panicked").unwrap();
    step_down.await.expect("step-down task panicked").unwrap();

    assert!(is_follower(&handle.load()));
    assert_eq!(expect_follower(&handle.load()).term(), Term::new(2));
    assert_eq!(log.commit_index(), LogIndex::new(2));
    assert_eq!(log.last_applied(), LogIndex::new(2));
    jobs.shutdown().await;
}
