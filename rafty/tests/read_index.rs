//! Linearizable read-index protocol: quorum confirmation, current-term commit,
//! isolation, and term changes during a read.

mod support;

use chrono::Utc;
use rafty::job::registry::JobRegistry;
use rafty::log::{CommandLog, InMemoryCommandLog};
use rafty::node_state::{Node, NodeStateError};
use rafty::storage::{InMemoryStorage, Storage};
use rafty::supervisor::{NodeConfig, NodeSupervisor};
use rafty::transport::model::command::{Command, Payload};
use rafty::transport::model::{Key, LogIndex, Term};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::*;

fn long_config() -> Arc<NodeConfig> {
    Arc::new(NodeConfig {
        election_timeout: (Duration::from_secs(10)..=Duration::from_secs(10)).into(),
        heartbeat_interval: Duration::from_secs(5),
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

/// Builds a leader in `term` for a node whose log is empty.
fn empty_leader(peers: &[(&str, Arc<Counters>, Behavior)], term: Term) -> LeaderFixture {
    let client = cluster_client("node1", peers);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), client);
    state
        .process_vote(vote_request("node2", term))
        .expect("node2 is a configured voter");
    let leader = state.into_candidate().into_leader();
    finish(Node::Leader(leader), log, storage)
}

/// Builds a leader in `term` whose log already has one committed and applied
/// entry from that term. This is the state a leader reaches after its election
/// no-op (or a first write) commits; the fixture seeds it directly so tests can
/// concentrate on the read barrier rather than on the write path.
fn committed_leader(peers: &[(&str, Arc<Counters>, Behavior)], term: Term) -> LeaderFixture {
    let client = cluster_client("node1", peers);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let command = set("stored", 7);
    let index = log
        .append(term, command.clone())
        .expect("the fixture append must succeed");
    log.advance_commit(index);
    log.advance_applied(index);
    storage
        .apply(&command)
        .expect("the fixture apply must succeed");
    let state = follower_state("node1", log.clone(), storage.clone(), client);
    state
        .process_vote(vote_request("node2", term))
        .expect("node2 is a configured voter");
    let leader = state.into_candidate().into_leader();
    finish(Node::Leader(leader), log, storage)
}

fn finish(node: Node, log: Arc<InMemoryCommandLog>, storage: Arc<InMemoryStorage>) -> LeaderFixture {
    let (supervisor, jobs, handle) = harness(node, test_registry(), long_config());
    LeaderFixture {
        supervisor,
        jobs,
        handle,
        log,
        storage,
    }
}

#[tokio::test]
async fn read_index_confirms_leadership_with_a_quorum_and_returns_the_commit_index() {
    let peer = Arc::new(Counters::default());
    let fixture = empty_leader(&[("node2", Arc::clone(&peer), Behavior::approve())], Term::new(1));
    let leader = expect_leader(&fixture.handle.load());

    // The first write commits a current-term entry and advances the applied cursor.
    leader
        .push(set("alpha", 1))
        .await
        .expect("the write must commit");
    assert_eq!(fixture.log.commit_index(), LogIndex::new(1));
    assert_eq!(fixture.log.last_applied(), LogIndex::new(1));

    let read_index = leader
        .read_index()
        .await
        .expect("a quorum must confirm leadership");
    assert_eq!(read_index, LogIndex::new(1));
    assert_eq!(fixture.log.last_index(), LogIndex::new(1), "a read must not append");
    assert_eq!(
        peer.heartbeats.load(Ordering::SeqCst),
        1,
        "the barrier must perform one heartbeat round"
    );
    assert!(
        peer.terms().iter().all(|term| *term == Term::new(1)),
        "every call must carry the elected term: {:?}",
        peer.terms()
    );
    assert_eq!(
        leader
            .linearizable_get(key("alpha"))
            .await
            .expect("the read must succeed"),
        Some(Payload::Integer(1))
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn read_index_requires_a_committed_entry_from_the_current_term() {
    let peer = Arc::new(Counters::default());
    let fixture = empty_leader(&[("node2", Arc::clone(&peer), Behavior::approve())], Term::new(1));
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .read_index()
        .await
        .expect_err("an inherited commit index is not enough for a linearizable read");
    assert!(
        matches!(
            error,
            NodeStateError::ReadIndexNotReady { term, commit_index }
                if term == Term::new(1) && commit_index == LogIndex::default()
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        peer.heartbeats.load(Ordering::SeqCst),
        0,
        "the guard must reject before contacting peers"
    );

    // A later write commits an entry from the leader's term, making reads safe.
    leader
        .push(set("alpha", 1))
        .await
        .expect("the write must commit");
    assert_eq!(
        leader
            .read_index()
            .await
            .expect("the read barrier must now succeed"),
        LogIndex::new(1)
    );
    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 1);

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn read_index_applies_the_committed_prefix_before_serving_a_read() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client("node1", &[("node2", Arc::clone(&peer), Behavior::approve())]);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let command = set("pending", 11);
    let index = log
        .append(Term::new(1), command.clone())
        .expect("the fixture append must succeed");
    log.advance_commit(index);
    assert_eq!(
        log.last_applied(),
        LogIndex::default(),
        "the fixture starts with a committed but unapplied entry"
    );
    let state = follower_state("node1", log.clone(), storage.clone(), client);
    state
        .process_vote(vote_request("node2", Term::new(1)))
        .expect("node2 is a configured voter");
    let leader = state.into_candidate().into_leader();
    let (_supervisor, jobs, handle) = harness(Node::Leader(leader), test_registry(), long_config());
    let leader = expect_leader(&handle.load());

    let read_index = leader
        .read_index()
        .await
        .expect("the barrier must apply the committed prefix");
    assert_eq!(read_index, LogIndex::new(1));
    assert_eq!(
        log.last_applied(),
        LogIndex::new(1),
        "the read barrier must wait until local apply covers the read index"
    );
    assert_eq!(storage.get(key("pending")).unwrap(), Some(Payload::Integer(11)));
    assert_eq!(
        leader
            .linearizable_get(key("pending"))
            .await
            .expect("the read must succeed"),
        Some(Payload::Integer(11))
    );

    jobs.shutdown().await;
}

#[tokio::test]
async fn isolated_leader_returns_a_typed_error_instead_of_a_stale_value() {
    let peer = Arc::new(Counters::default());
    let fixture = committed_leader(&[("node2", Arc::clone(&peer), Behavior::hanging())], Term::new(1));
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .linearizable_get(key("stored"))
        .await
        .expect_err("a leader that cannot confirm a quorum must not serve a read");
    assert!(
        matches!(
            error,
            NodeStateError::Cluster(rafty::remote_node::ClusterClientError::RemoteCallFailed(
                rafty::remote_node::RemoteCallError::Timeout(_)
            ))
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        fixture.storage.get(key("stored")).unwrap(),
        Some(Payload::Integer(7)),
        "the stale local value must not have been returned to the client"
    );
    assert!(is_leader(&fixture.handle.load()), "a timeout alone does not demote");

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn read_index_steps_down_when_a_peer_reports_a_higher_term() {
    let peer = Arc::new(Counters::default());
    let fixture = committed_leader(
        &[("node2", Arc::clone(&peer), Behavior::reporting_term(Term::new(9)))],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let error = leader
        .linearizable_get(key("stored"))
        .await
        .expect_err("a newer term must defeat the old leader's read");
    assert!(
        matches!(
            error,
            NodeStateError::TermChanged { expected, current }
                if expected == Term::new(1) && current == Term::new(9)
        ),
        "unexpected error: {error:?}"
    );
    let stored = fixture.handle.load();
    let follower = expect_follower(&stored);
    assert_eq!(follower.term(), Term::new(9));
    assert_eq!(
        fixture.log.last_applied(),
        LogIndex::new(1),
        "the read must not advance apply"
    );

    fixture.jobs.shutdown().await;
}

#[tokio::test]
async fn read_index_rejects_a_term_change_while_the_heartbeat_round_is_in_flight() {
    let peer = Arc::new(Counters::default());
    let fixture = committed_leader(
        &[("node2", Arc::clone(&peer), Behavior::delayed(Duration::from_millis(20)))],
        Term::new(1),
    );
    let leader = expect_leader(&fixture.handle.load());

    let read = tokio::spawn(async move { leader.read_index().await });
    wait_until(|| peer.heartbeats.load(Ordering::SeqCst) > 0).await;

    // A higher-term vote arrives while the heartbeat round is still awaiting
    // its responses. The vote is answered against the current log and steps the
    // leader down; the in-flight read must then fail its term fence.
    fixture
        .supervisor
        .process_vote(vote_request("node2", Term::new(5)))
        .await
        .expect("the vote must be processed");

    let error = read
        .await
        .expect("the read task must not panic")
        .expect_err("a read from a leader that lost its term must fail");
    assert!(
        matches!(
            error,
            NodeStateError::TermChanged { expected, current }
                if expected == Term::new(1) && current == Term::new(5)
        ),
        "unexpected error: {error:?}"
    );
    let stored = fixture.handle.load();
    let follower = expect_follower(&stored);
    assert_eq!(follower.term(), Term::new(5));
    assert_eq!(follower.leader_id(), None);

    fixture.jobs.shutdown().await;
}
