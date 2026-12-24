//! Quorum and broadcast semantics of [`rafty::remote_node::ClusterClient`].

mod support;

use rafty::transport::model::common::HeartbeatRequest;
use rafty::transport::model::log::{AppendEntriesRequest, LogReplicationRequest};
use rafty::transport::model::{ClusterMessage, LogIndex, Term};
use support::*;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::timeout;

fn heartbeat(from: &str) -> ClusterMessage<HeartbeatRequest> {
    ClusterMessage::new(
        node_id(from),
        Term::new(1),
        HeartbeatRequest {
            last_index: LogIndex::default(),
            last_term: Term::default(),
            commit_index: LogIndex::default(),
        },
    )
}

fn append_request(from: &str) -> ClusterMessage<AppendEntriesRequest> {
    ClusterMessage::new(
        node_id(from),
        Term::new(1),
        AppendEntriesRequest {
            prev_index: LogIndex::default(),
            prev_term: Term::default(),
            entries: Vec::new(),
            leader_commit: LogIndex::default(),
        },
    )
}

#[tokio::test]
async fn single_node_cluster_reach_quorum_with_itself() {
    let term = AtomicU64::new(1);
    let client = cluster_client("node1", &[]);

    assert!(client.heartbeat(heartbeat("node1")).await.is_ok());
    assert!(
        client
            .ask_for_vote(&term, vote_request("node1", Term::new(1)))
            .await
            .is_ok()
    );
    assert!(client.append_entries(append_request("node1")).await.is_ok());
}

#[tokio::test]
async fn a_single_peer_is_enough_for_a_two_node_cluster() {
    let peer = Arc::new(Counters::default());
    let client = cluster_client("node1", &[("node2", peer.clone(), Behavior::approve())]);

    client.heartbeat(heartbeat("node1")).await.unwrap();

    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn heartbeat_reaches_every_peer() {
    let peer_a = Arc::new(Counters::default());
    let peer_b = Arc::new(Counters::default());
    let peer_c = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", peer_a.clone(), Behavior::approve()),
            ("node3", peer_b.clone(), Behavior::approve()),
            ("node4", peer_c.clone(), Behavior::approve()),
        ],
    );

    client.heartbeat(heartbeat("node1")).await.unwrap();

    assert_eq!(peer_a.heartbeats.load(Ordering::SeqCst), 1);
    assert_eq!(peer_b.heartbeats.load(Ordering::SeqCst), 1);
    assert_eq!(peer_c.heartbeats.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_in_flight_broadcast_does_not_hold_the_peer_map_lock() {
    let peer = Arc::new(Counters::default());
    let (client, peer_map) = cluster_client_with_peer_map(
        "node1",
        &[("node2", Arc::clone(&peer), Behavior::hanging())],
    );

    let call = tokio::spawn(async move { client.heartbeat(heartbeat("node1")).await });
    wait_until(|| peer.heartbeats.load(Ordering::SeqCst) == 1).await;

    assert!(
        peer_map.try_get_mut(&node_id("node2")).is_present(),
        "an in-flight RPC must not keep a peer-map shard locked"
    );
    let _ = call.await.expect("broadcast task panicked");
}

#[tokio::test]
async fn vote_quorum_ignores_no_votes() {
    let term = AtomicU64::new(1);
    let peer = Arc::new(Counters::default());
    let peer_2 = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", peer.clone(), Behavior::reject()),
            ("node3", peer_2.clone(), Behavior::reject()),
        ],
    );

    let result = client
        .ask_for_vote(&term, vote_request("node1", Term::new(1)))
        .await;

    assert!(
        result.is_err(),
        "a candidate must not win an election without yes-votes"
    );
}

#[tokio::test]
#[ignore = "local node should be absent in configuration"]
async fn the_local_node_is_never_contacted() {
    let local = Arc::new(Counters::default());
    let peer = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node1", local.clone(), Behavior::approve()),
            ("node2", peer.clone(), Behavior::approve()),
        ],
    );

    client.heartbeat(heartbeat("node1")).await.unwrap();

    assert_eq!(local.total(), 0);
    assert_eq!(peer.heartbeats.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn quorum_does_not_wait_for_a_hung_peer() {
    let healthy = Arc::new(Counters::default());
    let hung = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", healthy.clone(), Behavior::approve()),
            ("node3", hung.clone(), Behavior::hanging()),
        ],
    );

    let result = timeout(
        Duration::from_millis(100),
        client.append_entries(append_request("node1")),
    )
    .await;

    assert!(
        result.is_ok(),
        "a hung peer must not block an already-formed quorum"
    );
}

#[tokio::test]
async fn five_node_quorum_needs_two_remote_votes() {
    let approval_a = Arc::new(Counters::default());
    let approval_b = Arc::new(Counters::default());
    let hung_a = Arc::new(Counters::default());
    let hung_b = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", approval_a.clone(), Behavior::approve()),
            ("node3", approval_b.clone(), Behavior::approve()),
            ("node4", hung_a.clone(), Behavior::hanging()),
            ("node5", hung_b.clone(), Behavior::hanging()),
        ],
    );

    let result = timeout(
        Duration::from_millis(100),
        client.append_entries(append_request("node1")),
    )
    .await;

    assert!(
        result.is_ok(),
        "two remote acknowledgements plus the leader form a majority of five"
    );
    assert_eq!(approval_a.appends.load(Ordering::SeqCst), 1);
    assert_eq!(approval_b.appends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broadcast_without_quorum_terminates() {
    let approvals: Vec<_> = (0..3).map(|_| Arc::new(Counters::default())).collect();
    let hung_a = Arc::new(Counters::default());
    let hung_b = Arc::new(Counters::default());
    let hung_c = Arc::new(Counters::default());
    let client = cluster_client(
        "node1",
        &[
            ("node2", approvals[0].clone(), Behavior::approve()),
            ("node3", hung_a, Behavior::hanging()),
            ("node4", hung_b, Behavior::hanging()),
            ("node5", hung_c, Behavior::hanging()),
        ],
    );

    let result = timeout(
        Duration::from_millis(100),
        client.append_entries(append_request("node1")),
    )
    .await;

    assert!(
        result.is_ok(),
        "an unreachable quorum must fail fast instead of hanging"
    );
    assert!(result.unwrap().is_err());
}

#[tokio::test]
async fn ask_for_log_routes_to_the_node_named_in_the_params() {
    let leader = Arc::new(Counters::default());
    let client = cluster_client(
        "follower",
        &[("leader", leader.clone(), Behavior::approve())],
    );

    let response = client
        .ask_for_log(
            node_id("leader"),
            ClusterMessage::new(
                node_id("follower"),
                Term::new(1),
                LogReplicationRequest {
                    prev_index: LogIndex::default(),
                    prev_term: Term::default(),
                    chunk_size: 10,
                },
            ),
        )
        .await;

    assert!(
        response.is_ok(),
        "the caller must call the leader specified in the first param"
    );
    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);
    assert!(response.unwrap().payload.entries.is_empty());
}

#[tokio::test]
async fn ask_for_log_fails_for_an_unknown_node() {
    let client = cluster_client("follower", &[]);

    let result = client
        .ask_for_log(
            node_id("leader"),
            ClusterMessage::new(
                node_id("follower"),
                Term::new(1),
                LogReplicationRequest {
                    prev_index: LogIndex::default(),
                    prev_term: Term::default(),
                    chunk_size: 10,
                },
            ),
        )
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn ask_for_log_targets_the_request_node_id_not_the_local_node() {
    let leader = Arc::new(Counters::default());
    let client = cluster_client(
        "follower",
        &[("leader", leader.clone(), Behavior::approve())],
    );

    let result = client
        .ask_for_log(
            node_id("leader"),
            ClusterMessage::new(
                node_id("follower"),
                Term::new(1),
                LogReplicationRequest {
                    prev_index: LogIndex::default(),
                    prev_term: Term::default(),
                    chunk_size: 10,
                },
            ),
        )
        .await;

    assert!(
        result.is_ok(),
        "the caller must call the leader specified in the first param"
    );
    assert_eq!(leader.log_requests.load(Ordering::SeqCst), 1);
}
