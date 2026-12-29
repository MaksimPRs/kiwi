//! Deterministic regression test for the post-election countdown handoff.
//!
//! The logger gates the countdown driver exactly between `run_election`
//! returning `Won` (after the leader commit released the transition lock) and
//! the job returning `Control::Done`. While the driver is parked there, the new
//! leader is stepped down. A committed follower must still have a live
//! countdown that can fire, not the exiting countdown run.

mod support;

use log::{Level, LevelFilter, Log, Metadata, Record};
use rafty::job::registry::JobKey;
use rafty::log::InMemoryCommandLog;
use rafty::node_state::Node;
use rafty::storage::InMemoryStorage;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;
use support::*;

struct TraceGate {
    block_once: AtomicBool,
    entered: AtomicBool,
    released: Mutex<bool>,
    wake: Condvar,
}

impl TraceGate {
    fn new() -> Self {
        Self {
            block_once: AtomicBool::new(true),
            entered: AtomicBool::new(false),
            released: Mutex::new(false),
            wake: Condvar::new(),
        }
    }

    /// Returns a guard that releases the gate when dropped, including while a
    /// failed assertion unwinds the test.
    fn release_on_drop(&'static self) -> TraceRelease {
        TraceRelease { gate: self }
    }

    fn enter(&self) {
        if self.block_once.swap(false, Ordering::SeqCst) {
            self.entered.store(true, Ordering::SeqCst);
            let mut released = self
                .released
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while !*released {
                released = self
                    .wake
                    .wait(released)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        }
    }

    fn release_gate(&self) {
        let mut released = self
            .released
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *released = true;
        self.wake.notify_all();
    }
}

/// Releases the trace gate on drop so a failing assertion cannot leave a
/// multi-threaded runtime waiting for a worker parked in the logger.
struct TraceRelease {
    gate: &'static TraceGate,
}

impl TraceRelease {
    fn release(self) {
        self.gate.release_gate();
    }
}

impl Drop for TraceRelease {
    fn drop(&mut self) {
        self.gate.release_gate();
    }
}

fn gate() -> &'static TraceGate {
    static GATE: OnceLock<TraceGate> = OnceLock::new();
    GATE.get_or_init(TraceGate::new)
}

struct GateLogger;

impl Log for GateLogger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Trace
    }

    fn log(&self, record: &Record<'_>) {
        if record.level() == Level::Trace
            && record
                .args()
                .to_string()
                .contains("Election won. Turn to [Leader]")
        {
            gate().enter();
        }
    }

    fn flush(&self) {}
}

static LOGGER: GateLogger = GateLogger;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn election_win_then_immediate_step_down_leaves_a_live_countdown() {
    let _ = log::set_logger(&LOGGER);
    log::set_max_level(LevelFilter::Trace);
    let gate_release = gate().release_on_drop();

    let peer = Arc::new(Counters::default());
    let client = cluster_client("node1", &[("node2", Arc::clone(&peer), Behavior::approve())]);
    let log = Arc::new(InMemoryCommandLog::default());
    let storage = Arc::new(InMemoryStorage::default());
    let state = follower_state("node1", log.clone(), storage.clone(), Arc::clone(&client));
    let (supervisor, jobs, handle) = harness(
        Node::Follower(state),
        test_registry(),
        config(Duration::from_millis(50), Duration::from_secs(10)),
        client,
        log,
    );
    supervisor.start().await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while !gate().entered.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the election countdown should win and park before returning Control::Done");
    assert!(is_leader(&handle.load()));

    let commander = Arc::clone(&supervisor);
    let step_down = tokio::spawn(async move { commander.step_down(node_id("node2")).await });

    let countdown_stopped = tokio::time::timeout(Duration::from_secs(2), async {
        while jobs.is_running(JobKey::ElectionCountdown) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;

    gate_release.release();
    let step_down = tokio::time::timeout(Duration::from_secs(2), step_down)
        .await
        .expect("step_down must not deadlock waiting for the exiting countdown")
        .expect("step_down task panicked");
    assert!(
        countdown_stopped.is_ok(),
        "the old-role countdown must be stopped before the follower commit"
    );
    step_down.expect("step_down failed");

    let follower = expect_follower(&handle.load());
    assert_eq!(follower.leader_id(), Some(&node_id("node2")));
    assert!(
        jobs.is_running(JobKey::ElectionCountdown),
        "a committed follower must have a live countdown"
    );
    assert!(jobs.is_running(JobKey::Snapshot));

    let votes_before = peer.votes.load(Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(2), async {
        while peer.votes.load(Ordering::SeqCst) <= votes_before {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the fresh follower countdown must fire an election");

    jobs.shutdown().await;
}
