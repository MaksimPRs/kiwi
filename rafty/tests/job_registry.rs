//! Lifecycle of [`rafty::job::registry::JobRegistry`].
//!
//! The registry owns the driver loop; a job is only a listener called by that loop.

use async_trait::async_trait;
use rafty::job::registry::{Control, Job, JobContext, JobKey, JobRegistry, Trigger};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const PERIOD: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct SpyJob {
    key: JobKey,
    trigger: Trigger,
    starts: Arc<AtomicUsize>,
    ticks: Arc<AtomicUsize>,
    forever: bool,
}

impl SpyJob {
    fn new(key: JobKey, trigger: Trigger) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let starts = Arc::new(AtomicUsize::new(0));
        let ticks = Arc::new(AtomicUsize::new(0));
        (
            Self {
                key,
                trigger,
                starts: starts.clone(),
                ticks: ticks.clone(),
                forever: false,
            },
            starts,
            ticks,
        )
    }

    fn looping(key: JobKey, trigger: Trigger) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let (job, starts, ticks) = Self::new(key, trigger);
        (
            Self {
                forever: true,
                ..job
            },
            starts,
            ticks,
        )
    }
}

#[async_trait]
impl Job for SpyJob {
    async fn execute(&self, _context: &JobContext) -> Control {
        self.starts.fetch_add(1, Ordering::SeqCst);
        if self.forever {
            loop {
                self.ticks.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        }
        self.ticks.fetch_add(1, Ordering::SeqCst);
        Control::Continue
    }

    fn key(&self) -> JobKey {
        self.key
    }

    fn trigger(&self) -> Trigger {
        self.trigger
    }
}

async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn start_runs_the_job_exactly_once() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register(Arc::new(job));

    registry.start(JobKey::HeartbeatPooling);
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(
        !registry.is_running(JobKey::HeartbeatPooling),
        "a Once job finishes after one tick"
    );
}

#[tokio::test]
async fn register_and_start_is_a_single_call() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Once);

    registry.register_and_start(Arc::new(job));
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn starting_a_running_job_replaces_the_previous_installation() {
    let registry = JobRegistry::from_current();
    let (first, first_starts, first_ticks) =
        SpyJob::looping(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register(Arc::new(first));
    registry.start(JobKey::HeartbeatPooling);
    settle().await;

    let (second, second_starts, second_ticks) =
        SpyJob::looping(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register(Arc::new(second));
    registry.start(JobKey::HeartbeatPooling);
    settle().await;

    let first_before = first_ticks.load(Ordering::SeqCst);
    settle().await;

    assert_eq!(first_starts.load(Ordering::SeqCst), 1);
    assert_eq!(second_starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        first_ticks.load(Ordering::SeqCst),
        first_before,
        "the replaced installation must not schedule another execution"
    );
    assert!(
        second_ticks.load(Ordering::SeqCst) > 0,
        "the replacement must be running"
    );
    assert!(registry.is_running(JobKey::HeartbeatPooling));

    registry.stop(JobKey::HeartbeatPooling).await;
}

#[tokio::test]
async fn start_if_idle_does_not_abort_an_in_flight_job() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::looping(JobKey::LogReplication, Trigger::Once);
    registry.register(Arc::new(job));

    registry.start_if_idle(JobKey::LogReplication);
    settle().await;
    registry.start_if_idle(JobKey::LogReplication);
    settle().await;

    assert_eq!(
        starts.load(Ordering::SeqCst),
        1,
        "an idempotent start must not replace a running installation"
    );

    registry.stop(JobKey::LogReplication).await;
}

#[tokio::test]
async fn a_finished_job_can_be_started_again() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register(Arc::new(job));

    registry.start(JobKey::HeartbeatPooling);
    settle().await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(!registry.is_running(JobKey::HeartbeatPooling));

    registry.start(JobKey::HeartbeatPooling);
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn every_trigger_ticks_repeatedly() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Every(PERIOD));
    registry.register_and_start(Arc::new(job));
    settle().await;

    assert_eq!(
        starts.load(Ordering::SeqCst),
        1,
        "the first tick is immediate"
    );

    for tick in 2..=5 {
        tokio::time::advance(PERIOD).await;
        settle().await;
        assert_eq!(starts.load(Ordering::SeqCst), tick);
    }

    registry.stop(JobKey::HeartbeatPooling).await;
}

#[tokio::test(start_paused = true)]
async fn reset_restarts_the_after_quiet_timer() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(
        JobKey::ElectionCountdown,
        Trigger::AfterQuiet((PERIOD..=PERIOD).into()),
    );
    registry.register_and_start(Arc::new(job));
    settle().await;

    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(starts.load(Ordering::SeqCst), 0);

    registry.reset(JobKey::ElectionCountdown);
    settle().await;

    tokio::time::advance(PERIOD - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        starts.load(Ordering::SeqCst),
        0,
        "a reset must restart the deadline"
    );

    tokio::time::advance(Duration::from_millis(2)).await;
    settle().await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);

    registry.stop(JobKey::ElectionCountdown).await;
}

const MIN_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_TIMEOUT: Duration = Duration::from_millis(150);

#[tokio::test(start_paused = true)]
async fn after_quiet_fires_within_the_range() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(
        JobKey::ElectionCountdown,
        Trigger::AfterQuiet((MIN_TIMEOUT..=MAX_TIMEOUT).into()),
    );
    registry.register_and_start(Arc::new(job));
    settle().await;

    assert_eq!(
        starts.load(Ordering::SeqCst),
        0,
        "AfterQuiet must not fire immediately"
    );

    tokio::time::advance(MIN_TIMEOUT - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        starts.load(Ordering::SeqCst),
        0,
        "the deadline must not fire before the minimum"
    );

    tokio::time::advance(MAX_TIMEOUT - MIN_TIMEOUT + Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        starts.load(Ordering::SeqCst),
        1,
        "the deadline must fire by the maximum"
    );

    registry.stop(JobKey::ElectionCountdown).await;
}

#[tokio::test(start_paused = true)]
async fn reset_redraws_the_after_quiet_deadline() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(
        JobKey::ElectionCountdown,
        Trigger::AfterQuiet((MIN_TIMEOUT..=MAX_TIMEOUT).into()),
    );
    registry.register_and_start(Arc::new(job));
    settle().await;

    tokio::time::advance(MIN_TIMEOUT - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(starts.load(Ordering::SeqCst), 0);

    // `MAX_TIMEOUT < 2 * MIN_TIMEOUT`, so without a fresh delay the original
    // deadline would have fired by the next checkpoint.
    registry.reset(JobKey::ElectionCountdown);
    settle().await;
    tokio::time::advance(MIN_TIMEOUT - Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        starts.load(Ordering::SeqCst),
        0,
        "a reset must replace the old deadline"
    );

    tokio::time::advance(MAX_TIMEOUT - MIN_TIMEOUT + Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(
        starts.load(Ordering::SeqCst),
        1,
        "the redrawn deadline must fire by the maximum"
    );

    registry.stop(JobKey::ElectionCountdown).await;
}

#[tokio::test(start_paused = true)]
async fn stop_freezes_a_repeating_job() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Every(PERIOD));
    registry.register_and_start(Arc::new(job));
    settle().await;

    let before_stop = starts.load(Ordering::SeqCst);
    assert!(before_stop > 0);

    registry.stop(JobKey::HeartbeatPooling).await;
    settle().await;
    tokio::time::advance(PERIOD * 5).await;
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), before_stop);
}

#[tokio::test]
async fn stop_aborts_a_running_job() {
    let registry = JobRegistry::from_current();
    let (job, starts, ticks) = SpyJob::looping(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register_and_start(Arc::new(job));
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(ticks.load(Ordering::SeqCst) > 0);

    registry.stop(JobKey::HeartbeatPooling).await;
    settle().await;
    let after_stop = ticks.load(Ordering::SeqCst);
    settle().await;

    assert_eq!(
        ticks.load(Ordering::SeqCst),
        after_stop,
        "the spawned task must be aborted"
    );
    assert!(!registry.is_running(JobKey::HeartbeatPooling));
    assert!(!registry.is_registered(JobKey::HeartbeatPooling));
}

#[tokio::test]
async fn stop_is_idempotent() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::looping(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register_and_start(Arc::new(job));
    settle().await;

    registry.stop(JobKey::HeartbeatPooling).await;
    registry.stop(JobKey::HeartbeatPooling).await;

    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert!(!registry.is_registered(JobKey::HeartbeatPooling));
    assert!(!registry.is_running(JobKey::HeartbeatPooling));
}

#[tokio::test]
async fn stop_before_start_unregisters_the_job() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(JobKey::HeartbeatPooling, Trigger::Once);
    registry.register(Arc::new(job));

    registry.stop(JobKey::HeartbeatPooling).await;
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 0);
    assert!(!registry.is_registered(JobKey::HeartbeatPooling));
    assert!(!registry.is_running(JobKey::HeartbeatPooling));
}

#[tokio::test]
async fn reset_without_a_running_job_is_ignored() {
    let registry = JobRegistry::from_current();
    let (job, starts, _) = SpyJob::new(
        JobKey::ElectionCountdown,
        Trigger::AfterQuiet((PERIOD..=PERIOD).into()),
    );
    registry.register(Arc::new(job));

    registry.reset(JobKey::ElectionCountdown);
    settle().await;

    assert_eq!(starts.load(Ordering::SeqCst), 0);
    assert!(registry.is_registered(JobKey::ElectionCountdown));
}

#[tokio::test]
async fn unknown_jobs_are_ignored_without_panicking() {
    let registry = JobRegistry::from_current();

    registry.start(JobKey::LogReplication);
    registry.reset(JobKey::LogReplication);
    registry.stop(JobKey::LogReplication).await;
    settle().await;

    assert!(!registry.is_registered(JobKey::LogReplication));
    assert!(!registry.is_running(JobKey::LogReplication));
}
