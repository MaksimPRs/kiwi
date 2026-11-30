use async_trait::async_trait;
use dashmap::DashMap;
use log::{debug, warn};
use std::collections::HashSet;
use std::fmt::Debug;
use std::range::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const AVAILABLE_JOBS_COUNT: usize = 3;
// const AVAILABLE_JOBS_COUNT: usize = std::mem::variant_count::<JobKey>();

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum JobKey {
    HeartbeatPooling,
    ElectionCountdown,
    LogReplication,
}

/// Identifies one *installation* of a job.
///
/// Every call to [`JobRegistry::start`] creates a fresh context. When the job is
/// replaced or stopped, the context becomes stale: [`JobContext::is_current`]
/// returns `false`, and the driver will not schedule another execution.
///
/// A job should check `is_current` at the beginning of `execute` and again after
/// any suspension point that precedes a side effect. This is what makes
/// replacing a running job safe without holding a lock across an `await`: the
/// registry gates when a unit may *start*, but once `execute` is running it
/// cannot interpose between the job's `await` and the side effect that follows.
///
/// The check at the beginning of `execute` is not a second copy of the
/// registry's gate. It is the last observation before the unit's *first* side
/// effect, which usually happens before any `await` (an outbound request, a
/// campaign). The gate is evaluated before the job future is polled, so another
/// thread can fence the installation in between; only the check inside the job
/// is adjacent to the effect it protects.
#[derive(Debug, Clone)]
pub struct JobContext {
    generation: u64,
    epoch: Arc<AtomicU64>,
}

impl JobContext {
    /// `true` while this execution still belongs to the current installation.
    pub fn is_current(&self) -> bool {
        self.epoch.load(Ordering::Acquire) == self.generation
    }
}

/// What the registry should do with a job after one `Job::execute` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    /// Keep the job scheduled.
    Continue,
    /// The job finished on its own; the driver stops.
    Done,
}

/// When the registry invokes [`Job::execute`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// Call once, immediately. For finite work (e.g. catching up a log).
    Once,
    /// Call every `period`; the first call happens immediately.
    Every(Duration),
    /// Call once after a random delay uniformly drawn from range;
    /// `reset` restarts the timer with a fresh delay.
    ///
    /// The bounds are swapped when `min > max`, so the range is always valid.
    AfterQuiet(RangeInclusive<Duration>),
}

/// A unit of work driven by the registry.
///
/// A job is a listener of lifecycle events, specified by [`Trigger`]: it must
/// not loop forever waiting for events and must not spawn detached tasks.
/// The registry owns the task, the timers, and cancellation, so
/// [`JobRegistry::stop`] can always abort it.
#[async_trait]
pub trait Job: Debug + Send + Sync + 'static {
    /// Runs one unit of work. The registry decides when this is called.
    ///
    /// `context` identifies this installation. Check [`JobContext::is_current`]
    /// before doing work that must not happen after the job was replaced.
    async fn execute(&self, context: &JobContext) -> Control;

    fn key(&self) -> JobKey;

    fn trigger(&self) -> Trigger;
}

/// Holds either an owned runtime or a handle to an externally managed one.
///
/// Tests need to spawn jobs on the *current* (possibly time-paused) runtime, while
/// the binary may hand the registry its own runtime.
#[derive(Debug)]
enum Executor {
    Owned(Runtime),
    Shared(Handle),
}

impl Executor {
    fn spawn<F>(&self, future: F) -> JoinHandle<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            Executor::Owned(runtime) => runtime.spawn(future),
            Executor::Shared(handle) => handle.spawn(future),
        }
    }
}

/// A live installation of a job.
///
/// The [`JobContext`] is the shared identity and is the only part a job sees.
/// The remaining fields are the driver controls: `resets` re-arms an
/// `AfterQuiet` deadline, and `cancel`/`handle` stop the task. They are owned by
/// the registry.
#[derive(Debug)]
struct Running {
    context: JobContext,
    resets: Option<watch::Sender<u64>>,
    cancel: watch::Sender<()>,
    handle: JoinHandle<()>,
}

#[derive(Debug)]
pub struct JobRegistry {
    registered_jobs: DashMap<JobKey, Arc<dyn Job>>,
    running_jobs: DashMap<JobKey, Running>,
    /// Handles replaced by a newer installation, kept only so [`JobRegistry::stop`]
    /// and [`JobRegistry::shutdown`] can wait for them.
    retired_jobs: Mutex<Vec<(JobKey, JoinHandle<()>)>>,
    next_generation: AtomicU64,
    executor: Executor,
}

impl JobRegistry {
    pub fn new(runtime: Runtime) -> Self {
        Self::with_executor(Executor::Owned(runtime))
    }

    /// Creates a registry that spawns jobs on the caller's current runtime.
    ///
    /// # Panics
    ///
    /// Panics when called outside a Tokio runtime context.
    pub fn from_current() -> Self {
        Self::with_executor(Executor::Shared(Handle::current()))
    }

    fn with_executor(executor: Executor) -> Self {
        Self {
            registered_jobs: DashMap::with_capacity(AVAILABLE_JOBS_COUNT),
            running_jobs: DashMap::with_capacity(AVAILABLE_JOBS_COUNT),
            retired_jobs: Mutex::new(Vec::new()),
            next_generation: AtomicU64::new(0),
            executor,
        }
    }

    #[inline]
    pub fn is_registered(&self, job_key: JobKey) -> bool {
        self.registered_jobs.contains_key(&job_key)
    }

    /// A job is running while its driver task has not finished or been aborted.
    pub fn is_running(&self, job_key: JobKey) -> bool {
        self.running_jobs
            .get(&job_key)
            .is_some_and(|running| !running.handle.is_finished())
    }

    pub fn register(&self, job: Arc<dyn Job>) {
        self.registered_jobs.insert(job.key(), job);
    }

    pub fn register_and_start(&self, job: Arc<dyn Job>) {
        let job_key = job.key();
        self.register(job);
        self.start(job_key);
    }

    /// Starts a registered job, replacing any installation that is already running.
    ///
    /// The previous installation is fenced immediately: its context becomes stale
    /// and its driver is cancelled. It is aborted so that it cannot execute another
    /// unit after this call returns, but the new driver does not wait for it. Use
    /// [`JobRegistry::stop`] when the caller must observe completion.
    ///
    /// Returns the generation of the new installation, or `None` if no job is
    /// registered under `job_key`.
    pub fn start(&self, job_key: JobKey) -> Option<u64> {
        let registration = self
            .registered_jobs
            .get(&job_key)
            .map(|job| Arc::clone(&*job));

        let Some(job) = registration else {
            warn!("No registered job found for {job_key:?}");
            return None;
        };

        let running = self.spawn_driver(job);
        let generation = running.context.generation;

        if let Some(old) = self.running_jobs.insert(job_key, running) {
            self.fence(job_key, old);
            debug!("Replaced running job {job_key:?} with generation {generation}");
        }

        Some(generation)
    }

    /// Starts a registered job only when no installation is currently running.
    ///
    /// This is the right primitive for idempotent work such as log replication:
    /// an incoming heartbeat must not abort a catch-up round that is already in
    /// flight. Returns `None` when the job is already running or not registered.
    pub fn start_if_idle(&self, job_key: JobKey) -> Option<u64> {
        if self.is_running(job_key) {
            return None;
        }
        self.start(job_key)
    }

    /// Restarts the deadline of a running job. Works exclusively for `AfterQuiet`.
    /// Ignored by other triggers.
    pub fn reset(&self, job_key: JobKey) {
        let sender = self
            .running_jobs
            .get(&job_key)
            .and_then(|job_control| job_control.resets.clone());
        match sender {
            Some(tx) => {
                let (next, _) = (*tx.borrow()).overflowing_add(1);
                let _ = tx.send(next);
            }
            None => warn!("No running job found for {job_key:?}"),
        }
    }

    /// Stops a job: unregisters it, cancels its driver and waits until the task is
    /// dropped.
    ///
    /// This must not be called from inside the job being stopped: awaiting your own
    /// `JoinHandle` cannot complete.
    pub async fn stop(&self, job_key: JobKey) {
        self.registered_jobs.remove(&job_key);

        let current = self
            .running_jobs
            .remove(&job_key)
            .map(|(_, running)| running);
        let retired = self.take_retired(Some(job_key));

        if let Some(running) = current {
            Self::stop_running(running).await;
        }
        for handle in retired {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Stops every registered or running job, including installations that were
    /// already replaced but not yet awaited.
    pub async fn shutdown(&self) {
        let keys: HashSet<_> = self
            .registered_jobs
            .iter()
            .map(|entry| *entry.key())
            .chain(self.running_jobs.iter().map(|entry| *entry.key()))
            .collect();

        for key in keys {
            self.stop(key).await;
        }

        for handle in self.take_retired(None) {
            handle.abort();
            let _ = handle.await;
        }
    }

    fn take_retired(&self, job_key: Option<JobKey>) -> Vec<JoinHandle<()>> {
        let mut retired = self
            .retired_jobs
            .lock()
            .expect("retired jobs mutex poisoned");
        let all = std::mem::take(&mut *retired);
        let (matching, rest): (Vec<_>, Vec<_>) = all
            .into_iter()
            .partition(|(key, _)| job_key.is_none_or(|wanted| *key == wanted));
        *retired = rest;
        // drop(retired);
        matching.into_iter().map(|(_, handle)| handle).collect()
    }

    fn fence(&self, job_key: JobKey, old: Running) {
        old.context.epoch.fetch_add(1, Ordering::AcqRel);
        let _ = old.cancel.send(());
        old.handle.abort();
        let mut retired = self
            .retired_jobs
            .lock()
            .expect("retired jobs mutex poisoned");
        retired.retain(|(_, handle)| !handle.is_finished());
        retired.push((job_key, old.handle));
    }

    async fn stop_running(running: Running) {
        running.context.epoch.fetch_add(1, Ordering::AcqRel);
        let _ = running.cancel.send(());
        running.handle.abort();
        let _ = running.handle.await;
    }

    fn spawn_driver(&self, job: Arc<dyn Job>) -> Running {
        let (reset_tx, reset_rx) = match job.trigger() {
            Trigger::Once | Trigger::Every(_) => (None, None),
            Trigger::AfterQuiet(_) => {
                let (tx, rx) = watch::channel(0u64);
                (Some(tx), Some(rx))
            }
        };
        let (cancel_tx, cancel_rx) = watch::channel(());

        let generation = self.next_generation.fetch_add(1, Ordering::AcqRel) + 1;
        let context = JobContext {
            generation,
            epoch: Arc::new(AtomicU64::new(generation)),
        };
        let handle = self
            .executor
            .spawn(launch(job, context.clone(), reset_rx, cancel_rx));

        Running {
            context,
            resets: reset_tx,
            cancel: cancel_tx,
            handle,
        }
    }
}

async fn launch(
    job: Arc<dyn Job>,
    context: JobContext,
    resets: Option<watch::Receiver<u64>>,
    mut cancel: watch::Receiver<()>,
) {
    use tokio::time;

    match job.trigger() {
        Trigger::Once => {
            let _ = execute_once(job.as_ref(), &context, &mut cancel).await;
        }
        Trigger::Every(period) => {
            let mut ticker = time::interval(period);
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.changed() => break,
                    _ = ticker.tick() => {}
                }
                match execute_once(job.as_ref(), &context, &mut cancel).await {
                    Control::Continue => {}
                    Control::Done => break,
                }
            }
        }
        Trigger::AfterQuiet(range) => {
            let old_api_range: std::ops::RangeInclusive<_> = range.into();
            let mut resets = resets.expect("Receiver is missing for AfterQuiet job");
            let deadline = time::sleep(rand::random_range(old_api_range.clone()));
            tokio::pin!(deadline);
            loop {
                let range = old_api_range.clone();
                tokio::select! {
                    biased;
                    _ = cancel.changed() => break,
                    result = resets.changed() => {
                        if result.is_err() {
                            break;
                        }
                        deadline.as_mut().reset(time::Instant::now() + rand::random_range(range));
                    }
                    _ = &mut deadline => {
                        match execute_once(job.as_ref(), &context, &mut cancel).await {
                            Control::Continue => {
                                deadline.as_mut().reset(time::Instant::now() + rand::random_range(range));
                            }
                            Control::Done => break,
                        }
                    }
                }
            }
        }
    }
}

/// Runs one unit of work unless the installation became stale or was cancelled
/// before or during the call.
async fn execute_once(
    job: &dyn Job,
    context: &JobContext,
    cancel: &mut watch::Receiver<()>,
) -> Control {
    if !context.is_current() {
        return Control::Done;
    }

    tokio::select! {
        biased;
        _ = cancel.changed() => Control::Done,
        control = job.execute(context) => control,
    }
}
