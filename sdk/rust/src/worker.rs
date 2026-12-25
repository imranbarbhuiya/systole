use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{Notify, mpsc};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep_until, timeout};

use crate::client::Client;
use crate::completer::{Completer, RefillConfig, RefillDelivery, RefillState};
use crate::error::{Code, Error, JobError, JobResult, MAX_NAME, Outcome, Retry, StopReason, check_name};
use crate::events::{Hint, listen};
use crate::model::{Claimed, Jobs, Json};
use crate::run::{Context, JobInfo, Run, lock};
use crate::spans::Tracer;
use crate::time::{MAX_DELAY, backoff, millis, random};
use crate::transport::{Call, Transport};

/// How many jobs one claim may ask for.
const MAX_CLAIM: usize = 100;
/// How many queues one claim may name.
const MAX_QUEUES: usize = 100;
/// The server's limit for one result. A batch of them may be larger.
const MAX_RESULT_BYTES: usize = 1024 * 1024;
/// How long a dropped handler may take to get out of the way.
const DROP_TIME: Duration = Duration::from_secs(1);

type Handler = Arc<dyn Fn(Json, Context) -> Pin<Box<dyn Future<Output = JobResult<Json>> + Send>> + Send + Sync>;
type OnError = Arc<dyn Fn(&WorkerError) + Send + Sync>;

/// Claims jobs and runs their handlers.
///
/// It keeps one event stream open, claims when the server reports work, and never claims more jobs
/// than it has free slots. Delivery is at least once: a worker that dies or loses its network makes
/// its job run again, so use [`Context::id`] to make a repeat harmless.
///
/// ```no_run
/// use systole::{Client, Context, JobResult, Worker};
///
/// async fn welcome(to: String, _ctx: Context) -> JobResult {
///     println!("welcome, {to}");
///     Ok(())
/// }
///
/// #[tokio::main]
/// async fn main() -> Result<(), systole::Error> {
///     let worker = Worker::builder(Client::from_env()?).queue("mail").handle("welcome", welcome).build()?;
///     worker.run_until(tokio::signal::ctrl_c()).await;
///     Ok(())
/// }
/// ```
#[must_use = "a worker does nothing until it runs"]
pub struct Worker {
    shared: Arc<Shared>,
    settings: Settings,
}

impl fmt::Debug for Worker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker").field("name", &self.settings.name).field("queues", &self.settings.queues).finish_non_exhaustive()
    }
}

/// Settings for a [`Worker`], from [`Worker::builder`].
///
/// ```
/// use std::time::Duration;
/// use systole::{Client, Context, JobResult, Worker};
///
/// # fn f(client: Client) -> Result<(), systole::Error> {
/// let worker = Worker::builder(client)
///     .queues(["images", "videos"])
///     .handle("resize", |(width, height): (u32, u32), _ctx: Context| async move { Ok(width * height) })
///     .concurrency(4)
///     .lease(Duration::from_secs(60))
///     .build()?;
/// # Ok(()) }
/// ```
#[must_use = "call `build` to get a worker"]
pub struct WorkerBuilder {
    client: Client,
    settings: Settings,
    handlers: HashMap<String, Handler>,
    stop_grace: Duration,
    on_error: OnError,
}

struct Settings {
    name: String,
    queues: Vec<String>,
    concurrency: usize,
    lease: Duration,
    poll_interval: Duration,
    shutdown_timeout: Duration,
}

impl fmt::Debug for WorkerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let handlers: Vec<_> = self.handlers.keys().collect();
        f.debug_struct("WorkerBuilder").field("queues", &self.settings.queues).field("handlers", &handlers).finish_non_exhaustive()
    }
}

/// What [`WorkerBuilder::on_error`] hears.
///
/// ```
/// use systole::{WorkerError, WorkerErrorKind};
///
/// fn log(error: &WorkerError) {
///     if let (Some(job), WorkerErrorKind::Failed(_)) = (&error.job, &error.kind) {
///         eprintln!("job {} failed attempt {}", job.id, job.attempt);
///     }
///     eprintln!("{error}");
/// }
/// # let _ = log;
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct WorkerError {
    /// The job it is about, if it is about one.
    pub job: Option<JobInfo>,
    /// What happened.
    pub kind: WorkerErrorKind,
}

/// The kinds of [`WorkerError`].
///
/// ```
/// use systole::WorkerErrorKind;
///
/// fn is_my_bug(kind: &WorkerErrorKind) -> bool {
///     matches!(kind, WorkerErrorKind::Failed(_) | WorkerErrorKind::Stuck)
/// }
/// # let _ = is_my_bug;
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkerErrorKind {
    /// The handler returned an error or panicked.
    Failed(JobError),
    /// The lease ended before the job did. Another worker may be running it.
    LeaseLost,
    /// The handler did not stop when it had to, because it blocks its thread. After a shutdown, its
    /// job runs again when the lease ends, or is held if it says so in
    /// [`on_lost`](crate::NewJob::on_lost).
    Stuck,
    /// A call to the server failed. Repeated failures of the same kind are reported once.
    Server(Error),
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(JobInfo { id, name, queue, attempt, .. }) = &self.job {
            write!(f, "job {id} ({name:?} in {queue:?}, attempt {attempt}): ")?;
        }
        match &self.kind {
            WorkerErrorKind::Failed(error) => f.write_str(&error.describe()),
            WorkerErrorKind::LeaseLost => f.write_str("the lease ended before the job did"),
            WorkerErrorKind::Stuck => f.write_str("the handler blocks its thread and did not stop in time"),
            WorkerErrorKind::Server(error) => {
                write!(f, "{error}")?;
                match std::error::Error::source(error) {
                    Some(cause) => write!(f, ": {cause}"),
                    None => Ok(()),
                }
            }
        }
    }
}

impl std::error::Error for WorkerError {}

impl WorkerBuilder {
    /// Adds a queue to claim from. A worker needs at least one.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).queue("mail").queue("sms");
    /// # }
    /// ```
    pub fn queue(self, queue: impl Into<String>) -> Self {
        self.queues([queue])
    }

    /// Adds several queues, up to 100 in all.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).queues(["mail", "sms"]);
    /// # }
    /// ```
    pub fn queues(mut self, queues: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.settings.queues.extend(queues.into_iter().map(Into::into));
        self
    }

    /// Runs `handler` for jobs called `name`. What it returns becomes the job's result, and an error
    /// or a panic fails the attempt. A job whose payload doesn't fit `P` fails for good, and one
    /// without a handler fails its attempt.
    ///
    /// Handlers run as Tokio tasks. Use [`tokio::task::spawn_blocking`] for work that blocks:
    /// otherwise it can hold up the heartbeats that keep the job.
    ///
    /// ```
    /// use systole::{Context, JobError, Worker};
    ///
    /// #[derive(serde::Deserialize)]
    /// struct Order { id: u64 }
    ///
    /// # fn f(client: systole::Client) {
    /// let builder = Worker::builder(client).handle("check", |order: Order, _ctx: Context| async move {
    ///     if order.id == 0 {
    ///         return Err(JobError::fatal("no such order"));
    ///     }
    ///     Ok(())
    /// });
    /// # }
    /// ```
    pub fn handle<P, R, F, Fut>(mut self, name: impl Into<String>, handler: F) -> Self
    where
        P: DeserializeOwned + Send + 'static,
        R: Serialize + 'static,
        F: Fn(P, Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = JobResult<R>> + Send + 'static,
    {
        let erased = move |payload: Json, context: Context| {
            let started = payload.parse_as("the payload").map(|payload| handler(payload, context));
            let running: Pin<Box<dyn Future<Output = JobResult<Json>> + Send>> = Box::pin(async move { encode(&started?.await?) });
            running
        };
        self.handlers.insert(name.into(), Arc::new(erased));
        self
    }

    /// How many jobs may run at once. Default 10.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).concurrency(50);
    /// # }
    /// ```
    pub fn concurrency(mut self, jobs: usize) -> Self {
        self.settings.concurrency = jobs;
        self
    }

    /// How long the server waits for a sign of life before it gives a job to another worker. 1 s to
    /// 1 h, default 30 s. Heartbeats go out every third of it.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).lease(std::time::Duration::from_secs(60));
    /// # }
    /// ```
    pub fn lease(mut self, lease: Duration) -> Self {
        self.settings.lease = lease;
        self
    }

    /// How often to claim without being told of new work, in case an event was lost. Default 15 s.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).poll_interval(std::time::Duration::from_secs(5));
    /// # }
    /// ```
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.settings.poll_interval = interval;
        self
    }

    /// Shown on the jobs it runs. Default: a random name.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).name("host-1");
    /// # }
    /// ```
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.settings.name = name.into();
        self
    }

    /// How long a shutdown lets running jobs finish before it asks them to stop. Default 25 s.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).shutdown_timeout(std::time::Duration::from_secs(5));
    /// # }
    /// ```
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.settings.shutdown_timeout = timeout;
        self
    }

    /// How long a handler may go on after [`Context::cancelled`] resolved, before its future is
    /// dropped. Default 3 s.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).stop_grace(std::time::Duration::from_millis(500));
    /// # }
    /// ```
    pub fn stop_grace(mut self, grace: Duration) -> Self {
        self.stop_grace = grace;
        self
    }

    /// Hears of failed handlers, lost leases and connection trouble. Send them to your logger. By
    /// default they go to standard error.
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// let builder = systole::Worker::builder(client).on_error(|error| eprintln!("worker: {error}"));
    /// # }
    /// ```
    pub fn on_error(mut self, on_error: impl Fn(&WorkerError) + Send + Sync + 'static) -> Self {
        self.on_error = Arc::new(on_error);
        self
    }

    /// Checks the settings. The worker starts with [`Worker::run`] or [`Worker::run_until`].
    ///
    /// ```
    /// # fn f(client: systole::Client) {
    /// assert!(systole::Worker::builder(client).build().is_err()); // no queue
    /// # }
    /// ```
    pub fn build(self) -> Result<Worker, Error> {
        let WorkerBuilder { client, settings, handlers, stop_grace, on_error } = self;
        let invalid = |message: String| Err(Error::InvalidInput(message));
        if settings.queues.is_empty() || settings.queues.len() > MAX_QUEUES {
            return invalid(format!("a worker needs 1 to {MAX_QUEUES} queues, not {}", settings.queues.len()));
        }
        settings.queues.iter().try_for_each(|queue| check_name("queue", queue, MAX_NAME))?;
        check_name("worker name", &settings.name, MAX_NAME)?;
        if handlers.is_empty() {
            return invalid("a worker needs at least one handler".into());
        }
        if settings.concurrency == 0 {
            return invalid("the concurrency must be at least 1".into());
        }
        if !(Duration::from_secs(1)..=Duration::from_secs(3_600)).contains(&settings.lease) {
            return invalid(format!("the lease must be 1 s to 1 h, not {:?}", settings.lease));
        }
        if settings.poll_interval.is_zero() {
            return invalid("the poll interval must not be zero".into());
        }
        let times =
            [("poll interval", settings.poll_interval), ("shutdown timeout", settings.shutdown_timeout), ("stop grace", stop_grace)];
        if let Some((name, time)) = times.into_iter().find(|(_, time)| *time > MAX_DELAY) {
            return invalid(format!("the {name} must be at most ten years, not {time:?}"));
        }
        let shared = Shared {
            transport: client.transport,
            tracer: client.tracer,
            worker: settings.name.clone(),
            handlers,
            stop_grace,
            on_error,
            wake: Notify::new(),
            lease_wake: Arc::new(Notify::new()),
            live: Mutex::default(),
        };
        Ok(Worker { shared: Arc::new(shared), settings })
    }
}

/// The result as JSON. The work is done, so running it again would only repeat it.
fn encode<R: Serialize>(result: &R) -> JobResult<Json> {
    let fatal = |why: String| JobError::fatal(format!("the result can't be saved: {why}"));
    let json = Json::new(result).map_err(|error| fatal(error.to_string()))?;
    if json.get().len() > MAX_RESULT_BYTES {
        return Err(fatal("it is larger than 1 MiB".into()));
    }
    Ok(json)
}

/// What the claiming loop, the event stream and the running jobs share.
struct Shared {
    transport: Arc<Transport>,
    tracer: Tracer,
    /// The worker's name.
    worker: String,
    handlers: HashMap<String, Handler>,
    stop_grace: Duration,
    on_error: OnError,
    /// There may be work to claim.
    wake: Notify,
    /// Shared lease timer wakeup when any run schedules an earlier tick.
    lease_wake: Arc<Notify>,
    /// By lease, because a job can come back while its lost run still winds down.
    live: Mutex<HashMap<Arc<str>, Arc<Run>>>,
}

impl Worker {
    /// Sets up a worker.
    ///
    /// ```
    /// # use systole::{Context, Worker};
    /// # fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// let worker = Worker::builder(client).queue("mail").handle("ping", |_: (), _: Context| async { Ok("pong") }).build()?;
    /// # Ok(()) }
    /// ```
    pub fn builder(client: Client) -> WorkerBuilder {
        WorkerBuilder {
            client,
            settings: Settings {
                name: format!("worker-{:08x}", random() >> 32),
                queues: Vec::new(),
                concurrency: 10,
                lease: Duration::from_secs(30),
                poll_interval: Duration::from_secs(15),
                shutdown_timeout: Duration::from_secs(25),
            },
            handlers: HashMap::new(),
            stop_grace: Duration::from_secs(3),
            on_error: Arc::new(|error| eprintln!("systole: {error}")),
        }
    }

    /// Its name, as jobs show it.
    ///
    /// ```
    /// # fn f(worker: systole::Worker) {
    /// println!("{} starts", worker.name());
    /// # }
    /// ```
    pub fn name(&self) -> &str {
        &self.settings.name
    }

    /// Claims and runs jobs until the future is dropped, which drops the running handlers too, and
    /// the results that the server doesn't have yet. All those jobs run again when their leases end.
    /// To stop without that, use [`run_until`](Worker::run_until).
    ///
    /// ```no_run
    /// # async fn f(worker: systole::Worker) {
    /// tokio::spawn(worker.run());
    /// # }
    /// ```
    pub async fn run(self) {
        self.run_until(std::future::pending::<()>()).await;
    }

    /// Claims and runs jobs until `shutdown` resolves. Then it claims nothing more and lets the
    /// running jobs finish. After the [`shutdown_timeout`](WorkerBuilder::shutdown_timeout) it asks
    /// them to stop through [`Context::cancelled`], drops those that don't, and gives their jobs back
    /// without using up an attempt. Wait for it to return: dropping it early loses results, as with
    /// [`run`](Worker::run).
    ///
    /// ```no_run
    /// # async fn f(worker: systole::Worker) {
    /// worker.run_until(async { tokio::signal::ctrl_c().await.ok(); }).await;
    /// # }
    /// ```
    pub async fn run_until<F: Future>(self, shutdown: F) {
        let Worker { shared, settings } = self;
        let results_timeout = (settings.lease / 2).min(Duration::from_secs(10));
        let refill_state = RefillState::new();
        let (refill_tx, mut refill_rx) = mpsc::unbounded_channel::<RefillDelivery>();
        let refill_cfg = RefillConfig {
            queues: settings.queues.clone(),
            worker: settings.name.clone(),
            lease_ms: millis(settings.lease),
            max_claim: MAX_CLAIM,
            state: Arc::clone(&refill_state),
            tx: refill_tx,
        };
        let (completer, sending) = Completer::new(Arc::clone(&shared.transport), results_timeout, refill_cfg);
        let _sending = AbortOnDrop(tokio::spawn(sending));
        let events = AbortOnDrop(tokio::spawn(follow_events(Arc::clone(&shared), settings.queues.clone())));
        let mut events = Some(events);

        let mut runs = JoinSet::new();
        let mut phase = Phase::Working;
        let mut claiming = None;
        let mut claim_started = false;
        let mut waiting = false;
        let mut wait_supported = true;
        let mut wait_failures: u32 = 0;
        let mut reported_wait = false;
        let mut retry_wait_at: Option<Instant> = None;
        let mut next_poll = Instant::now();
        let mut next_lease_tick: Option<Instant> = None;
        let mut failures = 0;
        let mut retry_at = None;
        let mut shutdown = std::pin::pin!(shutdown);

        loop {
            let working = matches!(phase, Phase::Working);
            let pending = refill_state.pending_jobs.load(Ordering::Acquire);
            let free = settings.concurrency.saturating_sub(runs.len() + pending);
            let may_have_work = refill_state.may_have_work.load(Ordering::Acquire);
            let refilling = refill_state.refilling.load(Ordering::Acquire);
            let idle = !may_have_work
                && runs.is_empty()
                && pending == 0
                && !refilling
                && settings.poll_interval >= (settings.lease / 4).min(Duration::from_secs(3));
            let now = Instant::now();
            let wait_ready = wait_supported && retry_wait_at.is_none_or(|at| now >= at);
            let should_wait = idle && wait_ready;

            if working && claiming.is_none() && retry_at.is_none() && free > 0 && (may_have_work || should_wait) {
                if may_have_work {
                    refill_state.may_have_work.store(false, Ordering::Release);
                }
                let use_wait = !may_have_work && should_wait;
                next_poll = now + settings.poll_interval;
                claiming = Some(Box::pin(claim(&shared.transport, &settings, free.min(MAX_CLAIM), use_wait)));
                claim_started = false;
                waiting = use_wait;
            }
            if !working && claiming.is_none() && runs.is_empty() && pending == 0 && !refilling {
                return;
            }
            let deadline = match phase {
                Phase::Working => None,
                Phase::Finishing { until } | Phase::Stopping { until } => Some(until),
            };
            let poll_or_retry = if idle && wait_supported {
                match retry_wait_at {
                    Some(at) if at < next_poll => at,
                    _ => next_poll,
                }
            } else {
                next_poll
            };
            tokio::select! {
                biased;
                _ = &mut shutdown, if working => {
                    refill_state.stopping.store(true, Ordering::Release);
                    events.take();
                    if !claim_started {
                        claiming = None; // Nothing was sent yet, and now nothing will be.
                        waiting = false;
                    }
                    phase = Phase::Finishing { until: Instant::now() + settings.shutdown_timeout };
                }
                Some(delivery) = refill_rx.recv() => {
                    match delivery {
                        RefillDelivery::Jobs { jobs, asked_at, limit } => {
                            let count = jobs.len();
                            if working && count >= limit {
                                refill_state.may_have_work.store(true, Ordering::Release);
                            }
                            for job in jobs {
                                let (run, payload) = Run::new(Arc::clone(&shared.transport), job, settings.lease, asked_at, Arc::clone(&shared.lease_wake));
                                let live = LiveRun::register(Arc::clone(&shared), run);
                                if let Some(tick) = live.run.next_tick() {
                                    next_lease_tick = Some(next_lease_tick.map_or(tick, |cur| cur.min(tick)));
                                }
                                let payload = working.then_some(payload);
                                runs.spawn(Arc::clone(&shared).look_after(live, payload, completer.clone()));
                            }
                            if count > 0 {
                                refill_state.pending_jobs.fetch_sub(count, Ordering::AcqRel);
                            }
                        }
                        RefillDelivery::Bad(error) => {
                            shared.report(None, WorkerErrorKind::Server(error));
                        }
                    }
                }
                claimed = async { claim_started = true; until_ready(&mut claiming).await } => {
                    let was_waiting = waiting;
                    claiming = None;
                    waiting = false;
                    if was_waiting && !working {
                        // Start the shutdown timer after an open `/v1/next` finishes so put-back has room to run.
                        phase = Phase::Finishing { until: Instant::now() + settings.shutdown_timeout };
                    }
                    match claimed {
                        Ok(Claim { jobs, asked_at, limit }) => {
                            failures = 0;
                            if was_waiting {
                                wait_failures = 0;
                                reported_wait = false;
                            } else if wait_failures == 2 {
                                retry_wait_at = Some(Instant::now() + Duration::from_millis(55_000 + (random() % 10_001)));
                                wait_failures = 0;
                            }
                            if jobs.len() >= limit {
                                refill_state.may_have_work.store(true, Ordering::Release);
                            }
                            for job in jobs {
                                let (run, payload) = Run::new(Arc::clone(&shared.transport), job, settings.lease, asked_at, Arc::clone(&shared.lease_wake));
                                let live = LiveRun::register(Arc::clone(&shared), run);
                                if let Some(tick) = live.run.next_tick() {
                                    next_lease_tick = Some(next_lease_tick.map_or(tick, |cur| cur.min(tick)));
                                }
                                let payload = working.then_some(payload);
                                runs.spawn(Arc::clone(&shared).look_after(live, payload, completer.clone()));
                            }
                        }
                        Err(error) => {
                            if was_waiting && !working {
                                continue;
                            }
                            if was_waiting && matches!(error.code(), Some(Code::NotFound | Code::Overloaded)) {
                                if error.code() == Some(&Code::NotFound) {
                                    wait_supported = false;
                                } else {
                                    retry_wait_at = Some(Instant::now() + Duration::from_millis(55_000 + (random() % 10_001)));
                                }
                                wait_failures = 0;
                                continue;
                            }
                            if failures == 0 && !(was_waiting && reported_wait) {
                                shared.report(None, WorkerErrorKind::Server(error)); // Once per outage.
                            }
                            if was_waiting {
                                reported_wait = true;
                                wait_failures = wait_failures.saturating_add(1);
                            } else {
                                wait_failures = 0;
                            }
                            refill_state.may_have_work.store(true, Ordering::Release);
                            let wait = backoff(failures, Duration::from_millis(250), Duration::from_secs(15));
                            retry_at = Some(Instant::now() + wait);
                            failures = failures.saturating_add(1);
                        }
                    }
                }
                Some(_) = runs.join_next() => {
                    if runs.is_empty() {
                        next_lease_tick = None;
                    }
                }
                () = at(next_lease_tick), if next_lease_tick.is_some() => {
                    next_lease_tick = tick_leases(&shared);
                }
                () = shared.lease_wake.notified() => {
                    next_lease_tick = tick_leases(&shared);
                }
                () = shared.wake.notified(), if working => refill_state.may_have_work.store(true, Ordering::Release),
                () = sleep_until(poll_or_retry), if working && free > 0 && claiming.is_none() && !may_have_work => {
                    if !idle || retry_wait_at.is_none_or(|at| Instant::now() < at) {
                        refill_state.may_have_work.store(true, Ordering::Release);
                    }
                }
                () = at(retry_at), if retry_at.is_some() => retry_at = None,
                () = at(deadline), if deadline.is_some() && !waiting => {
                    if let Phase::Stopping { .. } = phase {
                        // Only a handler that blocks its thread, or a server that doesn't answer, gets here.
                        for run in lock(&shared.live).values() {
                            shared.report(Some(run), WorkerErrorKind::Stuck);
                            run.span.end(Outcome::LeaseLost);
                        }
                        return;
                    }
                    lock(&shared.live).values().for_each(|run| run.interrupt());
                    // Time to stop, to be dropped, and to tell the server.
                    phase = Phase::Stopping { until: Instant::now() + shared.stop_grace + DROP_TIME * 2 };
                }
            }
        }
    }
}

enum Phase {
    Working,
    /// Running jobs may finish.
    Finishing {
        until: Instant,
    },
    /// Running jobs were asked to stop.
    Stopping {
        until: Instant,
    },
}

struct Claim {
    jobs: Vec<Claimed>,
    asked_at: Instant,
    limit: usize,
}

async fn claim(transport: &Transport, settings: &Settings, limit: usize, wait: bool) -> Result<Claim, Error> {
    #[derive(Serialize)]
    struct Body<'a> {
        queues: &'a [String],
        limit: usize,
        worker: &'a str,
        lease_ms: i64,
    }
    let body = Body { queues: &settings.queues, limit, worker: &settings.name, lease_ms: millis(settings.lease) };
    let asked_at = Instant::now();
    // Not repeated at once: if the answer got lost, its jobs are leased until the lease ends.
    let timeout = settings.lease.min(Duration::from_secs(10));
    let path = if wait { "/v1/next" } else { "/v1/claim" };
    let answer: Jobs<Claimed> = transport.once(&Call::post(path).body(&body)?, timeout).await?;
    Ok(Claim { jobs: answer.jobs, asked_at, limit })
}

async fn until_ready<F: Future + Unpin>(future: &mut Option<F>) -> F::Output {
    match future {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}

async fn at(time: Option<Instant>) {
    match time {
        Some(time) => sleep_until(time).await,
        None => std::future::pending().await,
    }
}

fn tick_leases(shared: &Shared) -> Option<Instant> {
    let now = Instant::now();
    let live: Vec<Arc<Run>> = lock(&shared.live).values().cloned().collect();
    let mut soonest: Option<Instant> = None;
    for run in live {
        if let Some(tick) = run.on_timer(now) {
            soonest = Some(soonest.map_or(tick, |cur| cur.min(tick)));
        }
    }
    soonest
}

async fn follow_events(shared: Arc<Shared>, queues: Vec<String>) {
    let on_hint = |hint| match hint {
        Hint::Look => shared.wake.notify_one(),
        Hint::Cancelled(id) => {
            let matching: Vec<Arc<Run>> = lock(&shared.live).values().filter(|run| run.info.id == id).cloned().collect();
            for run in matching {
                run.check();
            }
        }
    };
    listen(&shared.transport, &queues, on_hint, |error| shared.report(None, WorkerErrorKind::Server(error))).await;
}

/// How a handler ended.
enum Ending {
    /// It had to stop before it began.
    NotStarted,
    Returned(JobResult<Json>),
    /// It was dropped where it waited.
    Dropped,
    /// It could not be dropped, because it never waits.
    Stuck,
}

impl Shared {
    /// Runs one job from its claim to its last request. Without a payload it only gives the job back.
    async fn look_after(self: Arc<Self>, live: LiveRun, payload: Option<Json>, completer: Completer) {
        let run = &live.run;
        let outcome = match payload {
            Some(payload) => {
                // The answer to the claim may have taken longer than the lease.
                run.confirm_lease().await;
                let ending = match run.stop_reason() {
                    None => {
                        run.span.start(&self.tracer, &run.info, &self.worker);
                        self.handle(run, payload).await
                    }
                    Some(_) => Ending::NotStarted,
                };
                let done = matches!(&ending, Ending::Returned(Ok(_)));
                let unsure = matches!(&ending, Ending::Returned(Err(error)) if error.retry == Retry::Hold);
                run.handler_is_over();
                match run.settle().await {
                    // The work is done, or may be, so the server decides whether it still counts.
                    Some(_) if (done || unsure) && run.may_still_count() => self.finish(run, ending, &completer).await,
                    Some(reason) => {
                        // The one thing worth hearing about a job that is gone. Other errors mostly repeat why it is.
                        if let (true, Ending::Returned(Err(error))) = (unsure, ending) {
                            self.report(Some(run), WorkerErrorKind::Failed(error));
                        }
                        Err(Error::Stopped(reason))
                    }
                    None => self.finish(run, ending, &completer).await,
                }
            }
            None => run.put_back().await.map(|()| Outcome::Released),
        };
        run.span.end(outcome.as_ref().map_or_else(|_| run.outcome(), |outcome| *outcome));
        if let Some(error) = run.take_unanswered() {
            return self.report(Some(run), WorkerErrorKind::Server(error));
        }
        match outcome {
            Ok(_) | Err(Error::Stopped(StopReason::Parked | StopReason::Cancelled | StopReason::Shutdown)) => {}
            Err(Error::Stopped(_)) => self.report(Some(run), WorkerErrorKind::LeaseLost),
            Err(error) => self.report(Some(run), WorkerErrorKind::Server(error)),
        }
    }

    async fn handle(&self, run: &Arc<Run>, payload: Json) -> Ending {
        let Some(handler) = self.handlers.get(&run.info.name).cloned() else {
            return Ending::Returned(Err(format!("this worker has no handler for {:?}", run.info.name).into()));
        };
        let context = Context::new(Arc::clone(run));
        // A task of its own, so that a panic stays in it. The handler is called in there too.
        let span = run.span.inside();
        let mut task = AbortOnDrop(tokio::spawn(async move { span.run(async { handler(payload, context).await }).await }));
        let mut stop = run.stop_changes();
        let mut drop_at = None;
        loop {
            let reason = *stop.borrow_and_update();
            match reason {
                None => {}
                Some(StopReason::Parked) => break,
                Some(_) => {
                    drop_at.get_or_insert_with(|| Instant::now() + self.stop_grace);
                }
            }
            tokio::select! {
                biased;
                returned = &mut task.0 => return ending(returned),
                Ok(()) = stop.changed() => {}
                () = at(drop_at), if drop_at.is_some() => break,
            }
        }
        task.0.abort();
        match timeout(DROP_TIME, &mut task.0).await {
            Ok(returned) => ending(returned),
            Err(_) => Ending::Stuck,
        }
    }

    /// Tells the server how it went. The job is still ours.
    async fn finish(&self, run: &Arc<Run>, ending: Ending, completer: &Completer) -> Result<Outcome, Error> {
        let error = match ending {
            Ending::Returned(Ok(result)) => match completer.complete(run, result).await {
                // The work is done, so running it again would only repeat it.
                Err(error) if error.permanent() => JobError::fatal(format!("the result can't be saved: {error}")),
                outcome => return outcome.map(|()| Outcome::Completed),
            },
            Ending::Returned(Err(mut error)) if run.told_of_shutdown() && !matches!(error.retry, Retry::Never | Retry::Hold) => {
                if !run.held_when_lost() {
                    return run.put_back().await.map(|()| Outcome::Released);
                }
                // Cut off in the middle. For a job that must not silently run twice, that is as good as lost.
                error.retry = Retry::Hold;
                error
            }
            Ending::Returned(Err(error)) => error,
            Ending::Dropped if run.held_when_lost() => JobError::outcome_unknown("the worker shut down before the handler was done"),
            Ending::Dropped | Ending::NotStarted => return run.put_back().await.map(|()| Outcome::Released),
            Ending::Stuck => {
                // It still runs. Nobody else may start before the lease ends.
                self.report(Some(run), WorkerErrorKind::Stuck);
                return Ok(Outcome::LeaseLost);
            }
        };
        run.span.failed(&error);
        let mut text = error.describe();
        let (retry, retry_in) = match error.retry {
            Retry::Backoff => (true, None),
            // The server would refuse the whole call, and with it the reason.
            Retry::In(delay) if delay > MAX_DELAY => {
                text.push_str(&format!(" (not tried again: a retry delay must be at most ten years, not {delay:?})"));
                (false, None)
            }
            Retry::In(delay) => (true, Some(delay)),
            Retry::Never => (false, None),
            Retry::Hold => {
                self.report(Some(run), WorkerErrorKind::Failed(error));
                return run.hold(&text).await;
            }
        };
        self.report(Some(run), WorkerErrorKind::Failed(error));
        run.fail(&text, retry, retry_in).await.map(|()| Outcome::Failed)
    }

    fn report(&self, run: Option<&Arc<Run>>, kind: WorkerErrorKind) {
        let error = WorkerError { job: run.map(|run| run.info.clone()), kind };
        if catch_unwind(AssertUnwindSafe(|| (self.on_error)(&error))).is_err() {
            eprintln!("systole: on_error panicked over: {error}");
        }
    }
}

fn ending(returned: Result<JobResult<Json>, JoinError>) -> Ending {
    match returned {
        Ok(result) => Ending::Returned(result),
        Err(error) => match error.try_into_panic() {
            Ok(panic) => {
                let message = panic.downcast_ref::<&str>().copied().or_else(|| panic.downcast_ref::<String>().map(String::as_str));
                let mut error = JobError::from(format!("the handler panicked: {}", message.unwrap_or("no message")));
                error.kind = "panic";
                Ending::Returned(Err(error))
            }
            Err(_) => Ending::Dropped,
        },
    }
}

/// Registers a job in `shared.live` synchronously before spawning `look_after` and takes it off
/// the books however its run ends, even if dropped before first poll.
struct LiveRun {
    shared: Arc<Shared>,
    run: Arc<Run>,
}

impl LiveRun {
    fn register(shared: Arc<Shared>, run: Arc<Run>) -> Self {
        lock(&shared.live).insert(Arc::clone(&run.lease), Arc::clone(&run));
        LiveRun { shared, run }
    }
}

impl Drop for LiveRun {
    fn drop(&mut self) {
        self.run.span.end(Outcome::LeaseLost);
        self.run.close();
        lock(&self.shared.live).remove(&self.run.lease);
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Claimed, Json};

    #[tokio::test]
    async fn live_run_drop_removes_finished_run_from_live_map() {
        let transport = Transport::new("http://127.0.0.1:1", None, Duration::from_secs(1), 0).unwrap();
        let shared = Arc::new(Shared {
            transport: Arc::clone(&transport),
            tracer: Default::default(),
            worker: "w-1".into(),
            handlers: HashMap::new(),
            stop_grace: Duration::from_secs(1),
            on_error: Arc::new(|_| {}),
            live: Mutex::new(HashMap::new()),
            wake: Notify::new(),
            lease_wake: Arc::new(Notify::new()),
        });
        let claimed = Claimed {
            id: "j-live".into(),
            lease: "j-live.1".into(),
            queue: "test".into(),
            name: "job".into(),
            group: None,
            attempt: 1,
            max_attempts: 1,
            payload: Json::new(&1).unwrap(),
            steps: Vec::new(),
            signals: Vec::new(),
            lease_until: 60_000,
            after: None,
            on_lost: None,
            traceparent: None,
        };
        let (run, _) = Run::new(transport, claimed, Duration::from_secs(30), Instant::now(), Arc::clone(&shared.lease_wake));
        let live = LiveRun::register(Arc::clone(&shared), run);
        assert_eq!(lock(&shared.live).len(), 1);
        drop(live);
        assert!(lock(&shared.live).is_empty(), "finished run must be removed from shared.live");
    }
}
