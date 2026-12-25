use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify, RwLock, RwLockReadGuard, oneshot, watch};
use tokio::time::{Instant, sleep};

use crate::error::{Code, Error, JobError, Outcome, StopReason, check_name, segment};
use crate::model::{AwaitedJob, Claimed, JobState, Json, OnLost, State as Moved};
use crate::spans::Attempt;
use crate::time::{MAX_DELAY, MAX_TIME_MS, backoff, millis};
use crate::transport::{Call, Transport};

/// Leaves room for the longest prefix below within the server's 200 bytes.
const MAX_KEY: usize = 190;

/// Which job an error or a [`Context`] is about.
///
/// ```
/// # use systole::{Context, JobResult};
/// async fn log(_: serde_json::Value, ctx: Context) -> JobResult {
///     let info = ctx.info();
///     println!("attempt {} of {} for job {}", info.attempt, info.max_attempts, info.id);
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct JobInfo {
    /// The job's id. It stays the same when the job runs again.
    pub id: String,
    /// The queue it came from.
    pub queue: String,
    /// Its name.
    pub name: String,
    /// The group it counts towards, if the server says.
    pub group: Option<String>,
    /// 1 on the first try. Waking from a sleep or a wait does not count.
    pub attempt: u32,
    /// How many attempts it has in all.
    pub max_attempts: u32,
    /// The jobs that this one waited for, with how each ended. `None` without any.
    pub after: Option<Vec<AwaitedJob>>,
    /// What happens to it when its worker is lost: [`Hold`](OnLost::Hold) keeps it for a person instead
    /// of running it again. `None` before server 0.3.
    pub on_lost: Option<OnLost>,
    /// The W3C trace context it was added with, such as `00-…-…-01`. Pass it on to be part of its trace.
    pub traceparent: Option<String>,
}

/// What a handler can do with its job. Clones belong to the same run of the job.
///
/// [`sleep`](Context::sleep) and [`wait_for_signal`](Context::wait_for_signal) **park** the job: it
/// goes back to the server, holds no worker, and the handler's future is dropped where it waits.
/// When the job wakes, **the handler starts again from the top**, and saved steps return their
/// results without running. So put every side effect in a step.
///
/// ```
/// use std::time::Duration;
/// use systole::{Context, JobResult};
///
/// # #[derive(serde::Serialize, serde::Deserialize)] struct Receipt { id: String }
/// # async fn pay(order: &str, key: &str) -> Result<Receipt, std::io::Error> { Ok(Receipt { id: key.into() }) }
/// # async fn ship(order: &str) -> Result<(), std::io::Error> { Ok(()) }
/// async fn order(order: String, ctx: Context) -> JobResult<Receipt> {
///     let receipt = ctx.step("charge", async { Ok(pay(&order, ctx.id()).await?) }).await?;
///     ctx.sleep("cool-off", Duration::from_secs(3_600)).await?;
///     ctx.step("ship", async { Ok(ship(&order).await?) }).await?;
///     Ok(receipt)
/// }
/// ```
#[derive(Clone)]
pub struct Context {
    run: Arc<Run>,
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Context").field(&self.run.info).finish()
    }
}

impl Context {
    pub(crate) fn new(run: Arc<Run>) -> Self {
        Context { run }
    }

    /// The job's id. It stays the same when the job runs again, so use it to make repeats harmless.
    ///
    /// ```
    /// # fn f(ctx: systole::Context) {
    /// let idempotency_key = format!("charge-{}", ctx.id());
    /// # }
    /// ```
    pub fn id(&self) -> &str {
        &self.run.info.id
    }

    /// 1 on the first try. Waking from a sleep or a wait does not count.
    ///
    /// ```
    /// # fn f(ctx: systole::Context) {
    /// let last_chance = ctx.attempt() == ctx.info().max_attempts;
    /// # }
    /// ```
    pub fn attempt(&self) -> u32 {
        self.run.info.attempt
    }

    /// Everything else about the job.
    ///
    /// ```
    /// # fn f(ctx: systole::Context) {
    /// println!("{} in {}", ctx.info().name, ctx.info().queue);
    /// # }
    /// ```
    pub fn info(&self) -> &JobInfo {
        &self.run.info
    }

    /// Resolves when the handler should stop: the job was cancelled, its lease was lost, or the
    /// worker's shutdown timeout is over. The handler then has the worker's
    /// [`stop_grace`](crate::WorkerBuilder::stop_grace) to clean up and return, before its future is
    /// dropped. If cleaning up isn't needed, ignore this.
    ///
    /// ```
    /// # use systole::{Context, JobResult};
    /// # async fn download(url: &str) -> Result<(), std::io::Error> { Ok(()) }
    /// async fn fetch(url: String, ctx: Context) -> JobResult {
    ///     tokio::select! {
    ///         done = download(&url) => Ok(done?),
    ///         reason = ctx.cancelled() => {
    ///             std::fs::remove_file("partial")?;
    ///             Err(reason.into())
    ///         }
    ///     }
    /// }
    /// ```
    pub async fn cancelled(&self) -> StopReason {
        let reason = first(&self.run.stop).await;
        self.run.told.fetch_or(reason == StopReason::Shutdown, Ordering::Relaxed);
        reason
    }

    /// Whether the handler should stop. For loops that don't wait for anything.
    ///
    /// ```
    /// # fn f(ctx: systole::Context) -> Result<(), systole::JobError> {
    /// for page in 0..1_000 {
    ///     if let Some(reason) = ctx.stop_reason() {
    ///         return Err(reason.into());
    ///     }
    ///     // ...
    /// }
    /// # Ok(()) }
    /// ```
    pub fn stop_reason(&self) -> Option<StopReason> {
        let reason = *self.run.stop.borrow();
        self.run.told.fetch_or(reason == Some(StopReason::Shutdown), Ordering::Relaxed);
        reason
    }

    /// Shows how far the job is, from 0 to 100. A network failure is not an error here: nobody's
    /// work should fail over a progress bar.
    ///
    /// ```
    /// # async fn f(ctx: systole::Context) -> Result<(), systole::Error> {
    /// ctx.progress(40).await?;
    /// # Ok(()) }
    /// ```
    pub async fn progress(&self, percent: u8) -> Result<(), Error> {
        if percent > 100 {
            return Err(Error::InvalidInput(format!("the progress must be 0 to 100, not {percent}")));
        }
        let _going_on = self.run.go_on().await?;
        match self.run.heartbeat(Some(percent)).await {
            Err(error) if error.lease_gone() => Err(self.run.lost().await),
            Err(error) if error.permanent() => Err(error),
            _ => match self.run.gone() {
                Some(reason) => Err(self.run.stopped(reason).await),
                None => Ok(()),
            },
        }
    }

    /// Runs `work` once and saves its result under `key`. When the job runs again, the saved result
    /// comes back and `work` is dropped without being polled.
    ///
    /// A crash after `work` and before the save repeats it, so make its effect safe to repeat. Give
    /// each step its own key. In a loop, add the index. A step that failed may be tried again.
    ///
    /// Dropping the future stops `work`. Once `work` is done, its result is saved all the same, and
    /// another call with the key returns it. In a task that outlives its handler, `work` stops too.
    ///
    /// ```
    /// # use systole::{Context, JobResult};
    /// # async fn render(page: u32) -> Result<String, std::io::Error> { Ok(String::new()) }
    /// async fn book(pages: u32, ctx: Context) -> JobResult<Vec<String>> {
    ///     let mut files = Vec::new();
    ///     for page in 0..pages {
    ///         files.push(ctx.step(&format!("page-{page}"), async { Ok(render(page).await?) }).await?);
    ///     }
    ///     Ok(files)
    /// }
    /// ```
    pub async fn step<T, F>(&self, key: &str, work: F) -> Result<T, JobError>
    where
        T: Serialize + DeserializeOwned,
        F: Future<Output = Result<T, JobError>>,
    {
        check_key("step key", key)?;
        let run = &self.run;
        let (mut taken, unsaved) = {
            run.confirm_lease().await;
            let _going_on = run.go_on().await?;
            if let Some(reason) = self.stop_reason() {
                return Err(Error::Stopped(reason).into());
            }
            let mut state = lock(&run.state);
            state.take_key(key, "step key")?;
            if let Some(saved) = state.steps.get(key).cloned() {
                drop(state);
                return Ok(saved.parse_as(format!("the saved result of step {key:?}"))?);
            }
            state.running.push(key.to_owned());
            (TakenKey { run, key, done: false }, state.unsaved.get(key).cloned())
        };
        let result = match unsaved {
            Some(result) => result,
            None => {
                let value = {
                    let span = run.span.step(key);
                    tokio::select! {
                        biased;
                        reason = run.left_behind() => return Err(Error::Stopped(reason).into()),
                        value = span.run(work) => value.inspect_err(|error| span.failed(error))?,
                    }
                };
                let result = Json::new(&value).map_err(|source| Error::decode(format!("the result of step {key:?}"), source))?;
                lock(&run.state).unsaved.insert(key.to_owned(), result.clone());
                result
            }
        };
        let result = match run.save_result(key, result).await {
            Err(error) if error.permanent() => {
                lock(&run.state).unsaved.remove(key); // Other work may have a result that fits.
                return Err(error.into());
            }
            saved => saved?,
        };
        taken.done = true;
        Ok(result.parse_as(format!("the result of step {key:?}"))?)
    }

    /// Parks the job for `duration`. Give each sleep its own key.
    ///
    /// Don't park inside a step or while one runs. Several sleeps at once, as with `join!`, take as
    /// long as the longest.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # async fn f(ctx: systole::Context) -> Result<(), systole::Error> {
    /// ctx.sleep("a-day", Duration::from_secs(86_400)).await?;
    /// # Ok(()) }
    /// ```
    pub async fn sleep(&self, key: &str, duration: Duration) -> Result<(), Error> {
        check_key("sleep key", key)?;
        let run = &self.run;
        let saved_as = format!("$sleep:{key}");
        let (mut taken, deadline) = {
            let _going_on = run.go_on().await?;
            {
                let mut state = lock(&run.state);
                state.may_park()?;
                state.take_key(&saved_as, "sleep key")?;
            }
            let taken = TakenKey { run, key: &saved_as, done: false };
            (taken, run.deadline(&saved_as, duration).await?)
        };
        if deadline > run.server_now() {
            return Err(run.park(None, deadline).await);
        }
        taken.done = true;
        Ok(())
    }

    /// Parks the job until [`Client::signal`](crate::Client::signal) sends `name`, and returns the
    /// payload. `None` if `timeout` passed first. It then stays `None` in every later run, even if
    /// the signal comes after all.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use systole::{Context, JobResult};
    /// async fn refund(_: (), ctx: Context) -> JobResult<String> {
    ///     match ctx.wait_for_signal::<String>("approval", Duration::from_secs(86_400)).await? {
    ///         Some(who) => Ok(format!("approved by {who}")),
    ///         None => Ok("nobody approved it".into()),
    ///     }
    /// }
    /// ```
    pub async fn wait_for_signal<T: DeserializeOwned>(&self, name: &str, timeout: Duration) -> Result<Option<T>, Error> {
        check_key("signal name", name)?;
        let run = &self.run;
        let deadline = {
            let _going_on = run.go_on().await?;
            let timed_out = format!("$timeout:{name}");
            let payload = {
                let state = lock(&run.state);
                state.may_park()?;
                // Before the signal: once a run went on without it, every later run must do the same.
                if state.steps.contains_key(&timed_out) {
                    return Ok(None);
                }
                state.signals.get(name).cloned()
            };
            if let Some(payload) = payload {
                return payload.parse_as(format!("the payload of signal {name:?}")).map(Some);
            }
            let deadline = run.deadline(&format!("$wait:{name}"), timeout).await?;
            // Only the claim knows which signals are in, so only its time can say that this one is late.
            if run.claimed_at >= deadline {
                run.save(&timed_out, &json(&true)?).await?;
                return Ok(None);
            }
            deadline
        };
        Err(run.park(Some(name), deadline).await)
    }
}

/// One claim of one job: its lease, its heartbeats and what its handler may do.
pub(crate) struct Run {
    pub(crate) info: JobInfo,
    pub(crate) lease: Arc<str>,
    pub(crate) span: Attempt,
    transport: Arc<Transport>,
    lease_for: Duration,
    /// When the lease ends, the server holds the job and still takes calls from us.
    outlives_lease: bool,
    /// The server's clock when it made the claim.
    claimed_at: i64,
    received_at: Instant,
    state: Mutex<State>,
    lease_ends: Mutex<Instant>,
    /// Next time the worker's shared lease timer should wake for this run.
    next_tick: Mutex<Option<Instant>>,
    /// Shared notifier waking the worker's lease timer when `next_tick` moves earlier.
    lease_wake: Arc<Notify>,
    /// Requests that need the job hold it to read. Parking and finishing hold it to write, so that
    /// they come after everything else. Allocated lazily on first use.
    gate: OnceLock<Arc<RwLock<()>>>,
    /// The handler has returned, and its outcome is on the way.
    settled: AtomicBool,
    /// The job's last request is out. A refused heartbeat may then only mean that it got through.
    last_request: AtomicBool,
    /// Why the server says that the lease is gone, while the last request is out.
    refused: Mutex<Option<StopReason>>,
    /// A request that was given up without an answer.
    unanswered: Mutex<Option<Error>>,
    /// Tells the handler to stop. The lease may still be ours, when the worker is shutting down.
    stop: watch::Sender<Option<StopReason>>,
    /// Set when the lease is gone.
    gone: watch::Sender<Option<StopReason>>,
    /// Set when the handler's future has been dropped or has returned.
    handler_over: watch::Sender<bool>,
    /// The job is parked until a signal, and not only for a time.
    awaits_signal: AtomicBool,
    /// The handler has heard of a shutdown.
    told: AtomicBool,
    /// Tells of every heartbeat that the server confirmed.
    confirmed: Notify,
    /// Held during each background heartbeat task.
    beating: AsyncMutex<()>,
    /// Whether a background heartbeat task is currently in flight for this run.
    beating_task: AtomicBool,
    /// A cancellation check arrived while a heartbeat was already in flight.
    recheck: AtomicBool,
    /// No more heartbeats.
    quiet: AtomicBool,
}

#[derive(Default)]
struct State {
    steps: HashMap<String, Json>,
    /// Results of steps whose work is done, until the server has them.
    unsaved: HashMap<String, Json>,
    signals: HashMap<String, Json>,
    used: HashSet<String>,
    running: Vec<String>,
}

impl State {
    fn take_key(&mut self, key: &str, kind: &str) -> Result<(), Error> {
        if self.used.insert(key.to_owned()) {
            return Ok(());
        }
        let shown = key.strip_prefix("$sleep:").unwrap_or(key);
        Err(Error::InvalidInput(format!("the {kind} {shown:?} is used twice. In a loop, add the index to it")))
    }

    fn may_park(&self) -> Result<(), Error> {
        match self.running.first() {
            None => Ok(()),
            Some(step) => Err(Error::InvalidInput(format!("the job can't park while the step {step:?} runs. Finish the step first"))),
        }
    }
}

/// Gives a key free again unless it did its work, also when a future is dropped halfway.
struct TakenKey<'a> {
    run: &'a Run,
    key: &'a str,
    done: bool,
}

impl Drop for TakenKey<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.run.state);
        if let Some(at) = state.running.iter().position(|key| key == self.key) {
            state.running.swap_remove(at);
        }
        if !self.done {
            state.used.remove(self.key);
        }
    }
}

#[derive(Serialize)]
struct WaitBody<'a> {
    lease: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    signal: Option<&'a str>,
    timeout_ms: i64,
}

impl Run {
    pub(crate) fn new(
        transport: Arc<Transport>,
        claimed: Claimed,
        lease_for: Duration,
        asked_at: Instant,
        lease_wake: Arc<Notify>,
    ) -> (Arc<Self>, Json) {
        let Claimed {
            id,
            lease,
            queue,
            name,
            payload,
            group,
            attempt,
            max_attempts,
            lease_until,
            steps,
            signals,
            after,
            on_lost,
            traceparent,
        } = claimed;
        let state = State {
            steps: steps.into_iter().map(|step| (step.key, step.result)).collect(),
            signals: signals.into_iter().map(|signal| (signal.name, signal.payload)).collect(),
            ..State::default()
        };
        let lease_ends = asked_at + lease_for;
        let first_beat = lease_ends - lease_for * 2 / 3;
        let run = Run {
            info: JobInfo { id, queue, name, group, attempt, max_attempts, after, on_lost, traceparent },
            lease: lease.into(),
            span: Attempt::default(),
            transport,
            lease_for,
            outlives_lease: on_lost == Some(OnLost::Hold),
            claimed_at: lease_until.saturating_sub(millis(lease_for)),
            received_at: Instant::now(),
            state: Mutex::new(state),
            // Counted from before the request, so that we never think we hold a lease that has ended.
            lease_ends: Mutex::new(lease_ends),
            next_tick: Mutex::new(Some(first_beat)),
            lease_wake,
            gate: OnceLock::new(),
            settled: AtomicBool::new(false),
            last_request: AtomicBool::new(false),
            refused: Mutex::new(None),
            unanswered: Mutex::new(None),
            stop: watch::Sender::new(None),
            gone: watch::Sender::new(None),
            handler_over: watch::Sender::new(false),
            awaits_signal: AtomicBool::new(false),
            told: AtomicBool::new(false),
            confirmed: Notify::new(),
            beating: AsyncMutex::new(()),
            beating_task: AtomicBool::new(false),
            recheck: AtomicBool::new(false),
            quiet: AtomicBool::new(false),
        };
        (Arc::new(run), payload)
    }

    fn gate(&self) -> &Arc<RwLock<()>> {
        self.gate.get_or_init(|| Arc::new(RwLock::new(())))
    }

    // For the handler

    /// Waits for a sleep that is about to park the job, then refuses to go on if the job is not ours.
    async fn go_on(&self) -> Result<RwLockReadGuard<'_, ()>, Error> {
        let gate = self.gate().read().await;
        match self.closed() {
            None => Ok(gate),
            Some(reason) => {
                drop(gate);
                Err(self.stopped(reason).await)
            }
        }
    }

    /// Why handlers may not use the job any more. Only certain while holding the gate.
    fn closed(&self) -> Option<StopReason> {
        self.gone().or_else(|| self.settled.load(Ordering::SeqCst).then_some(StopReason::Finished))
    }

    fn expired(&self) -> bool {
        Instant::now() >= *lock(&self.lease_ends)
    }

    /// Whether the end of the lease by our own clock ends the run.
    fn needs_lease(&self) -> bool {
        !self.outlives_lease
    }

    fn check_lease(&self) {
        if self.expired() && self.needs_lease() {
            self.end(StopReason::LeaseLost);
        }
    }

    /// Notices that the lease has run out, also when a blocked thread kept `keep_alive` from it. For a
    /// job that outlives its lease, waits until the server confirms it. Work that already runs may go
    /// on, but a person may have given the job to another worker, so nothing new starts before that.
    pub(crate) async fn confirm_lease(self: &Arc<Self>) {
        loop {
            let confirmed = self.confirmed.notified();
            if !self.expired() {
                return;
            }
            self.check_lease();
            if self.gone().is_some() {
                return;
            }
            self.spawn_heartbeat();
            tokio::select! {
                _ = first(&self.stop) => return,
                () = confirmed => {}
            }
        }
    }

    /// Resolves in a task that its handler left behind.
    async fn left_behind(&self) -> StopReason {
        let _ = self.handler_over.subscribe().wait_for(|over| *over).await;
        self.gone().unwrap_or(StopReason::Finished)
    }

    /// The error for a job that is not ours. One that is parked waits here for the worker to drop
    /// the handler, so a handler never sees that. A task that outlives its handler does.
    async fn stopped(&self, reason: StopReason) -> Error {
        if reason == StopReason::Parked {
            let _ = self.handler_over.subscribe().wait_for(|over| *over).await;
        }
        Error::Stopped(reason)
    }

    /// The server's clock, never ahead of it.
    fn server_now(&self) -> i64 {
        let since = i64::try_from(self.received_at.elapsed().as_millis()).unwrap_or(i64::MAX);
        self.claimed_at.saturating_add(since)
    }

    /// When a sleep or a wait is over. The first run to ask decides. Needs the gate.
    async fn deadline(&self, key: &str, duration: Duration) -> Result<i64, Error> {
        let saved = lock(&self.state).steps.get(key).cloned();
        let saved = match saved {
            Some(saved) => saved,
            None => {
                let deadline = self.server_now().saturating_add(millis(duration));
                if duration > MAX_DELAY || deadline > MAX_TIME_MS {
                    return Err(Error::InvalidInput(format!("a wait must be at most ten years and end before 2200, not {duration:?}")));
                }
                self.save(key, &json(&deadline)?).await?
            }
        };
        saved.parse_as(format!("the time in step {key:?}"))
    }

    /// Saves a step and returns what the server holds, which is the older result if there was one.
    /// Needs the gate.
    async fn save(&self, key: &str, result: &Json) -> Result<Json, Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            lease: &'a str,
            result: &'a Json,
        }
        #[derive(Deserialize)]
        struct Answer {
            result: Json,
        }
        let path = format!("/v1/jobs/{}/steps/{}", segment("job id", &self.info.id)?, crate::error::percent_encode(key));
        let call = Call::put(path).body(&Body { lease: &self.lease, result })?.repeatable(true);
        let (answer, _) = self.while_ours(&call).await;
        let Answer { result } = match answer {
            Err(error) if error.lease_gone() => return Err(self.lost().await),
            answer => answer?,
        };
        let mut state = lock(&self.state);
        state.unsaved.remove(key);
        state.steps.insert(key.to_owned(), result.clone());
        Ok(result)
    }

    /// Saves the result of a step whose work is done, even if this future is dropped.
    async fn save_result(self: &Arc<Self>, key: &str, result: Json) -> Result<Json, Error> {
        let (run, owned) = (Arc::clone(self), key.to_owned());
        // Taken before anything else can run, so that the job neither parks nor finishes before the save.
        let gate_arc = Arc::clone(self.gate());
        let gate = Arc::clone(&gate_arc).try_read_owned();
        let saving = async move {
            let _gate = match gate {
                Ok(gate) => gate,
                Err(_) => gate_arc.read_owned().await,
            };
            match run.closed() {
                None => run.save(&owned, &result).await,
                Some(reason) => Err(Error::Stopped(reason)),
            }
        };
        match self.see_through(format!("PUT /v1/jobs/{}/steps/{key}", self.info.id), saving).await {
            Err(Error::Stopped(reason)) => Err(self.stopped(reason).await),
            saved => saved,
        }
    }

    /// Runs a request to its end in a task of its own, even if this future is dropped. Once nobody
    /// waits for it any more, it can hold up the job for one more lease, and then the lease is given up.
    async fn see_through<T: Send + 'static>(
        self: &Arc<Self>,
        name: String,
        request: impl Future<Output = Result<T, Error>> + Send + 'static,
    ) -> Result<T, Error> {
        let run = Arc::clone(self);
        let (waiting, dropped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let too_long = async {
                tokio::select! {
                    _ = dropped => {}
                    _ = run.left_behind() => {}
                }
                sleep(run.lease_for).await;
            };
            tokio::select! {
                outcome = request => outcome,
                () = too_long => {
                    let source = "nobody waits for it any more, so it was given up".into();
                    *lock(&run.unanswered) = Some(Error::Network { sent: true, request: name, source });
                    run.end(StopReason::LeaseLost);
                    Err(Error::Stopped(StopReason::LeaseLost))
                }
            }
        });
        // An error means that the runtime is going away, and the handler with it.
        let outcome = task.await.unwrap_or(Err(Error::Stopped(StopReason::Shutdown)));
        drop(waiting);
        outcome
    }

    /// Returns why the job could not be parked. When it is parked, the worker drops the handler here,
    /// so only a task that outlived its handler sees this return.
    async fn park(self: &Arc<Self>, signal: Option<&str>, deadline: i64) -> Error {
        let run = Arc::clone(self);
        let signal = signal.map(str::to_owned);
        // Once the request is out, dropping this future must not hide that the job is parked.
        let parking = async move {
            let _gate = run.gate().write().await;
            if let Some(reason) = run.closed() {
                return Err(Error::Stopped(reason));
            }
            lock(&run.state).may_park()?;
            run.last_request.store(true, Ordering::Release);
            let left = deadline.saturating_sub(run.server_now()).max(1);
            match run.wait(signal.as_deref(), left).await {
                Ok(()) => {
                    run.awaits_signal.store(signal.is_some(), Ordering::Release);
                    run.end(StopReason::Parked);
                    Ok(StopReason::Parked)
                }
                Err(error) => {
                    run.last_request.store(false, Ordering::Release);
                    Err(error)
                }
            }
        };
        match self.see_through(format!("POST /v1/jobs/{}/wait", self.info.id), parking).await {
            Ok(reason) | Err(Error::Stopped(reason)) => self.stopped(reason).await,
            Err(error) => error,
        }
    }

    // For the worker

    /// Why the job is not ours any more.
    pub(crate) fn gone(&self) -> Option<StopReason> {
        *self.gone.borrow()
    }

    /// How an attempt ended whose job is gone.
    pub(crate) fn outcome(&self) -> Outcome {
        match self.gone() {
            Some(StopReason::Parked) if self.awaits_signal.load(Ordering::Acquire) => Outcome::Waiting,
            Some(StopReason::Parked) => Outcome::Sleeping,
            Some(StopReason::Cancelled) => Outcome::Cancelled,
            _ => Outcome::LeaseLost,
        }
    }

    async fn until_gone(&self) -> StopReason {
        first(&self.gone).await
    }

    /// Whether only our own clock says that the lease is over. The server may still hold it for us.
    pub(crate) fn may_still_count(&self) -> bool {
        self.gone() == Some(StopReason::LeaseLost) && lock(&self.refused).is_none()
    }

    /// Whether a lost worker means a held job.
    pub(crate) fn held_when_lost(&self) -> bool {
        self.outlives_lease
    }

    pub(crate) fn take_unanswered(&self) -> Option<Error> {
        lock(&self.unanswered).take()
    }

    /// Why the handler should stop.
    pub(crate) fn stop_reason(&self) -> Option<StopReason> {
        *self.stop.borrow()
    }

    pub(crate) fn stop_changes(&self) -> watch::Receiver<Option<StopReason>> {
        self.stop.subscribe()
    }

    /// Whether the handler knows that the worker is shutting down.
    pub(crate) fn told_of_shutdown(&self) -> bool {
        self.told.load(Ordering::Relaxed)
    }

    /// Tells the handler that the worker is shutting down. Keeps the lease.
    pub(crate) fn interrupt(&self) {
        self.stop.send_if_modified(|stop| {
            let first = stop.is_none();
            stop.get_or_insert(StopReason::Shutdown);
            first
        });
    }

    /// The handler's future is gone. Wakes the tasks it left behind.
    pub(crate) fn handler_is_over(&self) {
        self.handler_over.send_replace(true);
    }

    /// Lets requests of the handler's tasks finish, then closes the job to them. From here on,
    /// losing the lease is news only to the last request. Returns why the job is gone, if it is.
    pub(crate) async fn settle(&self) -> Option<StopReason> {
        self.settled.store(true, Ordering::SeqCst);
        if let Some(gate) = self.gate.get() {
            let _gate = gate.write().await;
        }
        self.last_request.store(true, Ordering::Release);
        self.gone()
    }

    /// After the last request: nothing may use the lease any more.
    pub(crate) fn close(&self) {
        self.handler_is_over();
        self.end(StopReason::Finished);
    }

    /// Next instant the worker's shared lease timer needs to inspect this run.
    pub(crate) fn next_tick(&self) -> Option<Instant> {
        *lock(&self.next_tick)
    }

    /// Drives lease expiry and heartbeat scheduling from the worker's single shared lease timer.
    pub(crate) fn on_timer(self: &Arc<Self>, now: Instant) -> Option<Instant> {
        if self.gone().is_some() {
            *lock(&self.next_tick) = None;
            return None;
        }
        if now >= *lock(&self.lease_ends) && self.needs_lease() {
            self.end(StopReason::LeaseLost);
            return None;
        }
        let due = *lock(&self.next_tick);
        if let Some(at) = due
            && now >= at
        {
            if self.quiet.load(Ordering::Acquire) {
                self.schedule(None);
            } else {
                self.spawn_heartbeat();
            }
        }
        *lock(&self.next_tick)
    }

    fn schedule(&self, beat_delay: Option<Duration>) {
        if self.gone().is_some() {
            *lock(&self.next_tick) = None;
            return;
        }
        let quiet = self.quiet.load(Ordering::Acquire);
        let ends = *lock(&self.lease_ends);
        let beat_at = if quiet { None } else { beat_delay.map(|d| Instant::now() + d) };
        let end_at = if self.outlives_lease { None } else { Some(ends) };
        let at = match (beat_at, end_at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        *lock(&self.next_tick) = at;
        if at.is_some() {
            self.lease_wake.notify_one();
        }
    }

    fn spawn_heartbeat(self: &Arc<Self>) {
        if self.gone().is_some() || self.quiet.load(Ordering::Acquire) {
            return;
        }
        // Keep lease expiry armed while a heartbeat is in flight.
        self.schedule(None);
        if self.beating_task.swap(true, Ordering::SeqCst) {
            return;
        }
        let run = Arc::clone(self);
        tokio::spawn(async move {
            struct BeatReset(Arc<Run>);
            impl Drop for BeatReset {
                fn drop(&mut self) {
                    self.0.beating_task.store(false, Ordering::SeqCst);
                }
            }
            let _reset = BeatReset(Arc::clone(&run));
            let _beating = run.beating.lock().await;
            let mut wait;
            loop {
                run.recheck.store(false, Ordering::SeqCst);
                if run.gone().is_some() || run.quiet.load(Ordering::Acquire) {
                    return;
                }
                wait = if run.heartbeat(None).await.is_ok() { run.lease_for / 3 } else { run.lease_for / 10 };
                if !run.recheck.swap(false, Ordering::SeqCst) {
                    break;
                }
            }
            drop(_beating);
            drop(_reset);
            if run.recheck.load(Ordering::SeqCst) {
                run.spawn_heartbeat();
            } else if run.gone().is_none() && !run.quiet.load(Ordering::Acquire) {
                run.schedule(Some(wait));
            }
        });
    }

    /// Asks the server soon whether the job is still ours.
    pub(crate) fn check(self: &Arc<Self>) {
        self.recheck.store(true, Ordering::SeqCst);
        self.spawn_heartbeat();
    }

    /// Gives the job back without using up its attempt, which only a wait does.
    pub(crate) async fn put_back(&self) -> Result<(), Error> {
        self.last_request.store(true, Ordering::Release);
        self.wait(None, 1).await
    }

    pub(crate) async fn fail(&self, error: &str, retry: bool, retry_in: Option<Duration>) -> Result<(), Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            lease: &'a str,
            error: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            retry: Option<bool>,
            #[serde(skip_serializing_if = "Option::is_none")]
            retry_in_ms: Option<i64>,
        }
        let body = Body { lease: &self.lease, error, retry: (!retry).then_some(false), retry_in_ms: retry_in.map(millis) };
        self.last_call("fail", &body).await
    }

    /// Leaves the job for a person, because nobody knows whether its work happened.
    pub(crate) async fn hold(&self, error: &str) -> Result<Outcome, Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            lease: &'a str,
            error: &'a str,
            hold: bool,
        }
        self.be_quiet().await;
        match self.last_call("fail", &Body { lease: &self.lease, error, hold: true }).await {
            Err(refusal) if refusal.code() == Some(&Code::Invalid) => {
                let error = format!("{error}\n(Failed for good, because this server can't hold jobs)");
                self.fail(&error, false, None).await.map(|()| Outcome::Failed)
            }
            answer => answer.map(|()| Outcome::Held),
        }
    }

    /// Stops the heartbeats and waits for one that is out. A held job becomes active again with any use
    /// of its lease, so none may follow the request that holds it. The handler's own requests are over
    /// since [`settle`](Run::settle).
    async fn be_quiet(&self) {
        self.quiet.store(true, Ordering::Release);
        self.schedule(None);
        drop(self.beating.lock().await);
    }

    async fn wait(&self, signal: Option<&str>, timeout_ms: i64) -> Result<(), Error> {
        self.last_call("wait", &WaitBody { lease: &self.lease, signal, timeout_ms }).await
    }

    /// A request that ends the lease.
    async fn last_call(&self, action: &str, body: &impl Serialize) -> Result<(), Error> {
        let path = format!("/v1/jobs/{}/{action}", segment("job id", &self.info.id)?);
        let call = Call::post(path).body(body)?.repeatable(true);
        let answer = match action {
            "wait" => self.while_ours::<Moved>(&call).await,
            _ => self.at_least_once::<Moved>(&call).await,
        };
        match answer {
            (Ok(Moved { state: JobState::Active }), _) => {
                let message = "the job is still active".into();
                Err(Error::UnexpectedResponse { status: 200, message, request: call.name() })
            }
            // After a lost answer, a refusal within the lease means that the first request got through.
            (Err(error), true) if error.code() == Some(&Code::LeaseLost) => Ok(()),
            (Err(error), _) if error.lease_gone() => Err(self.lost().await),
            (answer, _) => answer.map(|_| ()),
        }
    }

    /// Like `while_ours`, for how the job ended. The first try runs to its end even if our own clock says
    /// that the lease is over by then: the server may still count it, and would otherwise not learn what
    /// happened.
    async fn at_least_once<T: DeserializeOwned>(&self, call: &Call) -> (Result<T, Error>, bool) {
        if self.gone().is_some() && !self.may_still_count() {
            return self.while_ours(call).await;
        }
        match self.transport.once(call, self.transport.timeout().min(self.lease_for / 2)).await {
            Err(error) if error.worth_repeating(true) => self.repeat(call, 1, error.outcome_unknown()).await,
            answer => (answer, false),
        }
    }

    /// Repeats a call until it is answered or the lease is gone. All calls with a lease are safe to
    /// repeat, because the server refuses a lease that is no longer current. Also tells whether an
    /// earlier try may have got through.
    async fn while_ours<T: DeserializeOwned>(&self, call: &Call) -> (Result<T, Error>, bool) {
        self.repeat(call, 0, false).await
    }

    async fn repeat<T: DeserializeOwned>(&self, call: &Call, failures: u32, mut unsure: bool) -> (Result<T, Error>, bool) {
        let attempts = async {
            for failures in failures.. {
                if failures > 0 {
                    sleep(backoff(failures - 1, Duration::from_millis(200), Duration::from_secs(5))).await;
                }
                match self.transport.once(call, self.transport.timeout()).await {
                    Err(error) if error.worth_repeating(true) => unsure |= error.outcome_unknown(),
                    answer => return answer,
                }
            }
            Err(Error::Stopped(StopReason::LeaseLost))
        };
        let answer = tokio::select! {
            biased;
            reason = self.until_gone() => Err(Error::Stopped(reason)),
            answer = attempts => answer,
        };
        match answer {
            Err(Error::Stopped(reason)) => (Err(self.stopped(reason).await), unsure),
            Err(error) if unsure && !error.lease_gone() && !error.permanent() => (Err(error.after_unknown()), unsure),
            answer => (answer, unsure),
        }
    }

    /// The server refused our lease. Finds out why.
    pub(crate) async fn lost(&self) -> Error {
        if self.gone().is_none() {
            let _ = self.heartbeat(None).await; // A cancelled job says so here.
            let reason = lock(&self.refused).unwrap_or(StopReason::LeaseLost);
            self.end(reason);
        }
        Error::Stopped(self.gone().unwrap_or(StopReason::LeaseLost))
    }

    async fn heartbeat(&self, progress: Option<u8>) -> Result<(), Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            lease: &'a str,
            lease_ms: i64,
            #[serde(skip_serializing_if = "Option::is_none")]
            progress: Option<u8>,
        }
        #[derive(Deserialize)]
        struct Answer {
            cancelled: bool,
        }
        let asked_at = Instant::now();
        let body = Body { lease: &self.lease, lease_ms: millis(self.lease_for), progress };
        let call = Call::post(format!("/v1/jobs/{}/heartbeat", segment("job id", &self.info.id)?)).body(&body)?;
        let left = if self.needs_lease() { lock(&self.lease_ends).saturating_duration_since(asked_at) } else { self.lease_for };
        let timeout = (self.lease_for / 3).min(left).min(self.transport.timeout());
        let answer = tokio::select! {
            reason = self.until_gone() => return Err(Error::Stopped(reason)),
            answer = self.transport.once::<Answer>(&call, timeout) => answer,
        };
        match answer {
            Ok(Answer { cancelled: true }) => self.refuse(StopReason::Cancelled),
            Ok(Answer { cancelled: false }) => {
                let mut ends = lock(&self.lease_ends);
                *ends = (*ends).max(asked_at + self.lease_for);
                drop(ends);
                if self.beating_task.load(Ordering::Acquire) {
                    self.schedule(None);
                }
                self.confirmed.notify_waiters();
            }
            Err(error) => {
                if error.lease_gone() {
                    self.refuse(StopReason::LeaseLost);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    fn refuse(&self, reason: StopReason) {
        lock(&self.refused).get_or_insert(reason);
        if !self.last_request.load(Ordering::Acquire) {
            self.end(reason);
        }
    }

    fn end(&self, reason: StopReason) {
        *lock(&self.next_tick) = None;
        let ended = self.gone.send_if_modified(|gone| {
            let first = gone.is_none();
            gone.get_or_insert(reason);
            first
        });
        if ended {
            self.stop.send_replace(Some(reason));
        }
    }
}

/// Waits until there is a reason to stop.
async fn first(reason: &watch::Sender<Option<StopReason>>) -> StopReason {
    let mut changes = reason.subscribe();
    // The sender outlives this borrow of it, so the wait can't fail.
    changes.wait_for(Option::is_some).await.ok().and_then(|reason| *reason).unwrap_or(StopReason::LeaseLost)
}

/// A panic elsewhere leaves nothing half done under these locks.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn json<T: Serialize>(value: &T) -> Result<Json, Error> {
    Json::new(value).map_err(|source| Error::decode("the step", source))
}

fn check_key(kind: &str, key: &str) -> Result<(), Error> {
    check_name(kind, key, MAX_KEY)?;
    if key.starts_with('$') {
        return Err(Error::InvalidInput(format!("the {kind} {key:?} may not start with \"$\"")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Claimed, Json};
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn sample_claimed(id: &str) -> Claimed {
        Claimed {
            id: id.into(),
            lease: format!("{id}.1"),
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
        }
    }

    #[tokio::test]
    async fn on_timer_advances_next_tick_to_lease_ends_while_heartbeat_is_in_flight() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let release = Arc::new(Notify::new());
        let release_srv = Arc::clone(&release);
        let server = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                release_srv.notified().await;
                let body = r#"{"cancelled":false}"#;
                let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let transport = Transport::new(&format!("http://{addr}"), Some("tok"), Duration::from_secs(5), 0).unwrap();
        let lease_for = Duration::from_secs(3);
        let asked_at = Instant::now();
        let wake = Arc::new(Notify::new());
        let (run, _) = Run::new(transport, sample_claimed("hb-sched"), lease_for, asked_at, wake);

        let first_due = run.next_tick().unwrap();
        let after = run.on_timer(first_due).unwrap();
        assert!(after > first_due, "next_tick must advance past due ({after:?} <= {first_due:?}) to avoid spinning");
        let ends = *lock(&run.lease_ends);
        assert_eq!(after, ends);

        release.notify_waiters();
        run.close();
        server.abort();
    }

    #[tokio::test]
    async fn check_during_in_flight_heartbeat_rechecks_immediately() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_hit = Arc::new(Notify::new());
        let release_first = Arc::new(Notify::new());
        let hits = Arc::new(AtomicUsize::new(0));
        let first_hit_srv = Arc::clone(&first_hit);
        let release_srv = Arc::clone(&release_first);
        let hits_srv = Arc::clone(&hits);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let first_hit_srv = Arc::clone(&first_hit_srv);
                let release_srv = Arc::clone(&release_srv);
                let hits_srv = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let count = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                        let body = if count == 1 {
                            first_hit_srv.notify_waiters();
                            release_srv.notified().await;
                            r#"{"cancelled":false}"#
                        } else {
                            r#"{"cancelled":true}"#
                        };
                        let resp =
                            format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let transport = Transport::new(&format!("http://{addr}"), Some("tok"), Duration::from_secs(5), 0).unwrap();
        let lease_for = Duration::from_secs(9); // lease_for / 3 == 3s, far longer than our 500ms wait
        let wake = Arc::new(Notify::new());
        let (run, _) = Run::new(transport, sample_claimed("hb-recheck"), lease_for, Instant::now(), wake);

        // Start first heartbeat via timer, wait until it reaches the server.
        let due = run.next_tick().unwrap();
        let _ = run.on_timer(due);
        tokio::time::timeout(Duration::from_secs(2), first_hit.notified()).await.unwrap();

        // Cancel hint arrives while first heartbeat is still in flight.
        run.check();
        release_first.notify_waiters();

        // Second heartbeat must fire immediately and mark the run cancelled well before lease_for / 3.
        let gone = tokio::time::timeout(Duration::from_millis(800), run.until_gone()).await.unwrap();
        assert_eq!(gone, StopReason::Cancelled);
        assert!(hits.load(Ordering::SeqCst) >= 2);
        server.abort();
    }
}
