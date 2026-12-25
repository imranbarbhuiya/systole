use std::env::{self, VarError};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Method;
use serde::Serialize;
use serde::de::Error as _;

use crate::enqueuer::Enqueuer;
use crate::error::{Code, Error, MAX_NAME, check_name, check_text, percent_encode, segment};
use crate::job::{NewJob, When};
use crate::model::{Enqueued, EnqueuedThen, Job, JobDetail, JobState, Jobs, Queue, Queues, Schedule, Schedules, State};
use crate::spans::Tracer;
use crate::time::millis;
use crate::transport::{Call, Transport};

const MAX_BATCH: usize = 1_000;

/// A connection to a Systole server. Clones share it, so clone it freely.
///
/// A `Client` belongs to one Tokio runtime (both its HTTP connections and its enqueue batcher are
/// bound to that runtime); create a separate `Client` for each runtime.
///
/// Calls that are safe to repeat are repeated after a network failure: reads, signals, settings, and
/// an enqueue whose jobs all have a [`unique_key`](NewJob::unique_key). The others are repeated only
/// when they can't have reached the server. [`signal`](Client::signal) and
/// [`unique_key`](NewJob::unique_key) say what a repeat can still do.
///
/// It honours `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`.
///
/// ```
/// use systole::{Client, NewJob};
///
/// # async fn f() -> Result<(), systole::Error> {
/// let client = Client::from_env()?;
/// let added = client.enqueue(NewJob::new("mail").name("welcome").payload("ada@example.com")).await?;
/// println!("added job {}", added.id);
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Client {
    pub(crate) transport: Arc<Transport>,
    pub(crate) tracer: Tracer,
    enqueuer: Enqueuer,
    unique_enqueuer: Enqueuer,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("url", &self.transport.base()).finish_non_exhaustive()
    }
}

/// Settings for a [`Client`], from [`Client::builder`].
///
/// ```
/// use std::time::Duration;
/// use systole::Client;
///
/// # fn f() -> Result<(), systole::Error> {
/// let client = Client::builder()
///     .url("https://jobs.example.com")
///     .token("secret")
///     .timeout(Duration::from_secs(5))
///     .build()?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
#[must_use = "call `build` to get a client"]
pub struct ClientBuilder {
    url: Option<String>,
    token: Option<String>,
    timeout: Duration,
    retries: u32,
    #[cfg(feature = "tracing")]
    tracing: Option<Arc<dyn crate::TraceContext>>,
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("url", &self.url)
            .field("timeout", &self.timeout)
            .field("retries", &self.retries)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// Default: `SYSTOLE_URL`, then `http://127.0.0.1:7717`.
    ///
    /// ```
    /// let builder = systole::Client::builder().url("http://10.0.0.5:7717");
    /// ```
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Default: `SYSTOLE_TOKEN`.
    ///
    /// ```
    /// let builder = systole::Client::builder().token("secret");
    /// ```
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// How long one request may take. Default 10 s.
    ///
    /// ```
    /// let builder = systole::Client::builder().timeout(std::time::Duration::from_secs(3));
    /// ```
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// How often a call that is safe to repeat is tried again. Default 3.
    ///
    /// ```
    /// let builder = systole::Client::builder().retries(0);
    /// ```
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Makes spans with the [`tracing`](https://docs.rs/tracing) crate for jobs that are added, for each
    /// attempt and for each step that runs. `context` carries the trace from one to the other:
    /// [`TraceContext`](crate::TraceContext) shows how. Workers of this client do the same.
    ///
    /// ```
    /// # struct Otel;
    /// # impl systole::TraceContext for Otel {
    /// #     fn traceparent(&self, _: &tracing::Span) -> Option<String> { None }
    /// #     fn set_parent(&self, _: &tracing::Span, _: &str) {}
    /// # }
    /// let builder = systole::Client::builder().tracing(Otel);
    /// ```
    #[cfg(feature = "tracing")]
    pub fn tracing(mut self, context: impl crate::TraceContext) -> Self {
        self.tracing = Some(Arc::new(context));
        self
    }

    /// Checks the settings. It does not connect yet.
    ///
    /// ```
    /// assert!(systole::Client::builder().url("ftp://example.com").build().is_err());
    /// ```
    pub fn build(self) -> Result<Client, Error> {
        let url = match self.url {
            Some(url) => url,
            None => variable("SYSTOLE_URL")?.unwrap_or_else(|| "http://127.0.0.1:7717".into()),
        };
        let token = match self.token {
            Some(token) => Some(token),
            None => variable("SYSTOLE_TOKEN")?,
        };
        let transport = Transport::new(&url, token.as_deref(), self.timeout, self.retries)?;
        #[cfg(feature = "tracing")]
        let tracer = self.tracing.map(|context| Tracer::new(context, transport.base())).unwrap_or_default();
        #[cfg(not(feature = "tracing"))]
        let tracer = Tracer;
        let enqueuer = Enqueuer::new(Arc::clone(&transport), false);
        let unique_enqueuer = Enqueuer::new(Arc::clone(&transport), true);
        Ok(Client { transport, tracer, enqueuer, unique_enqueuer })
    }
}

fn variable(name: &str) -> Result<Option<String>, Error> {
    match env::var(name) {
        Ok(value) => Ok(Some(value).filter(|value| !value.is_empty())),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(Error::InvalidInput(format!("{name} is not valid UTF-8"))),
    }
}

impl Client {
    /// Connects to `SYSTOLE_URL`, or `http://127.0.0.1:7717`, with the token in `SYSTOLE_TOKEN`.
    ///
    /// ```
    /// # fn f() -> Result<(), systole::Error> {
    /// let client = systole::Client::from_env()?;
    /// # Ok(()) }
    /// ```
    pub fn from_env() -> Result<Self, Error> {
        Client::builder().build()
    }

    /// Sets the address, the token, the timeout or the retries.
    ///
    /// ```
    /// # fn f() -> Result<(), systole::Error> {
    /// let client = systole::Client::builder().url("http://10.0.0.5:7717").token("secret").build()?;
    /// # Ok(()) }
    /// ```
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            url: None,
            token: None,
            timeout: Duration::from_secs(10),
            retries: 3,
            #[cfg(feature = "tracing")]
            tracing: None,
        }
    }

    /// Adds a job.
    ///
    /// Without a [`unique_key`](NewJob::unique_key), a lost answer is an error and yours to handle:
    /// sending the job again could make two. With one, the client does that itself. The key is free
    /// again when its job finishes, so a repeat after that adds a second job, unless
    /// [`unique_for`](NewJob::unique_for) covers the retries.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::NewJob;
    /// let added = client.enqueue(NewJob::new("mail").name("welcome").unique_key("welcome:42")).await?;
    /// # Ok(()) }
    /// ```
    pub async fn enqueue(&self, mut job: NewJob) -> Result<Enqueued, Error> {
        job.check()?;
        let adding = self.tracer.add(&mut job);
        let batcher = if job.repeatable() { &self.unique_enqueuer } else { &self.enqueuer };
        let outcome = batcher.add(&job).await;
        adding.ended(&outcome, |added: &Enqueued| std::iter::once(added.id.as_str()));
        outcome
    }

    /// Adds up to 1,000 jobs, all or none. The answers are in the same order.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::NewJob;
    /// let added = client.enqueue_many((1..=100).map(|page| NewJob::new("crawl").payload(&page))).await?;
    /// assert_eq!(added.len(), 100);
    /// # Ok(()) }
    /// ```
    pub async fn enqueue_many(&self, jobs: impl IntoIterator<Item = NewJob>) -> Result<Vec<Enqueued>, Error> {
        let mut batch = Batch { jobs: jobs.into_iter().collect(), then: None };
        if batch.jobs.is_empty() {
            return Ok(Vec::new());
        }
        batch.check()?;
        let adding = self.tracer.add_all(batch.jobs.iter_mut());
        let sent = batch.jobs.len();
        let read = |text: &[u8]| {
            let Jobs { jobs } = serde_json::from_slice(text)?;
            all_of(jobs, sent)
        };
        let outcome = self.transport.call_with(batch.call()?, read).await;
        adding.ended(&outcome, |added: &Vec<Enqueued>| added.iter().map(|job| job.id.as_str()));
        outcome
    }

    /// Like [`enqueue_many`](Client::enqueue_many), with one more job that runs after all of them.
    ///
    /// If a job of the batch is a duplicate, `then` waits for the job that was already there. After an
    /// empty batch it can run at once. The call is repeated after a lost answer only if every job has a
    /// [`unique_key`](NewJob::unique_key), `then` too. Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::{NewJob, When};
    /// let pages = (1..=100).map(|page| NewJob::new("books").name("page").payload(&page));
    /// let added = client.enqueue_many_then(pages, NewJob::new("books").name("bind"), When::Completed).await?;
    /// println!("{} binds {} pages", added.then.id, added.jobs.len());
    /// # Ok(()) }
    /// ```
    pub async fn enqueue_many_then(&self, jobs: impl IntoIterator<Item = NewJob>, then: NewJob, when: When) -> Result<EnqueuedThen, Error> {
        let jobs: Vec<_> = jobs.into_iter().collect();
        if jobs.is_empty() {
            return Ok(EnqueuedThen { jobs: Vec::new(), then: self.enqueue(then).await? });
        }
        let sent = jobs.len();
        let mut batch = Batch { jobs, then: Some(Then { job: then, when }) };
        batch.check()?;
        let adding = self.tracer.add_all(batch.jobs.iter_mut().chain(batch.then.iter_mut().map(|then| &mut then.job)));
        let read = |text: &[u8]| {
            let EnqueuedThen { jobs, then } = serde_json::from_slice(text)?;
            Ok(EnqueuedThen { jobs: all_of(jobs, sent)?, then })
        };
        let outcome = self.transport.call_with(batch.call()?, read).await;
        adding.ended(&outcome, |added: &EnqueuedThen| added.jobs.iter().chain([&added.then]).map(|job| job.id.as_str()));
        outcome
    }

    /// Sends a signal to a job. It is kept if the job isn't waiting for it yet. The first one with a
    /// name wins. Returns the job's state.
    ///
    /// It is sent again after a lost answer. If somebody [retries](Client::retry) the finished job in
    /// that moment, the repeat can reach the new run. If that matters, put something in the payload
    /// that tells the runs apart.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.signal("42", "approval", "ada").await?;
    /// client.signal("42", "go", &()).await?; // no payload
    /// # Ok(()) }
    /// ```
    pub async fn signal<T: Serialize + ?Sized>(&self, id: &str, name: &str, payload: &T) -> Result<JobState, Error> {
        let path = format!("/v1/jobs/{}/signals/{}", segment("job id", id)?, segment("signal name", name)?);
        self.state(Call::post(path).body(payload)?.repeatable(true)).await
    }

    /// Everything about one job. `None` if there is no such job.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// if let Some(found) = client.job("42").await? {
    ///     println!("{}: {}", found.job.state, found.result);
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn job(&self, id: &str) -> Result<Option<JobDetail>, Error> {
        let call = Call::get(format!("/v1/jobs/{}", segment("job id", id)?));
        match self.transport.call_with(call, JobDetail::read).await {
            Ok(found) => Ok(Some(found)),
            Err(error) if error.code() == Some(&Code::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The job that has this unique key now. With [`unique_for`](NewJob::unique_for) it can be a
    /// finished one. Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// if let Some(digest) = client.job_by_key("mail", "digest:42").await? {
    ///     println!("the next digest is job {}", digest.id);
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn job_by_key(&self, queue: &str, unique_key: &str) -> Result<Option<Job>, Error> {
        check_text("unique key", unique_key, MAX_NAME)?;
        let path = format!("/v1/jobs?queue={}&unique_key={}", segment("queue", queue)?, percent_encode(unique_key));
        let answer: Jobs<Job> = self.transport.call(Call::get(path)).await?;
        Ok(answer.jobs.into_iter().next())
    }

    /// Jobs that match the filter, newest first.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::JobFilter;
    ///
    /// let mut filter = JobFilter::new().queue("mail").limit(200);
    /// loop {
    ///     let page = client.jobs(filter.clone()).await?;
    ///     let Some(last) = page.last() else { break };
    ///     filter = filter.before(&last.id);
    ///     // ...
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn jobs(&self, filter: JobFilter) -> Result<Vec<Job>, Error> {
        let answer: Jobs<Job> = self.transport.call(Call::get(filter.path())).await?;
        Ok(answer.jobs)
    }

    /// Stops an unfinished job for good. A running handler hears of it through
    /// [`Context::cancelled`](crate::Context::cancelled).
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.cancel("42").await?;
    /// # Ok(()) }
    /// ```
    pub async fn cancel(&self, id: &str) -> Result<JobState, Error> {
        self.state(Call::post(format!("/v1/jobs/{}/cancel", segment("job id", id)?))).await
    }

    /// [Cancels](Client::cancel) the job that has this unique key now. Not repeated after a lost
    /// answer, because another job may have the key by then. Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.cancel_by_key("mail", "digest:42").await?;
    /// # Ok(()) }
    /// ```
    pub async fn cancel_by_key(&self, queue: &str, unique_key: &str) -> Result<JobState, Error> {
        self.by_key("cancel", queue, unique_key).await
    }

    /// Lets a [`Scheduled`](JobState::Scheduled) job go now, also one that waits for its next attempt.
    ///
    /// Not repeated after a lost answer, because that could cut short the wait after another failure.
    /// Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.run_job("42").await?;
    /// # Ok(()) }
    /// ```
    pub async fn run_job(&self, id: &str) -> Result<JobState, Error> {
        self.state(Call::post(format!("/v1/jobs/{}/run", segment("job id", id)?))).await
    }

    /// [`run_job`](Client::run_job) for the job that has this unique key now. Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.run_by_key("mail", "digest:42").await?;
    /// # Ok(()) }
    /// ```
    pub async fn run_by_key(&self, queue: &str, unique_key: &str) -> Result<JobState, Error> {
        self.by_key("run", queue, unique_key).await
    }

    /// Marks a [`Held`](JobState::Held) job as completed: you found out that it did its work.
    /// [`retry`](Client::retry) runs it again instead, and [`cancel`](Client::cancel) cancels it.
    ///
    /// Not repeated after a lost answer, because the job may have been retried and held again by then.
    /// Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.settle("42", "transfer-7").await?;
    /// client.settle("43", &()).await?; // no result
    /// # Ok(()) }
    /// ```
    pub async fn settle<T: Serialize + ?Sized>(&self, id: &str, result: &T) -> Result<JobState, Error> {
        #[derive(Serialize)]
        struct Body<'a, T: ?Sized> {
            result: &'a T,
        }
        self.state(Call::post(format!("/v1/jobs/{}/settle", segment("job id", id)?)).body(&Body { result })?).await
    }

    /// Removes the payload, result, errors, steps and signals of a finished job for good. The job stays
    /// in lists and counts, and says that it is [`redacted`](Job::redacted). Doing it twice changes
    /// nothing. [`QueueSettings::redact_after`] does it for every job of a queue. Needs server 0.3.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.redact("42").await?;
    /// assert!(client.job("42").await?.is_some_and(|found| found.job.redacted));
    /// # Ok(()) }
    /// ```
    pub async fn redact(&self, id: &str) -> Result<JobState, Error> {
        self.state(Call::post(format!("/v1/jobs/{}/redact", segment("job id", id)?)).repeatable(true)).await
    }

    /// Runs a failed, cancelled, completed or held job again, with all its attempts. A failed or
    /// cancelled one goes on from its saved steps. One that is [`redacted`](Job::redacted) can't run again.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.retry("42").await?;
    /// # Ok(()) }
    /// ```
    pub async fn retry(&self, id: &str) -> Result<JobState, Error> {
        self.state(Call::post(format!("/v1/jobs/{}/retry", segment("job id", id)?))).await
    }

    /// Every queue.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// for queue in client.queues().await? {
    ///     println!("{}: {} failed", queue.name, queue.counts.failed);
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn queues(&self) -> Result<Vec<Queue>, Error> {
        Ok(self.transport.call::<Queues>(Call::get("/v1/queues")).await?.queues)
    }

    /// One queue.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// assert!(!client.queue("mail").await?.paused);
    /// # Ok(()) }
    /// ```
    pub async fn queue(&self, name: &str) -> Result<Queue, Error> {
        self.transport.call(Call::get(format!("/v1/queues/{}", segment("queue", name)?))).await
    }

    /// Changes a queue's settings. What you don't set stays as it is.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::QueueSettings;
    /// client.update_queue("mail", QueueSettings::new().paused(true)).await?;
    /// # Ok(()) }
    /// ```
    pub async fn update_queue(&self, name: &str, settings: QueueSettings) -> Result<(), Error> {
        let path = format!("/v1/queues/{}", segment("queue", name)?);
        self.transport.done(Call::put(path).body(&settings)?.repeatable(true)).await
    }

    /// Every schedule.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// println!("{} schedules", client.schedules().await?.len());
    /// # Ok(()) }
    /// ```
    pub async fn schedules(&self) -> Result<Vec<Schedule>, Error> {
        Ok(self.transport.call::<Schedules>(Call::get("/v1/schedules")).await?.schedules)
    }

    /// Creates or replaces a schedule. With the same timing as before, it keeps its next run.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::{NewJob, NewSchedule};
    /// let report = NewJob::new("reports").name("daily");
    /// client.put_schedule("daily-report", NewSchedule::cron("0 9 * * 1-5", report).timezone("Asia/Kolkata")).await?;
    /// # Ok(()) }
    /// ```
    pub async fn put_schedule(&self, name: &str, schedule: NewSchedule) -> Result<(), Error> {
        schedule.job.check()?;
        let path = format!("/v1/schedules/{}", segment("schedule", name)?);
        self.transport.done(Call::put(path).body(&schedule)?.repeatable(true)).await
    }

    /// Deletes a schedule. The jobs it added stay.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.delete_schedule("daily-report").await?;
    /// # Ok(()) }
    /// ```
    pub async fn delete_schedule(&self, name: &str) -> Result<(), Error> {
        self.transport.done(Call::new(Method::DELETE, format!("/v1/schedules/{}", segment("schedule", name)?))).await
    }

    /// Runs a schedule now, on top of its usual times.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// client.run_schedule("daily-report").await?;
    /// # Ok(()) }
    /// ```
    pub async fn run_schedule(&self, name: &str) -> Result<(), Error> {
        self.transport.done(Call::post(format!("/v1/schedules/{}/run", segment("schedule", name)?))).await
    }

    async fn by_key(&self, action: &str, queue: &str, unique_key: &str) -> Result<JobState, Error> {
        #[derive(Serialize)]
        struct Key<'a> {
            queue: &'a str,
            unique_key: &'a str,
        }
        check_name("queue", queue, MAX_NAME)?;
        check_text("unique key", unique_key, MAX_NAME)?;
        self.state(Call::post(format!("/v1/jobs/{action}")).body(&Key { queue, unique_key })?).await
    }

    async fn state(&self, call: Call) -> Result<JobState, Error> {
        Ok(self.transport.call::<State>(call).await?.state)
    }
}

#[derive(Serialize)]
struct Batch {
    jobs: Vec<NewJob>,
    #[serde(skip_serializing_if = "Option::is_none")]
    then: Option<Then>,
}

#[derive(Serialize)]
struct Then {
    job: NewJob,
    when: When,
}

impl Batch {
    fn all(&self) -> impl Iterator<Item = &NewJob> {
        self.jobs.iter().chain(self.then.iter().map(|then| &then.job))
    }

    fn check(&self) -> Result<(), Error> {
        if self.jobs.len() > MAX_BATCH {
            return Err(Error::InvalidInput(format!("at most {MAX_BATCH} jobs at a time, not {}", self.jobs.len())));
        }
        self.all().try_for_each(NewJob::check)
    }

    fn call(&self) -> Result<Call, Error> {
        Ok(Call::post("/v1/jobs/batch").body(self)?.repeatable(self.all().all(NewJob::repeatable)))
    }
}

fn all_of(jobs: Vec<Enqueued>, sent: usize) -> serde_json::Result<Vec<Enqueued>> {
    if jobs.len() == sent { Ok(jobs) } else { Err(serde_json::Error::custom(format!("{} jobs for {sent}", jobs.len()))) }
}

/// Which jobs [`Client::jobs`] returns. An empty one takes the newest of all.
///
/// ```
/// use systole::{JobFilter, JobState};
/// let filter = JobFilter::new().queue("mail").state(JobState::Failed).limit(50);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use]
pub struct JobFilter {
    queue: Option<String>,
    group: Option<String>,
    state: Option<JobState>,
    name: Option<String>,
    before: Option<String>,
    limit: Option<u32>,
}

impl JobFilter {
    /// Matches every job.
    ///
    /// ```
    /// let all = systole::JobFilter::new();
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Only jobs in this queue.
    ///
    /// ```
    /// let mail = systole::JobFilter::new().queue("mail");
    /// ```
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Only jobs of this [`group`](NewJob::group). Groups belong to a queue, so set that too. A
    /// server before 0.2 refuses it as [`Code::Invalid`].
    ///
    /// ```
    /// let theirs = systole::JobFilter::new().queue("exports").group("customer-42");
    /// ```
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Only jobs in this state. `Ready` includes `Scheduled`.
    ///
    /// ```
    /// let running = systole::JobFilter::new().state(systole::JobState::Active);
    /// ```
    pub fn state(mut self, state: JobState) -> Self {
        self.state = Some(state);
        self
    }

    /// Only jobs with this name.
    ///
    /// ```
    /// let welcomes = systole::JobFilter::new().name("welcome");
    /// ```
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Only jobs older than this id. Pass the last id of a page to get the next one.
    ///
    /// ```
    /// let older = systole::JobFilter::new().before("1200");
    /// ```
    pub fn before(mut self, id: impl Into<String>) -> Self {
        self.before = Some(id.into());
        self
    }

    /// At most this many, up to 200.
    ///
    /// ```
    /// let few = systole::JobFilter::new().limit(10);
    /// ```
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    fn path(&self) -> String {
        use crate::error::percent_encode as encode;
        let pairs = [
            self.queue.as_deref().map(|queue| format!("queue={}", encode(queue))),
            self.group.as_deref().map(|group| format!("group={}", encode(group))),
            self.state.map(|state| format!("state={state}")),
            self.name.as_deref().map(|name| format!("name={}", encode(name))),
            self.before.as_deref().map(|id| format!("before={}", encode(id))),
            self.limit.map(|limit| format!("limit={limit}")),
        ];
        let query: Vec<String> = pairs.into_iter().flatten().collect();
        if query.is_empty() { "/v1/jobs".into() } else { format!("/v1/jobs?{}", query.join("&")) }
    }
}

/// Changes to a queue for [`Client::update_queue`]. What you don't set stays as it is.
///
/// ```
/// use std::time::Duration;
/// use systole::QueueSettings;
///
/// let settings = QueueSettings::new().max_active(20).rate_limit(100, Duration::from_secs(60));
/// ```
#[derive(Clone, Default, Serialize)]
#[must_use]
pub struct QueueSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    paused: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_active: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_active_per_group: Option<u32>,
    /// The inner `None` becomes `null`, which removes the setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    rate_limit: Option<Option<NewRateLimit>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    push: Option<Option<NewPush>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keep_done_ms: Option<Option<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keep_failed_ms: Option<Option<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    redact_after_ms: Option<Option<i64>>,
}

#[derive(Debug, Clone, Serialize)]
struct NewRateLimit {
    limit: u32,
    per_ms: i64,
}

#[derive(Clone, Serialize)]
struct NewPush {
    url: String,
    secret: String,
}

impl fmt::Debug for QueueSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueSettings")
            .field("paused", &self.paused)
            .field("max_active", &self.max_active)
            .field("max_active_per_group", &self.max_active_per_group)
            .field("rate_limit", &self.rate_limit)
            .field("push", &self.push.as_ref().map(|push| push.as_ref().map(|push| &push.url)))
            .field("keep_done_ms", &self.keep_done_ms)
            .field("keep_failed_ms", &self.keep_failed_ms)
            .field("redact_after_ms", &self.redact_after_ms)
            .finish()
    }
}

impl QueueSettings {
    /// Changes nothing yet.
    ///
    /// ```
    /// let settings = systole::QueueSettings::new();
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// While paused, no job of the queue is claimed. Running ones go on.
    ///
    /// ```
    /// let resume = systole::QueueSettings::new().paused(false);
    /// ```
    pub fn paused(mut self, paused: bool) -> Self {
        self.paused = Some(paused);
        self
    }

    /// How many of its jobs may run at once, over all workers. `0` is no cap.
    ///
    /// ```
    /// let settings = systole::QueueSettings::new().max_active(10);
    /// ```
    pub fn max_active(mut self, jobs: u32) -> Self {
        self.max_active = Some(jobs);
        self
    }

    /// How many jobs of one [`group`](NewJob::group) may run at once. `0` is no cap. A server before
    /// 0.2 refuses it as [`Code::Invalid`].
    ///
    /// ```
    /// let fair = systole::QueueSettings::new().max_active_per_group(2);
    /// ```
    pub fn max_active_per_group(mut self, jobs: u32) -> Self {
        self.max_active_per_group = Some(jobs);
        self
    }

    /// Lets at most `limit` jobs start in each `per`.
    ///
    /// ```
    /// let settings = systole::QueueSettings::new().rate_limit(5, std::time::Duration::from_secs(1));
    /// ```
    pub fn rate_limit(mut self, limit: u32, per: Duration) -> Self {
        self.rate_limit = Some(Some(NewRateLimit { limit, per_ms: millis(per) }));
        self
    }

    /// Removes the rate limit.
    ///
    /// ```
    /// let settings = systole::QueueSettings::new().no_rate_limit();
    /// ```
    pub fn no_rate_limit(mut self) -> Self {
        self.rate_limit = Some(None);
        self
    }

    /// Makes the server POST each job to `url`, signed with `secret` (`whsec_` and base64). Check
    /// the requests with [`Webhook`](crate::Webhook).
    ///
    /// ```
    /// let secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    /// let settings = systole::QueueSettings::new().push("http://10.0.0.7/jobs", secret);
    /// ```
    pub fn push(mut self, url: impl Into<String>, secret: impl Into<String>) -> Self {
        self.push = Some(Some(NewPush { url: url.into(), secret: secret.into() }));
        self
    }

    /// Stops pushing, so that workers claim the jobs again.
    ///
    /// ```
    /// let settings = systole::QueueSettings::new().no_push();
    /// ```
    pub fn no_push(mut self) -> Self {
        self.push = Some(None);
        self
    }

    /// How long the queue keeps completed and cancelled jobs before it deletes them. `None` goes back to
    /// the server's own setting. Needs server 0.3, as do the next two.
    ///
    /// ```
    /// use std::time::Duration;
    /// let a_day = systole::QueueSettings::new().keep_done(Duration::from_secs(86_400));
    /// let default = systole::QueueSettings::new().keep_done(None);
    /// ```
    pub fn keep_done(mut self, time: impl Into<Option<Duration>>) -> Self {
        self.keep_done_ms = Some(time.into().map(millis));
        self
    }

    /// The same for failed jobs.
    ///
    /// ```
    /// use std::time::Duration;
    /// let a_week = systole::QueueSettings::new().keep_failed(Duration::from_secs(7 * 86_400));
    /// ```
    pub fn keep_failed(mut self, time: impl Into<Option<Duration>>) -> Self {
        self.keep_failed_ms = Some(time.into().map(millis));
        self
    }

    /// [Redacts](Client::redact) each job this long after it finished. With zero it happens at once, so
    /// the result of such a job always reads as `null`. `None` stops it.
    ///
    /// ```
    /// let private = systole::QueueSettings::new().redact_after(std::time::Duration::ZERO);
    /// ```
    pub fn redact_after(mut self, time: impl Into<Option<Duration>>) -> Self {
        self.redact_after_ms = Some(time.into().map(millis));
        self
    }
}

/// A schedule for [`Client::put_schedule`].
///
/// ```
/// use std::time::Duration;
/// use systole::{NewJob, NewSchedule};
///
/// let nightly = NewSchedule::cron("0 3 * * *", NewJob::new("backups")).timezone("Europe/Berlin");
/// let steady = NewSchedule::every(Duration::from_secs(60), NewJob::new("health"));
/// ```
#[derive(Debug, Clone, Serialize)]
#[must_use = "a schedule does nothing until `put_schedule` saves it"]
pub struct NewSchedule {
    #[serde(skip_serializing_if = "Option::is_none")]
    cron: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    every_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timezone: Option<String>,
    job: NewJob,
    #[serde(skip_serializing_if = "Option::is_none")]
    paused: Option<bool>,
}

impl NewSchedule {
    /// Five cron fields, or a preset such as `@daily`.
    ///
    /// ```
    /// let daily = systole::NewSchedule::cron("@daily", systole::NewJob::new("reports"));
    /// ```
    pub fn cron(expression: impl Into<String>, job: NewJob) -> Self {
        NewSchedule { cron: Some(expression.into()), every_ms: None, timezone: None, job, paused: None }
    }

    /// A fixed interval of at least a second.
    ///
    /// ```
    /// use std::time::Duration;
    /// let steady = systole::NewSchedule::every(Duration::from_secs(60), systole::NewJob::new("health"));
    /// ```
    pub fn every(interval: Duration, job: NewJob) -> Self {
        NewSchedule { cron: None, every_ms: Some(millis(interval)), timezone: None, job, paused: None }
    }

    /// The IANA time zone of the cron fields. Default `UTC`.
    ///
    /// ```
    /// # use systole::{NewJob, NewSchedule};
    /// let schedule = NewSchedule::cron("0 9 * * *", NewJob::new("reports")).timezone("Asia/Kolkata");
    /// ```
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    /// A paused schedule skips its runs.
    ///
    /// ```
    /// # use systole::{NewJob, NewSchedule};
    /// let schedule = NewSchedule::cron("@daily", NewJob::new("reports")).paused(true);
    /// ```
    pub fn paused(mut self, paused: bool) -> Self {
        self.paused = Some(paused);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(value: &impl Serialize) -> String {
        serde_json::to_string(value).unwrap()
    }

    #[test]
    fn only_what_was_set_is_sent() {
        assert_eq!(json(&NewJob::new("q")), r#"{"queue":"q"}"#);
        assert_eq!(json(&NewJob::new("q").payload(&()).group("g")), r#"{"queue":"q","payload":null,"group":"g"}"#);
        assert_eq!(json(&QueueSettings::new()), "{}");
        let settings = QueueSettings::new().no_rate_limit().max_active_per_group(2).no_push();
        assert_eq!(json(&settings), r#"{"max_active_per_group":2,"rate_limit":null,"push":null}"#);
        let settings = QueueSettings::new().keep_done(Duration::from_secs(1)).keep_failed(None).redact_after(Duration::ZERO);
        assert_eq!(json(&settings), r#"{"keep_done_ms":1000,"keep_failed_ms":null,"redact_after_ms":0}"#);
        assert_eq!(json(&NewJob::new("q").traceparent("00-a-b-01".to_owned())), r#"{"queue":"q","traceparent":"00-a-b-01"}"#);
        let schedule = NewSchedule::every(Duration::from_secs(1), NewJob::new("q"));
        assert_eq!(json(&schedule), r#"{"every_ms":1000,"job":{"queue":"q"}}"#);
    }

    #[test]
    fn filters_escape_their_values() {
        assert_eq!(JobFilter::new().path(), "/v1/jobs");
        let filter = JobFilter::new().queue("a&b").group("c d").state(JobState::Ready).before("7").limit(3);
        assert_eq!(filter.path(), "/v1/jobs?queue=a%26b&group=c%20d&state=ready&before=7&limit=3");
    }

    #[test]
    fn secrets_stay_out_of_debug_output() {
        let settings = QueueSettings::new().push("http://a", "whsec_hidden");
        let builder = Client::builder().url("http://a").token("hidden");
        let shown = format!("{settings:?} {builder:?} {:?}", builder.clone().build().unwrap());
        assert!(shown.contains("http://a") && !shown.contains("hidden"), "{shown}");
    }

    #[test]
    fn bad_settings_are_refused() {
        for url in ["", "jobs.example.com", "ftp://example.com"] {
            assert!(matches!(Client::builder().url(url).build(), Err(Error::InvalidInput(_))), "{url}");
        }
        assert!(Client::builder().url("http://a").token("a\nb").build().is_err());
        assert_eq!(Client::builder().url("https://a").build().is_ok(), cfg!(feature = "rustls-tls"));
        assert_eq!(Client::builder().url("http://a:1/jobs/").build().unwrap().transport.base(), "http://a:1/jobs");
    }

    #[tokio::test]
    async fn a_payload_that_is_not_json_is_an_error_and_not_a_panic() {
        let client = Client::builder().url("http://127.0.0.1:1").build().unwrap();
        let job = NewJob::new("q").payload(&std::collections::HashMap::from([((1, 2), 3)]));
        let error = client.enqueue(job).await.unwrap_err();
        assert!(error.to_string().contains("can't be JSON"), "{error}");
        assert!(client.enqueue_many(vec![NewJob::new("q"); 1_001]).await.is_err());
        assert!(client.enqueue_many([]).await.unwrap().is_empty());
    }
}
