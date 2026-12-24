//! What the server answers. Fields this version doesn't know are ignored.

use std::fmt;
use std::time::{Duration, SystemTime};

use serde::de::DeserializeOwned;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::error::Error;
use crate::time::{duration, millis, optional_duration, optional_time, time};

/// A JSON value exactly as the server sent it. [`parse`](Json::parse) turns it into your type.
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// if let Some(found) = client.job("42").await? {
///     let (a, b): (i64, i64) = found.payload.parse()?;
///     println!("{a} + {b} = {}", found.result.get());
/// }
/// # Ok(()) }
/// ```
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Json(Box<RawValue>);

impl Json {
    pub(crate) fn new<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<Self> {
        serde_json::value::to_raw_value(value).map(Json)
    }

    /// The JSON text.
    ///
    /// ```
    /// # fn f(job: systole::JobDetail) {
    /// println!("{}", job.payload.get());
    /// # }
    /// ```
    pub fn get(&self) -> &str {
        self.0.get()
    }

    /// Reads the value as a `T`. Use [`serde_json::Value`] to take anything.
    ///
    /// ```
    /// # fn f(job: systole::JobDetail) -> Result<(), systole::Error> {
    /// let payload: serde_json::Value = job.payload.parse()?;
    /// # Ok(()) }
    /// ```
    pub fn parse<T: DeserializeOwned>(&self) -> Result<T, Error> {
        self.parse_as("the JSON value")
    }

    pub(crate) fn parse_as<T: DeserializeOwned>(&self, what: impl Into<String>) -> Result<T, Error> {
        serde_json::from_str(self.get()).map_err(|source| Error::decode(what, source))
    }
}

impl fmt::Debug for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.get())
    }
}

impl fmt::Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.get())
    }
}

/// Where a job is in its life.
///
/// ```
/// use systole::JobState;
/// assert_eq!(JobState::Failed.as_str(), "failed");
/// assert!(JobState::Failed.is_finished() && !JobState::Waiting.is_finished());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum JobState {
    /// Ready, but its time has not come yet.
    Scheduled,
    /// A worker can claim it.
    Ready,
    /// A worker runs it.
    Active,
    /// It sleeps or waits for a signal.
    Waiting,
    /// It succeeded.
    Completed,
    /// It has no attempts left, or its error was fatal.
    Failed,
    /// Somebody cancelled it.
    Cancelled,
    /// Nobody knows whether its last attempt did its work, so a person has to
    /// [settle](crate::Client::settle), [retry](crate::Client::retry) or cancel it.
    Held,
    /// It waits for the jobs in its [`after`](crate::NewJob::after).
    Blocked,
    /// A state from a newer server.
    #[serde(other)]
    Unknown,
}

impl JobState {
    /// The state as the server writes it.
    ///
    /// ```
    /// assert_eq!(systole::JobState::Ready.as_str(), "ready");
    /// ```
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Scheduled => "scheduled",
            JobState::Ready => "ready",
            JobState::Active => "active",
            JobState::Waiting => "waiting",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
            JobState::Held => "held",
            JobState::Blocked => "blocked",
            JobState::Unknown => "unknown",
        }
    }

    /// Whether the job is completed, failed or cancelled.
    ///
    /// ```
    /// assert!(systole::JobState::Completed.is_finished());
    /// ```
    pub fn is_finished(self) -> bool {
        matches!(self, JobState::Completed | JobState::Failed | JobState::Cancelled)
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What happens to a job whose worker or webhook gets lost, for [`NewJob::on_lost`](crate::NewJob::on_lost).
///
/// ```
/// use systole::{NewJob, OnLost};
/// let payout = NewJob::new("payouts").on_lost(OnLost::Hold);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum OnLost {
    /// It runs again, if attempts are left.
    Retry,
    /// It is [`Held`](JobState::Held) until a person decides.
    Hold,
    /// Something from a newer server. Only for reading: a new job can't have it.
    #[serde(other)]
    Unknown,
}

/// A job that another one waits for.
///
/// ```
/// # fn f(found: systole::JobDetail) {
/// for other in found.after.iter().flatten().filter(|other| other.waiting) {
///     println!("still waits for {}", other.id);
/// }
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct AwaitedJob {
    /// Its id.
    pub id: String,
    /// How it ended once that counted, and its state now before that. `None` if it was deleted.
    pub state: Option<JobState>,
    /// Whether it still holds the other job up.
    pub waiting: bool,
}

/// How long a failed job waits before its next attempt.
///
/// ```
/// use std::time::Duration;
/// use systole::{Backoff, NewJob};
///
/// let patient = Backoff::exponential(Duration::from_secs(10), Duration::from_secs(3_600));
/// let job = NewJob::new("mail").backoff(patient);
/// let steady = NewJob::new("mail").backoff(Backoff::fixed(Duration::from_secs(5)));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Backoff {
    /// Whether the delay grows.
    pub kind: BackoffKind,
    /// The first delay.
    #[serde(rename = "base_ms", deserialize_with = "duration")]
    pub base: Duration,
    /// The longest delay. A fixed backoff doesn't use it.
    #[serde(rename = "max_ms", deserialize_with = "duration")]
    pub max: Duration,
}

impl Backoff {
    /// The same delay every time.
    ///
    /// ```
    /// let five = systole::Backoff::fixed(std::time::Duration::from_secs(5));
    /// ```
    pub fn fixed(delay: Duration) -> Self {
        Backoff { kind: BackoffKind::Fixed, base: delay, max: delay }
    }

    /// Doubles from `base` with each attempt, up to `max`. The default is 1 s to 1 h.
    ///
    /// ```
    /// use std::time::Duration;
    /// let growing = systole::Backoff::exponential(Duration::from_secs(1), Duration::from_secs(60));
    /// ```
    pub fn exponential(base: Duration, max: Duration) -> Self {
        Backoff { kind: BackoffKind::Exponential, base, max }
    }
}

impl Serialize for Backoff {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = serializer.serialize_struct("Backoff", 3)?;
        out.serialize_field("kind", &self.kind)?;
        out.serialize_field("base_ms", &millis(self.base))?;
        if self.kind == BackoffKind::Fixed {
            out.skip_field("max_ms")?;
        } else {
            out.serialize_field("max_ms", &millis(self.max))?;
        }
        out.end()
    }
}

/// How a [`Backoff`] grows.
///
/// ```
/// use std::time::Duration;
/// use systole::{Backoff, BackoffKind};
/// assert_eq!(Backoff::fixed(Duration::from_secs(1)).kind, BackoffKind::Fixed);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum BackoffKind {
    /// It doesn't.
    Fixed,
    /// It doubles.
    Exponential,
    /// A kind from a newer server.
    #[serde(other)]
    Unknown,
}

/// The answer to an enqueue.
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// let added = client.enqueue(systole::NewJob::new("mail").unique_key("welcome:42")).await?;
/// if added.duplicate {
///     println!("already there as {}", added.id);
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Enqueued {
    /// The job's id.
    pub id: String,
    /// A job with the same unique key was already there, and `id` is that job.
    pub duplicate: bool,
    /// That job got the values of the new one. Always `false` before server 0.3.
    #[serde(default)]
    pub replaced: bool,
}

/// The answer to [`Client::enqueue_many_then`](crate::Client::enqueue_many_then).
///
/// ```
/// # fn f(added: systole::EnqueuedThen) {
/// println!("{} runs after {} jobs", added.then.id, added.jobs.len());
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct EnqueuedThen {
    /// The batch, in order.
    pub jobs: Vec<Enqueued>,
    /// The job after it.
    pub then: Enqueued,
}

/// A job as [`Client::jobs`](crate::Client::jobs) lists it.
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// use systole::{JobFilter, JobState};
///
/// for job in client.jobs(JobFilter::new().state(JobState::Failed)).await? {
///     println!("{} {}: {}", job.id, job.name, job.error.unwrap_or_default());
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Job {
    /// Unique on this server. Newer jobs have higher ones.
    pub id: String,
    /// The queue it is in.
    pub queue: String,
    /// Which handler runs it.
    pub name: String,
    /// Where it is in its life.
    pub state: JobState,
    /// -100 to 100, higher first.
    pub priority: i32,
    /// When it may run, or may run again.
    #[serde(deserialize_with = "time")]
    pub run_at: SystemTime,
    /// How many attempts have started.
    pub attempt: u32,
    /// How many may start.
    pub max_attempts: u32,
    /// The worker that runs it, or ran it last.
    pub worker: Option<String>,
    /// When that worker loses it unless it reports back.
    #[serde(default, deserialize_with = "optional_time")]
    pub lease_until: Option<SystemTime>,
    /// The wait between attempts.
    pub backoff: Backoff,
    /// What happens when its worker gets lost. `None` before server 0.3.
    pub on_lost: Option<OnLost>,
    /// Blocks other jobs with the same key.
    pub unique_key: Option<String>,
    /// The group it counts towards. Always `None` before server 0.2.
    pub group: Option<String>,
    /// The schedule that added it.
    pub schedule: Option<String>,
    /// The W3C trace context it was added with. Always `None` before server 0.3.
    pub traceparent: Option<String>,
    /// Its payload, result, errors, steps and signals were removed, by
    /// [`redact`](crate::Client::redact) or its queue's settings.
    #[serde(default)]
    pub redacted: bool,
    /// When it was added.
    #[serde(deserialize_with = "time")]
    pub created_at: SystemTime,
    /// When its last attempt started.
    #[serde(default, deserialize_with = "optional_time")]
    pub started_at: Option<SystemTime>,
    /// When it finished.
    #[serde(default, deserialize_with = "optional_time")]
    pub finished_at: Option<SystemTime>,
    /// 0 to 100, as its handler reported it.
    pub progress: u8,
    /// Why its last attempt failed. Cut to 1,000 characters in lists.
    pub error: Option<String>,
}

/// Everything about one job, from [`Client::job`](crate::Client::job).
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// if let Some(found) = client.job("42").await? {
///     println!("{} after {} failed attempts", found.job.state, found.attempts.len());
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct JobDetail {
    /// What lists show too.
    pub job: Job,
    /// What it was enqueued with. `null` if the job is [`redacted`](Job::redacted).
    pub payload: Json,
    /// What its handler returned. `null` until then, and again once the job is
    /// [`redacted`](Job::redacted). So parse it as an `Option` if that can happen.
    pub result: Json,
    /// The failed attempts, oldest first.
    pub attempts: Vec<Attempt>,
    /// Its saved steps. Names with a `$` belong to the client.
    pub steps: Vec<Step>,
    /// The signals it received.
    pub signals: Vec<Signal>,
    /// The jobs it waits or waited for. `None` without any.
    pub after: Option<Vec<AwaitedJob>>,
}

impl JobDetail {
    pub(crate) fn read(text: &[u8]) -> serde_json::Result<Self> {
        // `serde(flatten)` can't hold raw JSON, so this reads the object once for each half.
        #[derive(Deserialize)]
        struct Rest {
            payload: Json,
            result: Json,
            attempts: Vec<Attempt>,
            steps: Vec<Step>,
            signals: Vec<Signal>,
            after: Option<Vec<AwaitedJob>>,
        }
        let job = serde_json::from_slice(text)?;
        let Rest { payload, result, attempts, steps, signals, after } = serde_json::from_slice(text)?;
        Ok(JobDetail { job, payload, result, attempts, steps, signals, after })
    }
}

/// A failed attempt.
///
/// ```
/// # fn f(found: systole::JobDetail) {
/// for attempt in &found.attempts {
///     println!("attempt {} on {}: {}", attempt.attempt, attempt.worker, attempt.error);
/// }
/// # }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Attempt {
    /// 1 for the first.
    pub attempt: u32,
    /// Who ran it.
    pub worker: String,
    /// When it started.
    #[serde(deserialize_with = "time")]
    pub started_at: SystemTime,
    /// When it failed.
    #[serde(deserialize_with = "time")]
    pub ended_at: SystemTime,
    /// Why it failed.
    pub error: String,
}

/// A saved step.
///
/// ```
/// # fn f(found: systole::JobDetail) {
/// for step in &found.steps {
///     println!("{} = {}", step.key, step.result);
/// }
/// # }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Step {
    /// The key it was saved under.
    pub key: String,
    /// What it returned.
    pub result: Json,
}

/// A signal that a job received.
///
/// ```
/// # fn f(found: systole::JobDetail) {
/// let approved = found.signals.iter().any(|signal| signal.name == "approval");
/// # }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Signal {
    /// Its name.
    pub name: String,
    /// What came with it.
    pub payload: Json,
}

/// A queue with its settings and counts.
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// let mail = client.queue("mail").await?;
/// println!("{} ready, {} running", mail.counts.ready, mail.counts.active);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Queue {
    /// Its name.
    pub name: String,
    /// Whether claims skip it.
    pub paused: bool,
    /// How many of its jobs may run at once. `0` is no cap.
    pub max_active: u32,
    /// How many jobs of one group may run at once. `0` is no cap, and always so before server 0.2.
    #[serde(default)]
    pub max_active_per_group: u32,
    /// How often its jobs may be claimed.
    pub rate_limit: Option<RateLimit>,
    /// Where the server delivers its jobs, if it does.
    pub push: Option<Push>,
    /// How long it keeps completed and cancelled jobs. `None` is the server's own setting.
    #[serde(default, rename = "keep_done_ms", deserialize_with = "optional_duration")]
    pub keep_done: Option<Duration>,
    /// The same for failed jobs.
    #[serde(default, rename = "keep_failed_ms", deserialize_with = "optional_duration")]
    pub keep_failed: Option<Duration>,
    /// How long after a job finished it is [redacted](crate::Client::redact). `None` is never.
    #[serde(default, rename = "redact_after_ms", deserialize_with = "optional_duration")]
    pub redact_after: Option<Duration>,
    /// How many jobs it holds.
    pub counts: Counts,
    /// Since when the oldest job that could run has been able to. `None` without one, and before server 0.2.
    #[serde(default, deserialize_with = "optional_time")]
    pub oldest_ready_at: Option<SystemTime>,
}

/// At most `limit` claims in each `per`.
///
/// ```
/// # fn f(queue: systole::Queue) {
/// if let Some(rate) = queue.rate_limit {
///     println!("{} every {:?}", rate.limit, rate.per);
/// }
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct RateLimit {
    /// How many claims.
    pub limit: u32,
    /// In how much time.
    #[serde(rename = "per_ms", deserialize_with = "duration")]
    pub per: Duration,
}

/// Where the server delivers a queue's jobs. It never returns the secret.
///
/// ```
/// # fn f(queue: systole::Queue) {
/// if let Some(push) = queue.push {
///     println!("delivered to {}", push.url);
/// }
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Push {
    /// The address.
    pub url: String,
}

/// How many jobs a queue holds in each state.
///
/// ```
/// # fn f(queue: systole::Queue) {
/// let unfinished = queue.counts.ready + queue.counts.active + queue.counts.waiting;
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Counts {
    /// Ready and scheduled ones.
    pub ready: u64,
    /// Running ones.
    pub active: u64,
    /// Sleeping ones and those that wait for a signal.
    pub waiting: u64,
    /// Until they are deleted.
    pub completed: u64,
    /// Until they are deleted.
    pub failed: u64,
    /// Until they are deleted.
    pub cancelled: u64,
    /// Those that a person has to decide about.
    #[serde(default)]
    pub held: u64,
    /// Those that wait for other jobs.
    #[serde(default)]
    pub blocked: u64,
}

/// A schedule as the server holds it. [`NewSchedule`](crate::NewSchedule) makes one.
///
/// ```
/// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
/// for schedule in client.schedules().await? {
///     println!("{} runs next at {:?}", schedule.name, schedule.next_at);
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct Schedule {
    /// Its name.
    pub name: String,
    /// The cron expression, unless it runs at a fixed interval.
    pub cron: Option<String>,
    /// The interval, unless it runs by cron.
    #[serde(default, rename = "every_ms", deserialize_with = "optional_duration")]
    pub every: Option<Duration>,
    /// The time zone of the cron expression.
    pub timezone: Option<String>,
    /// The body that each run enqueues.
    pub job: Json,
    /// Whether it skips its runs.
    pub paused: bool,
    /// When it runs next.
    #[serde(deserialize_with = "time")]
    pub next_at: SystemTime,
    /// When it last ran.
    #[serde(default, deserialize_with = "optional_time")]
    pub last_at: Option<SystemTime>,
    /// The id of the job it added then.
    pub last_job: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct Jobs<T> {
    pub(crate) jobs: Vec<T>,
}

#[derive(Deserialize)]
pub(crate) struct Queues {
    pub(crate) queues: Vec<Queue>,
}

#[derive(Deserialize)]
pub(crate) struct Schedules {
    pub(crate) schedules: Vec<Schedule>,
}

#[derive(Deserialize)]
pub(crate) struct State {
    pub(crate) state: JobState,
}

#[derive(Deserialize)]
pub(crate) struct Claimed {
    pub(crate) id: String,
    pub(crate) lease: String,
    pub(crate) queue: String,
    pub(crate) name: String,
    pub(crate) payload: Json,
    pub(crate) group: Option<String>,
    pub(crate) attempt: u32,
    pub(crate) max_attempts: u32,
    pub(crate) lease_until: i64,
    pub(crate) steps: Vec<Step>,
    pub(crate) signals: Vec<Signal>,
    pub(crate) after: Option<Vec<AwaitedJob>>,
    /// `None` if the server doesn't say.
    pub(crate) on_lost: Option<OnLost>,
    pub(crate) traceparent: Option<String>,
}

/// `{"error":{"code","message"}}`, as a whole answer or as one entry of a batch.
#[derive(Deserialize)]
pub(crate) struct Refusal {
    pub(crate) code: String,
    #[serde(default)]
    pub(crate) message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    const JOB: &str = r#"{"id":"1","queue":"q","name":"","state":"ready","priority":-3,"run_at":5,"attempt":0,"max_attempts":5,
        "worker":null,"lease_until":null,"backoff":{"kind":"exponential","base_ms":1000,"max_ms":3600000},"unique_key":null,
        "schedule":null,"created_at":5,"started_at":null,"finished_at":null,"progress":0,"error":null,"result":null,"payload":PAYLOAD,
        "attempts":[],"steps":[{"key":"a","result":1e999}],"signals":[]EXTRA}"#;

    fn detail(payload: &str, extra: &str) -> serde_json::Result<JobDetail> {
        JobDetail::read(JOB.replace("PAYLOAD", payload).replace("EXTRA", extra).as_bytes())
    }

    #[test]
    fn answers_of_older_and_newer_servers_read_the_same() {
        let old = detail("null", "").unwrap();
        assert_eq!((old.job.group, old.job.priority, old.job.on_lost, old.after), (None, -3, None, None));
        assert_eq!((old.job.traceparent, old.job.redacted), (None, false));
        let redacted = detail("null", r#","traceparent":"00-a-b-01","redacted":true"#).unwrap();
        assert_eq!((redacted.job.traceparent.as_deref(), redacted.job.redacted), (Some("00-a-b-01"), true));
        assert_eq!(redacted.result.parse::<Option<String>>().unwrap(), None);
        let waits = r#","on_lost":"ask","after":[{"id":"3","state":"paused","waiting":true},{"id":"4","state":null,"waiting":false}]"#;
        let waits = detail("null", waits).unwrap();
        assert_eq!(waits.job.on_lost, Some(OnLost::Unknown));
        let states: Vec<_> = waits.after.unwrap().into_iter().map(|other| (other.state, other.waiting)).collect();
        assert_eq!(states, [(Some(JobState::Unknown), true), (None, false)]);
        assert!(!serde_json::from_str::<Enqueued>(r#"{"id":"1","duplicate":true}"#).unwrap().replaced);
        let new = detail("null", r#","group":"acme","surprise":{"a":[1]}"#).unwrap();
        assert_eq!(new.job.group.as_deref(), Some("acme"));
        assert_eq!(serde_json::from_str::<JobState>(r#""paused""#).unwrap(), JobState::Unknown);
        let queue = r#"{"name":"q","paused":false,"max_active":0,"rate_limit":{"limit":1,"per_ms":9},"push":null,
            "counts":{"ready":0,"active":0,"waiting":0,"completed":0,"failed":0,"cancelled":0}}"#;
        assert_eq!(serde_json::from_str::<Queue>(queue).unwrap().max_active_per_group, 0);
        let old = serde_json::from_str::<Queue>(queue).unwrap();
        assert_eq!((old.oldest_ready_at, old.keep_done, old.keep_failed, old.redact_after), (None, None, None, None));
        let kept = queue.replacen('{', r#"{"keep_done_ms":1000,"keep_failed_ms":null,"redact_after_ms":0,"#, 1);
        let kept = serde_json::from_str::<Queue>(&kept).unwrap();
        assert_eq!((kept.keep_done, kept.keep_failed, kept.redact_after), (Some(Duration::from_secs(1)), None, Some(Duration::ZERO)));
        let counts = serde_json::from_str::<Queue>(queue).unwrap().counts;
        assert_eq!((counts.held, counts.blocked), (0, 0));
        let capped = queue.replacen('{', r#"{"max_active_per_group":2,"oldest_ready_at":7,"surprise":1,"#, 1);
        let capped = serde_json::from_str::<Queue>(&capped).unwrap();
        assert_eq!((capped.max_active_per_group, capped.oldest_ready_at), (2, Some(SystemTime::UNIX_EPOCH + Duration::from_millis(7))));
    }

    #[test]
    fn payloads_nobody_can_parse_only_fail_when_parsed() {
        let deep = format!("{}{}", "[".repeat(5_000), "]".repeat(5_000));
        let job = detail(&deep, "").unwrap();
        assert!(matches!(job.payload.parse::<serde_json::Value>(), Err(Error::Decode { .. })));
        assert_eq!(job.steps.first().unwrap().result.get(), "1e999");
    }

    #[test]
    fn a_fixed_backoff_leaves_out_the_maximum() {
        let fixed = serde_json::to_string(&Backoff::fixed(Duration::from_millis(5))).unwrap();
        assert_eq!(fixed, r#"{"kind":"fixed","base_ms":5}"#);
    }
}
