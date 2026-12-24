use std::time::{Duration, SystemTime};

use serde::Serialize;

use crate::error::{Error, MAX_NAME, check_name};
use crate::model::{Backoff, Json, OnLost};
use crate::time::{millis, unix_millis};

/// A job to add. Only the queue is required.
///
/// ```
/// use serde::Serialize;
/// use std::time::Duration;
/// use systole::NewJob;
///
/// #[derive(Serialize)]
/// struct Welcome<'a> {
///     to: &'a str,
/// }
///
/// let job = NewJob::new("mail")
///     .name("welcome")
///     .payload(&Welcome { to: "ada@example.com" })
///     .delay(Duration::from_secs(60))
///     .unique_key("welcome:42");
/// ```
#[derive(Debug, Clone, Serialize)]
#[must_use = "a job does nothing until it is enqueued"]
pub struct NewJob {
    pub(crate) queue: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Json>,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delay_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_attempts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backoff: Option<Backoff>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unique_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unique_for_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    on_duplicate: Option<OnDuplicate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    on_lost: Option<OnLost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<After>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) traceparent: Option<String>,
    /// Why the payload is not JSON. Reported when the job is sent, so that calls can be chained.
    #[serde(skip)]
    broken: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct After {
    jobs: Vec<String>,
    when: When,
}

/// When the jobs that another one waits for are done.
///
/// ```
/// use systole::{NewJob, When};
/// let cleanup = NewJob::new("books").after(["41", "42"], When::Finished);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum When {
    /// Each must complete. If one fails or is cancelled, the job stays blocked, since a retry can
    /// still complete that one.
    Completed,
    /// Each must have completed, failed for good or been cancelled.
    Finished,
}

/// What an enqueue does when another job has the unique key.
///
/// ```
/// use systole::{NewJob, OnDuplicate};
/// let digest = NewJob::new("mail").unique_key("digest:42").on_duplicate(OnDuplicate::Replace);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum OnDuplicate {
    /// Leaves the other job as it is.
    Keep,
    /// Gives the other job the new values, as long as no worker has ever had it.
    Replace,
}

impl NewJob {
    /// A job in `queue`, which appears with its first job.
    ///
    /// ```
    /// let job = systole::NewJob::new("mail");
    /// ```
    pub fn new(queue: impl Into<String>) -> Self {
        NewJob {
            queue: queue.into(),
            name: None,
            payload: None,
            priority: None,
            delay_ms: None,
            run_at: None,
            max_attempts: None,
            backoff: None,
            unique_key: None,
            unique_for_ms: None,
            group: None,
            on_duplicate: None,
            on_lost: None,
            after: None,
            traceparent: None,
            broken: None,
        }
    }

    /// Which handler runs it. Default `""`.
    ///
    /// ```
    /// let job = systole::NewJob::new("mail").name("welcome");
    /// ```
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// What the handler gets, up to 1 MiB of JSON. Default `null`. If it can't be JSON, sending the
    /// job fails.
    ///
    /// ```
    /// let job = systole::NewJob::new("sums").payload(&(1, 2));
    /// ```
    pub fn payload<T: Serialize + ?Sized>(mut self, payload: &T) -> Self {
        match Json::new(payload) {
            Ok(json) => (self.payload, self.broken) = (Some(json), None),
            Err(error) => self.broken = Some(error.to_string()),
        }
        self
    }

    /// -100 to 100, higher first. Default 0.
    ///
    /// ```
    /// let urgent = systole::NewJob::new("mail").priority(50);
    /// ```
    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Waits this long before the first attempt. Not together with [`run_at`](NewJob::run_at).
    ///
    /// ```
    /// let job = systole::NewJob::new("mail").delay(std::time::Duration::from_secs(300));
    /// ```
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay_ms = Some(millis(delay));
        self
    }

    /// Waits until this time before the first attempt. A schedule's job can't have it.
    ///
    /// ```
    /// use std::time::{Duration, SystemTime};
    /// let job = systole::NewJob::new("mail").run_at(SystemTime::now() + Duration::from_secs(300));
    /// ```
    pub fn run_at(mut self, time: SystemTime) -> Self {
        self.run_at = Some(unix_millis(time));
        self
    }

    /// 1 to 1,000. Default 5.
    ///
    /// ```
    /// let once = systole::NewJob::new("mail").max_attempts(1);
    /// ```
    pub fn max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = Some(attempts);
        self
    }

    /// The wait between attempts. Default: exponential from 1 s to 1 h.
    ///
    /// ```
    /// use std::time::Duration;
    /// let job = systole::NewJob::new("mail").backoff(systole::Backoff::fixed(Duration::from_secs(5)));
    /// ```
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = Some(backoff);
        self
    }

    /// Refuses a second job with this key until the first one finishes, or for
    /// [`unique_for`](NewJob::unique_for). The client then repeats the enqueue after a network
    /// failure. If the first job has already finished by then, the repeat adds a second one, unless
    /// `unique_for` covers the retries.
    ///
    /// ```
    /// let job = systole::NewJob::new("mail").unique_key("welcome:42");
    /// ```
    pub fn unique_key(mut self, key: impl Into<String>) -> Self {
        self.unique_key = Some(key.into());
        self
    }

    /// Holds the unique key for this long from when the job is created, whether it finishes or not.
    ///
    /// ```
    /// use std::time::Duration;
    /// let daily = systole::NewJob::new("mail").unique_key("digest:42").unique_for(Duration::from_secs(86_400));
    /// ```
    pub fn unique_for(mut self, window: Duration) -> Self {
        self.unique_for_ms = Some(millis(window));
        self
    }

    /// The group it counts towards, such as a customer. See
    /// [`QueueSettings::max_active_per_group`](crate::QueueSettings::max_active_per_group). A server
    /// before 0.2 refuses it as [`Code::Invalid`](crate::Code::Invalid).
    ///
    /// ```
    /// let job = systole::NewJob::new("exports").group("customer-42");
    /// ```
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// What to do when another job has the [`unique_key`](NewJob::unique_key). Default
    /// [`Keep`](OnDuplicate::Keep). Needs server 0.3.
    ///
    /// With [`Replace`](OnDuplicate::Replace) the last write wins. An enqueue that is repeated after a
    /// lost answer can undo values that somebody else wrote in between.
    ///
    /// ```
    /// use std::time::Duration;
    /// use systole::{NewJob, OnDuplicate};
    /// let job = NewJob::new("mail").payload(&["a", "b"]).delay(Duration::from_secs(60)).unique_key("digest:42");
    /// let latest = job.on_duplicate(OnDuplicate::Replace);
    /// ```
    pub fn on_duplicate(mut self, on_duplicate: OnDuplicate) -> Self {
        self.on_duplicate = Some(on_duplicate);
        self
    }

    /// What to do when the worker or webhook that runs the job gets lost. Default
    /// [`Retry`](OnLost::Retry). [`Hold`](OnLost::Hold) is for work that must not silently run twice.
    /// An attempt that fails is tried again either way. Needs server 0.3.
    ///
    /// ```
    /// let payout = systole::NewJob::new("payouts").on_lost(systole::OnLost::Hold);
    /// ```
    pub fn on_lost(mut self, on_lost: OnLost) -> Self {
        self.on_lost = Some(on_lost);
        self
    }

    /// Keeps the job [`Blocked`](crate::JobState::Blocked) until 1 to 1,000 other jobs are done. Not
    /// together with a delay, or in a schedule. Needs server 0.3.
    /// [`Client::enqueue_many_then`](crate::Client::enqueue_many_then) adds a job after a whole batch.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::{NewJob, When};
    /// let page = client.enqueue(NewJob::new("books").name("page")).await?;
    /// client.enqueue(NewJob::new("books").name("bind").after([page.id], When::Completed)).await?;
    /// # Ok(()) }
    /// ```
    pub fn after(mut self, jobs: impl IntoIterator<Item = impl Into<String>>, when: When) -> Self {
        self.after = Some(After { jobs: jobs.into_iter().map(Into::into).collect(), when });
        self
    }

    /// The W3C trace context that the job belongs to. A handler finds it in
    /// [`JobInfo::traceparent`](crate::JobInfo::traceparent). With the `tracing` feature the client can
    /// set it by itself, and one that you give wins. Not in a schedule. Needs server 0.3.
    ///
    /// ```
    /// let header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    /// let job = systole::NewJob::new("mail").traceparent(header.to_owned());
    ///
    /// # fn f(ctx: systole::Context) {
    /// // A job that belongs to the same trace as the one that adds it, if that is in any.
    /// let job = systole::NewJob::new("mail").traceparent(ctx.info().traceparent.clone());
    /// # }
    /// ```
    pub fn traceparent(mut self, traceparent: impl Into<Option<String>>) -> Self {
        self.traceparent = traceparent.into();
        self
    }

    pub(crate) fn check(&self) -> Result<(), Error> {
        if let Some(why) = &self.broken {
            return Err(Error::InvalidInput(format!("the payload can't be JSON: {why}")));
        }
        if self.on_lost == Some(OnLost::Unknown) {
            return Err(Error::InvalidInput("OnLost::Unknown is only for reading what a newer server says".into()));
        }
        check_name("queue", &self.queue, MAX_NAME)
    }

    pub(crate) fn repeatable(&self) -> bool {
        self.unique_key.is_some()
    }
}
