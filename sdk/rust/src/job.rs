use std::time::{Duration, SystemTime};

use serde::Serialize;

use crate::error::{Error, MAX_NAME, check_name};
use crate::model::{Backoff, Json};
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
    queue: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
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
    /// Why the payload is not JSON. Reported when the job is sent, so that calls can be chained.
    #[serde(skip)]
    broken: Option<String>,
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

    pub(crate) fn check(&self) -> Result<(), Error> {
        if let Some(why) = &self.broken {
            return Err(Error::InvalidInput(format!("the payload can't be JSON: {why}")));
        }
        check_name("queue", &self.queue, MAX_NAME)
    }

    pub(crate) fn repeatable(&self) -> bool {
        self.unique_key.is_some()
    }
}
