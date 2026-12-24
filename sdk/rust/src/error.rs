use std::error::Error as StdError;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

/// What went wrong with a call.
///
/// ```
/// use systole::{Code, Error};
///
/// fn explain(error: &Error) -> &'static str {
///     match error {
///         Error::Api { code: Code::Conflict, .. } => "somebody was faster",
///         Error::Api { .. } => "the server refused",
///         _ if error.outcome_unknown() => "it may have happened or not",
///         _ => "it did not happen",
///     }
/// }
/// # explain(&Error::InvalidInput("x".into()));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the call.
    #[non_exhaustive]
    Api {
        /// Why. Match on this.
        code: Code,
        /// The HTTP status.
        status: u16,
        /// The server's explanation, for people.
        message: String,
        /// The method and path of the call.
        request: String,
    },
    /// No answer came.
    #[non_exhaustive]
    Network {
        /// Whether the server may have received the call. `false` if no connection was made.
        sent: bool,
        /// The method and path of the call.
        request: String,
        /// The failure underneath.
        source: Box<dyn StdError + Send + Sync>,
    },
    /// An answer that is not the server's, such as a proxy's error page.
    #[non_exhaustive]
    UnexpectedResponse {
        /// The HTTP status.
        status: u16,
        /// What was wrong with it.
        message: String,
        /// The method and path of the call.
        request: String,
    },
    /// The arguments can't work, so nothing was sent.
    InvalidInput(String),
    /// JSON that does not fit the type you asked for.
    #[non_exhaustive]
    Decode {
        /// Which value it was.
        what: String,
        /// How it does not fit.
        source: serde_json::Error,
    },
    /// The job's handler has to stop. Let this pass with `?`.
    Stopped(StopReason),
}

impl Error {
    /// The server's code, if the server refused the call.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// use systole::Code;
    ///
    /// if let Err(error) = client.retry("42").await {
    ///     assert_eq!(error.code(), Some(&Code::NotFound));
    /// }
    /// # Ok(()) }
    /// ```
    pub fn code(&self) -> Option<&Code> {
        match self {
            Error::Api { code, .. } => Some(code),
            _ => None,
        }
    }

    /// Whether a write may have happened although the call failed. If one try got no answer and a
    /// later one was refused, that is still so, and the refusal is the error's `source`.
    ///
    /// ```
    /// # async fn f(client: systole::Client) -> Result<(), systole::Error> {
    /// if let Err(error) = client.enqueue(systole::NewJob::new("mail")).await {
    ///     if error.outcome_unknown() {
    ///         // Adding it again could make two jobs. A unique key prevents that while it is held.
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    pub fn outcome_unknown(&self) -> bool {
        match self {
            // Only our server's own refusals are certain. A proxy may answer after the server did its work.
            Error::Api { code, status, .. } => *code == Code::CommitUnknown || (*status >= 500 && !self.overloaded()),
            Error::Network { sent, .. } => *sent,
            Error::UnexpectedResponse { status, .. } => *status >= 500 || (200..300).contains(status),
            _ => false,
        }
    }

    /// Whether to send the call again.
    pub(crate) fn worth_repeating(&self, repeatable: bool) -> bool {
        match self {
            // Nothing reached the server, so even an enqueue can't happen twice.
            Error::Network { sent: false, .. } => true,
            // The server says this before it writes anything.
            _ if self.overloaded() => true,
            // The server did act on a 2xx. A repeat would get the same unusable answer.
            Error::UnexpectedResponse { status, .. } => repeatable && *status >= 500,
            _ => repeatable && self.outcome_unknown(),
        }
    }

    fn overloaded(&self) -> bool {
        matches!(self, Error::Api { code: Code::Overloaded, status: 503, .. })
    }

    /// The error for a write whose earlier try may have worked: how the last try failed doesn't change that.
    pub(crate) fn after_unknown(self) -> Self {
        let request = match &self {
            Error::Api { request, .. } | Error::Network { request, .. } | Error::UnexpectedResponse { request, .. } => request.clone(),
            _ => return self,
        };
        if self.outcome_unknown() { self } else { Error::Network { sent: true, request, source: Box::new(self) } }
    }

    /// Whether the job behind a lease is no longer ours.
    pub(crate) fn lease_gone(&self) -> bool {
        matches!(self.code(), Some(Code::LeaseLost | Code::NotFound))
    }

    /// What is malformed or too large today is malformed or too large tomorrow. A proxy in front of the
    /// server may have a size limit of its own.
    pub(crate) fn permanent(&self) -> bool {
        matches!(self, Error::InvalidInput(_) | Error::Decode { .. } | Error::UnexpectedResponse { status: 413, .. })
            || matches!(self.code(), Some(Code::Invalid | Code::TooLarge))
    }

    pub(crate) fn decode(what: impl Into<String>, source: serde_json::Error) -> Self {
        Error::Decode { what: what.into(), source }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Api { code, message, request, .. } => write!(f, "{request}: {message} ({code})"),
            Error::Network { request, .. } => write!(f, "{request}: no answer"),
            Error::UnexpectedResponse { status, message, request } => write!(f, "{request}: {message} (HTTP {status})"),
            Error::InvalidInput(message) => f.write_str(message),
            Error::Decode { what, .. } => write!(f, "{what} does not fit"),
            Error::Stopped(reason) => reason.fmt(f),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Error::Network { source, .. } => Some(&**source),
            Error::Decode { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// The codes the server answers with.
///
/// ```
/// use systole::Code;
/// assert_eq!(Code::LeaseLost.as_str(), "lease_lost");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Code {
    /// The request breaks a rule. The message says which.
    Invalid,
    /// The token is missing or wrong.
    Unauthorized,
    /// The token has no right to this.
    Forbidden,
    /// There is no such job, queue or schedule.
    NotFound,
    /// The job's state does not allow this.
    Conflict,
    /// Another worker may have the job now.
    LeaseLost,
    /// A body or a value is over its limit.
    TooLarge,
    /// The server is busy and did nothing. Calls are repeated on this.
    Overloaded,
    /// The server could not confirm that it saved the change.
    CommitUnknown,
    /// A code from a newer server.
    Other(String),
}

impl Code {
    /// The code as the server writes it.
    ///
    /// ```
    /// assert_eq!(systole::Code::NotFound.as_str(), "not_found");
    /// ```
    pub fn as_str(&self) -> &str {
        match self {
            Code::Invalid => "invalid",
            Code::Unauthorized => "unauthorized",
            Code::Forbidden => "forbidden",
            Code::NotFound => "not_found",
            Code::Conflict => "conflict",
            Code::LeaseLost => "lease_lost",
            Code::TooLarge => "too_large",
            Code::Overloaded => "overloaded",
            Code::CommitUnknown => "commit_unknown",
            Code::Other(code) => code,
        }
    }

    pub(crate) fn parse(code: &str) -> Self {
        match code {
            "invalid" => Code::Invalid,
            "unauthorized" => Code::Unauthorized,
            "forbidden" => Code::Forbidden,
            "not_found" => Code::NotFound,
            "conflict" => Code::Conflict,
            "lease_lost" => Code::LeaseLost,
            "too_large" => Code::TooLarge,
            "overloaded" => Code::Overloaded,
            "commit_unknown" => Code::CommitUnknown,
            other => Code::Other(other.to_owned()),
        }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a handler has to stop.
///
/// ```
/// # use systole::{Context, JobError, StopReason};
/// # async fn copy_next_file() -> bool { false }
/// async fn copy(_: (), ctx: Context) -> Result<(), JobError> {
///     tokio::select! {
///         _ = async { while copy_next_file().await {} } => Ok(()),
///         reason = ctx.cancelled() => {
///             if reason == StopReason::Cancelled { /* remove what was copied */ }
///             Err(reason.into())
///         }
///     }
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StopReason {
    /// Somebody cancelled the job.
    Cancelled,
    /// This worker no longer holds the job. Another one may be running it.
    LeaseLost,
    /// The worker is shutting down and has waited long enough. The job will run again, or is held if
    /// it says so in [`on_lost`](crate::NewJob::on_lost).
    Shutdown,
    /// The job sleeps or waits for a signal. Only a task that outlived its handler sees this.
    Parked,
    /// The handler has returned. Only a task that outlived its handler sees this.
    Finished,
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            StopReason::Cancelled => "the job was cancelled",
            StopReason::LeaseLost => "the lease ended before the job did",
            StopReason::Shutdown => "the worker is shutting down",
            StopReason::Parked => "the job is parked",
            StopReason::Finished => "the handler has already returned",
        })
    }
}

impl StdError for StopReason {}

/// Why an attempt failed. Handlers and steps return it.
///
/// Every error converts into it with `?`, and so do strings and `anyhow::Error`. That is why it does
/// not implement [`std::error::Error`] itself. The job is then tried again, as long as it has
/// attempts left. [`fatal`](JobError::fatal) and [`retry_in`](JobError::retry_in) change that.
///
/// ```
/// use systole::JobError;
///
/// fn width(text: &str) -> Result<u32, JobError> {
///     let width = text.parse::<u32>()?; // any error
///     if width == 0 {
///         return Err(JobError::fatal("the width must not be zero"));
///     }
///     Ok(width)
/// }
/// assert!(width("abc").is_err());
/// ```
pub struct JobError {
    source: Box<dyn StdError + Send + Sync>,
    pub(crate) retry: Retry,
    /// The type of the error before it was boxed.
    pub(crate) kind: &'static str,
}

/// How an attempt ended. Only [`Failed`](Outcome::Failed) is an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Completed,
    Failed,
    Sleeping,
    /// For a signal.
    Waiting,
    Held,
    Cancelled,
    /// Or an end that the server never heard of.
    LeaseLost,
    /// A worker that stops gave it back.
    Released,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retry {
    Backoff,
    In(Duration),
    Never,
    /// Not until a person decides.
    Hold,
}

/// What a handler returns.
///
/// ```
/// use systole::{Context, JobResult};
///
/// async fn add((a, b): (i64, i64), _ctx: Context) -> JobResult<i64> {
///     Ok(a + b)
/// }
/// ```
pub type JobResult<T = ()> = Result<T, JobError>;

impl JobError {
    fn new<E: Into<Box<dyn StdError + Send + Sync>>>(error: E, retry: Retry) -> Self {
        JobError { source: error.into(), retry, kind: std::any::type_name::<E>() }
    }

    /// Fails the job for good, whatever attempts it has left.
    ///
    /// ```
    /// use systole::JobError;
    /// let error = JobError::fatal("no such user");
    /// assert_eq!(error.to_string(), "no such user");
    /// ```
    pub fn fatal(error: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        JobError::new(error, Retry::Never)
    }

    /// For a handler that can't tell whether its work happened, such as a payment request that got no
    /// answer. The job is then [`Held`](crate::JobState::Held) until a person
    /// [settles](crate::Client::settle), [retries](crate::Client::retry) or
    /// [cancels](crate::Client::cancel) it. If the server can't be reached until the lease is over, it
    /// doesn't hear of this, and only a job with [`OnLost::Hold`](crate::OnLost::Hold) is sure not to
    /// run again. A server before 0.3 can't hold jobs, so there it fails for good.
    ///
    /// ```
    /// # async fn send_money() -> Result<String, std::io::Error> { Ok(String::new()) }
    /// use systole::{Context, JobError, JobResult};
    ///
    /// async fn payout(_: (), _ctx: Context) -> JobResult<String> {
    ///     // With `?` alone, a lost answer would lead to a second payment.
    ///     send_money().await.map_err(JobError::outcome_unknown)
    /// }
    /// ```
    pub fn outcome_unknown(error: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        JobError::new(error, Retry::Hold)
    }

    /// Tries again after `delay` instead of the job's own backoff, if attempts are left. An error that
    /// rules out another try stays as it is: one from [`fatal`](JobError::fatal) or
    /// [`outcome_unknown`](JobError::outcome_unknown), or a request that the server will never take.
    ///
    /// ```
    /// use std::time::Duration;
    /// use systole::JobError;
    /// let error = JobError::from("rate limited").retry_in(Duration::from_secs(60));
    /// # let _ = error;
    /// ```
    #[must_use]
    pub fn retry_in(mut self, delay: Duration) -> Self {
        if !matches!(self.retry, Retry::Never | Retry::Hold) {
            self.retry = Retry::In(delay);
        }
        self
    }

    /// The error inside.
    ///
    /// ```
    /// use systole::JobError;
    /// let error = JobError::from(std::io::Error::other("disk full"));
    /// assert!(error.get_ref().is::<std::io::Error>());
    /// ```
    pub fn get_ref(&self) -> &(dyn StdError + Send + Sync + 'static) {
        &*self.source
    }

    /// The text for the job's `error` field: the error and everything that caused it.
    pub(crate) fn describe(&self) -> String {
        // The error is the user's code, and a panic in it must not cost the report.
        catch_unwind(AssertUnwindSafe(|| self.full_text())).unwrap_or_else(|_| "the error panicked while it was written out".into())
    }

    fn full_text(&self) -> String {
        const MAX_CHARS: usize = 4_000;
        let mut text = self.source.to_string();
        let mut cause = self.source.source();
        // An error's causes should end. One that links to itself must not hang the worker.
        for _ in 0..32 {
            let Some(error) = cause else { break };
            let message = error.to_string();
            if !text.ends_with(&message) {
                text.push_str(": ");
                text.push_str(&message);
            }
            cause = error.source();
        }
        if let Some((end, _)) = text.char_indices().nth(MAX_CHARS) {
            text.truncate(end);
        }
        text
    }
}

impl<E: Into<Box<dyn StdError + Send + Sync>>> From<E> for JobError {
    fn from(error: E) -> Self {
        let mut error = JobError::new(error, Retry::Backoff);
        let mut cause: Option<&(dyn StdError + 'static)> = Some(&*error.source);
        for _ in 0..32 {
            let Some(inner) = cause else { break };
            if inner.downcast_ref::<Error>().is_some_and(Error::permanent) {
                error.retry = Retry::Never;
                break;
            }
            cause = inner.source();
        }
        error
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(f)
    }
}

impl fmt::Debug for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobError").field("source", &self.source).field("retry", &self.retry).finish()
    }
}

/// Checks a queue, job, step or signal name against the server's rules. `.` and `..` are refused
/// too, because a URL can't carry them as a path segment. Not for a unique key, which never is one.
pub(crate) fn check_name(kind: &str, value: &str, max_bytes: usize) -> Result<(), Error> {
    if value == "." || value == ".." {
        return Err(Error::InvalidInput(format!("the {kind} must not be {value:?}")));
    }
    check_text(kind, value, max_bytes)
}

/// Whether the server takes it. It refuses a job with a malformed one.
pub(crate) fn is_traceparent(header: &str) -> bool {
    let hex = |part: &str, length: usize| part.len() == length && part.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    let zero = |part: &str| part.bytes().all(|byte| byte == b'0');
    let mut parts = header.splitn(5, '-');
    let [Some(version), Some(trace), Some(span), Some(flags)] = [parts.next(), parts.next(), parts.next(), parts.next()] else {
        return false;
    };
    let rest = parts.next();
    hex(version, 2)
        && version != "ff"
        && hex(trace, 32)
        && !zero(trace)
        && hex(span, 16)
        && !zero(span)
        && hex(flags, 2)
        && rest.is_none_or(|rest| version != "00" && header.len() <= 200 && rest.bytes().all(|byte| byte.is_ascii_graphic()))
}

/// Checks a name or a key against the server's rules.
pub(crate) fn check_text(kind: &str, value: &str, max_bytes: usize) -> Result<(), Error> {
    if !value.is_empty() && value.len() <= max_bytes && !value.chars().any(char::is_control) {
        return Ok(());
    }
    let shown: String = value.chars().take(80).collect();
    Err(Error::InvalidInput(format!("the {kind} must be 1 to {max_bytes} bytes without control characters, not {shown:?}")))
}

/// The server's limit for names.
pub(crate) const MAX_NAME: usize = 200;

/// A name as one segment of a URL's path.
pub(crate) fn segment(kind: &str, value: &str) -> Result<String, Error> {
    check_name(kind, value, MAX_NAME)?;
    Ok(percent_encode(value))
}

pub(crate) fn percent_encode(value: &str) -> String {
    use fmt::Write;
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_the_server_takes_is_a_traceparent() {
        let good = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let later = format!("cc-{}-more", &good[3..]);
        assert!(is_traceparent(good) && is_traceparent(&later));
        let zero_span = good.replace("00f067aa0ba902b7", &"0".repeat(16));
        let zero_trace = good.replace("4bf92f3577b34da6a3ce929d0e0e4736", &"0".repeat(32));
        let bad = ["", "00", &zero_span, &zero_trace, &good.to_uppercase(), &format!("{good}-more"), &format!("ff-{}", &good[3..])];
        for header in bad {
            assert!(!is_traceparent(header), "{header}");
        }
        assert!(!is_traceparent(&format!("{later} ")) && !is_traceparent(&format!("{later}{}", "x".repeat(200))));
    }

    #[test]
    fn a_delay_does_not_overrule_a_decision() {
        let after = |error: JobError| error.retry_in(Duration::from_secs(1)).retry;
        assert_eq!(after("busy".into()), Retry::In(Duration::from_secs(1)));
        assert_eq!(after(JobError::fatal("no")), Retry::Never);
        assert_eq!(after(JobError::outcome_unknown("no answer")), Retry::Hold);
    }

    #[test]
    fn names_follow_the_servers_rules() {
        assert_eq!(segment("queue", "a b/é,").unwrap(), "a%20b%2F%C3%A9%2C");
        for bad in ["", ".", "..", "a\nb", "\u{7f}", "\u{80}", "a\u{9f}", &"x".repeat(201), &"é".repeat(101)] {
            assert!(matches!(segment("queue", bad), Err(Error::InvalidInput(_))), "{bad:?}");
        }
        assert!(segment("queue", &"x".repeat(200)).is_ok() && segment("queue", "\u{a0}").is_ok());
    }

    #[test]
    fn errors_say_what_caused_them() {
        let decode = Error::decode("the payload", serde_json::from_str::<u8>("\"x\"").unwrap_err());
        let error = JobError::from(decode);
        assert_eq!(error.retry, Retry::Never);
        assert!(error.describe().starts_with("the payload does not fit: invalid type"), "{}", error.describe());
        assert_eq!(JobError::from("x").retry, Retry::Backoff);
        assert_eq!(JobError::from("é".repeat(5_000)).describe().chars().count(), 4_000);
        // Through another library's wrapper too.
        let wrapped = anyhow::Error::from(Error::InvalidInput("bad".into())).context("while adding");
        let error = JobError::from(wrapped);
        assert_eq!((error.describe().as_str(), error.retry), ("while adding: bad", Retry::Never));
    }

    #[test]
    fn only_safe_calls_are_repeated() {
        let network = |sent| Error::Network { sent, request: String::new(), source: "x".into() };
        let api = |code, status| Error::Api { code, status, message: String::new(), request: String::new() };
        let odd = |status| Error::UnexpectedResponse { status, message: String::new(), request: String::new() };
        let cases = [
            // error, repeated if repeatable, repeated otherwise, outcome unknown
            (network(true), true, false, true),
            (network(false), true, true, false),
            (api(Code::Overloaded, 503), true, true, false),
            (api(Code::Overloaded, 502), true, false, true),
            (api(Code::Other("upstream_reset".into()), 502), true, false, true),
            (api(Code::CommitUnknown, 503), true, false, true),
            (api(Code::Conflict, 409), false, false, false),
            (odd(502), true, false, true),
            (odd(200), false, false, true),
            (odd(404), false, false, false),
        ];
        for (error, repeatable, otherwise, unknown) in cases {
            assert_eq!(
                (error.worth_repeating(true), error.worth_repeating(false), error.outcome_unknown()),
                (repeatable, otherwise, unknown),
                "{error:?}"
            );
        }
    }
}
