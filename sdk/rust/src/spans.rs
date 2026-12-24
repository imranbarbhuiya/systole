//! Spans for `tracing`, named after the messaging conventions of OpenTelemetry 1.46. Payloads,
//! results, groups and unique keys stay out, because they may be private.
//!
//! `no_spans.rs` has the same functions for builds without the `tracing` feature.

use std::error::Error as StdError;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::pin;
use std::sync::{Arc, Mutex};

use reqwest::Url;
use tracing::field::Empty;
use tracing::{Level, Span, event, info_span};

use crate::error::{Error, JobError, Outcome, StopReason};
use crate::job::NewJob;
use crate::run::{JobInfo, lock};

/// Carries a trace between your `tracing` subscriber and the server, for
/// [`ClientBuilder::tracing`](crate::ClientBuilder::tracing).
///
/// OpenTelemetry's crates change their types every few months, so this crate leaves these few lines to
/// your app. They work with any version of `tracing-opentelemetry`:
///
/// ```
/// use std::collections::HashMap;
///
/// use opentelemetry::propagation::TextMapPropagator;
/// use opentelemetry::trace::TraceContextExt;
/// use opentelemetry_sdk::propagation::TraceContextPropagator;
/// use tracing_opentelemetry::OpenTelemetrySpanExt;
///
/// struct Otel;
///
/// impl systole::TraceContext for Otel {
///     fn traceparent(&self, span: &tracing::Span) -> Option<String> {
///         let mut headers = HashMap::new();
///         TraceContextPropagator::new().inject_context(&span.context(), &mut headers);
///         headers.remove("traceparent")
///     }
///
///     fn set_parent(&self, span: &tracing::Span, traceparent: &str) {
///         let headers = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
///         let _ = span.set_parent(TraceContextPropagator::new().extract(&headers));
///     }
/// }
///
/// # fn main() -> Result<(), systole::Error> {
/// let client = systole::Client::builder().tracing(Otel).build()?;
/// # Ok(()) }
/// ```
pub trait TraceContext: Send + Sync + 'static {
    /// The `traceparent` header for work that this span started. `None` if it is in no trace.
    fn traceparent(&self, span: &Span) -> Option<String>;

    /// Makes a new span a child of the one in this `traceparent` header. The span was not entered yet.
    fn set_parent(&self, span: &Span, traceparent: &str);
}

/// Makes the spans of a client and its workers, if the app asked for them.
#[derive(Clone, Default)]
pub(crate) struct Tracer(Option<Arc<Settings>>);

struct Settings {
    context: Arc<dyn TraceContext>,
    host: String,
    port: i64,
}

/// A span that is over when this is dropped. Whatever a subscriber does then must not reach the job.
struct Open(Option<Span>);

impl Open {
    fn new(make: impl FnOnce() -> Span) -> Option<Self> {
        safe(make).filter(|span| !span.is_disabled()).map(|span| Open(Some(span)))
    }

    fn with(&self, act: impl FnOnce(&Span)) {
        if let Some(span) = &self.0 {
            safe(|| act(span));
        }
    }

    fn fail(&self, failure: &Failure, tell: bool) {
        self.with(|span| {
            span.record("error.type", failure.kind.as_str());
            if tell {
                let (kind, text) = (failure.kind.as_str(), failure.text.as_str());
                event!(name: "exception", target: "systole", parent: span, Level::ERROR, "exception.type" = kind, "exception.message" = text);
            }
            // After the event, which sets a status without a description.
            span.record("otel.status_description", failure.text.as_str());
        });
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        let span = self.0.take();
        safe(|| drop(span));
    }
}

/// A panic in a subscriber must neither fail nor repeat a job. The panic hook has told of it already.
fn safe<T>(act: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(act)).ok()
}

struct Failure {
    kind: String,
    text: String,
}

/// A span with the attributes that all messaging spans have, and room for those that come later.
macro_rules! messaging_span {
    ($($parent:ident: $none:expr,)? $operation:literal, $kind:literal, $queue:expr, $settings:expr) => {{
        let queue: Option<&str> = $queue;
        let name = queue.map_or_else(|| $operation.to_owned(), |queue| format!("{} {queue}", $operation));
        info_span!(
            target: "systole",
            $($parent: $none,)?
            $operation,
            "otel.name" = name.as_str(),
            "otel.kind" = $kind,
            "otel.status_description" = Empty,
            "messaging.system.name" = "systole",
            "messaging.operation.name" = $operation,
            "messaging.operation.type" = $operation,
            "messaging.destination.name" = queue,
            "messaging.message.id" = Empty,
            "messaging.client.id" = Empty,
            "messaging.batch.message_count" = Empty,
            "server.address" = $settings.host.as_str(),
            "server.port" = $settings.port,
            "systole.job.name" = Empty,
            "systole.job.attempt" = Empty,
            "systole.job.outcome" = Empty,
            "error.type" = Empty,
        )
    }};
}

impl Tracer {
    /// `base` is the address of the server.
    pub(crate) fn new(context: Arc<dyn TraceContext>, base: &str) -> Self {
        let url = Url::parse(base).ok();
        let host = url.as_ref().and_then(Url::host_str).unwrap_or_default().trim_matches(['[', ']']).to_owned();
        let port = url.as_ref().and_then(Url::port_or_known_default).unwrap_or_default().into();
        Tracer(Some(Arc::new(Settings { context, host, port })))
    }

    /// For a request with one job.
    pub(crate) fn add(&self, job: &mut NewJob) -> Adding {
        let Some(settings) = &self.0 else { return Adding::default() };
        let make = |job: &NewJob| messaging_span!("send", "producer", Some(job.queue.as_str()), settings);
        Adding { jobs: vec![settings.produce(job, make)], request: None }
    }

    /// For a request with several jobs. Each gets a span of its own, so that each can be in another trace.
    pub(crate) fn add_all<'a>(&self, jobs: impl Iterator<Item = &'a mut NewJob>) -> Adding {
        let Some(settings) = &self.0 else { return Adding::default() };
        let make = |job: &NewJob| messaging_span!("create", "producer", Some(job.queue.as_str()), settings);
        let mut queue = None;
        let mut same = true;
        let spans: Vec<_> = jobs
            .map(|job| {
                same &= *queue.get_or_insert_with(|| job.queue.clone()) == job.queue;
                settings.produce(job, make)
            })
            .collect();
        if spans.iter().all(Option::is_none) {
            return Adding::default();
        }
        let request = Open::new(|| messaging_span!("send", "client", queue.as_deref().filter(|_| same), settings));
        if let Some(request) = &request {
            request.with(|request| {
                request.record("messaging.batch.message_count", i64::try_from(spans.len()).unwrap_or(i64::MAX));
                spans.iter().flatten().filter_map(|span| span.0.as_ref()).for_each(|span| {
                    request.follows_from(span);
                });
            });
        }
        Adding { jobs: spans, request }
    }
}

impl Settings {
    /// The producer of a job that brings its own `traceparent` is a span somewhere else.
    fn produce(&self, job: &mut NewJob, make: impl FnOnce(&NewJob) -> Span) -> Option<Open> {
        if job.traceparent.is_some() {
            return None;
        }
        let span = Open::new(|| make(job));
        let header = |span: &Span| safe(|| self.context.traceparent(span)).flatten().filter(|header| is_traceparent(header));
        // If the app filters our spans out, the job still belongs to its trace. Such a span can look like
        // any other here, if it is filtered out for one layer only.
        job.traceparent = span.as_ref().and_then(|span| span.0.as_ref()).and_then(header).or_else(|| header(&Span::current()));
        if let (Some(span), Some(name)) = (&span, job.name.as_deref().filter(|name| !name.is_empty())) {
            span.with(|span| {
                span.record("systole.job.name", name);
            });
        }
        span
    }
}

/// The spans of a request that adds jobs.
#[derive(Default)]
pub(crate) struct Adding {
    jobs: Vec<Option<Open>>,
    request: Option<Open>,
}

impl Adding {
    /// Tells how the request went. `ids` are the jobs in the answer, in order.
    pub(crate) fn ended<'a, T, I: Iterator<Item = &'a str>>(&self, outcome: &'a Result<T, Error>, ids: impl FnOnce(&'a T) -> I) {
        if self.jobs.is_empty() {
            return;
        }
        match outcome {
            Ok(answer) => {
                for (span, id) in self.jobs.iter().zip(ids(answer)) {
                    if let Some(span) = span {
                        span.with(|span| {
                            span.record("messaging.message.id", id);
                        });
                    }
                }
            }
            Err(error) => {
                let failure = Failure::from_error(error);
                // One request failed, so its exception is told once.
                self.jobs.iter().flatten().for_each(|span| span.fail(&failure, self.request.is_none()));
                if let Some(request) = &self.request {
                    request.fail(&failure, true);
                }
            }
        }
    }
}

/// The span of an attempt, from the start of its handler until the server knows how it went.
#[derive(Default)]
pub(crate) struct Attempt(Mutex<Option<Running>>);

struct Running {
    span: Open,
    failure: Option<Failure>,
}

impl Attempt {
    pub(crate) fn start(&self, tracer: &Tracer, job: &JobInfo, worker: &str) {
        let Some(settings) = &tracer.0 else { return };
        // Never in the worker's own span: that has nothing to do with this job.
        let Some(span) = Open::new(|| messaging_span!(parent: None, "process", "consumer", Some(job.queue.as_str()), settings)) else {
            return;
        };
        if let Some(header) = job.traceparent.as_deref().filter(|header| is_traceparent(header)) {
            span.with(|span| settings.context.set_parent(span, header));
        }
        span.with(|span| {
            span.record("messaging.message.id", job.id.as_str());
            span.record("messaging.client.id", worker);
            if !job.name.is_empty() {
                span.record("systole.job.name", job.name.as_str());
            }
            span.record("systole.job.attempt", i64::from(job.attempt));
        });
        *lock(&self.0) = Some(Running { span, failure: None });
    }

    fn span(&self) -> Option<Span> {
        lock(&self.0).as_ref().and_then(|running| running.span.0.clone())
    }

    /// For the handler.
    pub(crate) fn inside(&self) -> Inside {
        Inside(self.span().map(|span| Open(Some(span))))
    }

    /// For a step that really runs.
    pub(crate) fn step(&self, key: &str) -> Inside {
        let Some(attempt) = self.span() else { return Inside(None) };
        Inside(Open::new(move || {
            // A task that the handler started may have no current span.
            let here = Span::current();
            let parent = if here.is_disabled() { &attempt } else { &here };
            info_span!(
                target: "systole",
                parent: parent,
                "step",
                "otel.name" = format!("step {key}").as_str(),
                "otel.kind" = "internal",
                "otel.status_description" = Empty,
                "systole.step.key" = key,
                "error.type" = Empty,
            )
        }))
    }

    /// Keeps why the attempt fails, in case the server agrees.
    pub(crate) fn failed(&self, error: &JobError) {
        if let Some(running) = &mut *lock(&self.0) {
            running.failure = Some(Failure::from_job_error(error));
        }
    }

    /// Only the first call counts.
    pub(crate) fn end(&self, outcome: Outcome) {
        let Some(Running { span, failure }) = lock(&self.0).take() else { return };
        span.with(|span| {
            span.record("systole.job.outcome", name_of(outcome));
        });
        if let (Outcome::Failed, Some(failure)) = (outcome, failure) {
            span.fail(&failure, true);
        }
        // Some subscribers take the last exit as the end, and the handler returned some time ago.
        span.with(|span| span.in_scope(|| {}));
    }
}

fn name_of(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Completed => "completed",
        Outcome::Failed => "failed",
        Outcome::Sleeping => "sleeping",
        Outcome::Waiting => "waiting",
        Outcome::Held => "held",
        Outcome::Cancelled => "cancelled",
        Outcome::LeaseLost => "lease_lost",
        Outcome::Released => "released",
    }
}

/// A span that work runs in, if there is one.
pub(crate) struct Inside(Option<Open>);

impl Inside {
    pub(crate) async fn run<F: Future>(&self, work: F) -> F::Output {
        let mut work = pin!(work);
        std::future::poll_fn(|context| {
            let Some(Open(Some(span))) = &self.0 else { return work.as_mut().poll(context) };
            let entered = safe(|| span.enter());
            // Leaving the span must not happen while a panic of the handler unwinds: a second one would abort.
            let polled = catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(context)));
            safe(|| drop(entered));
            polled.unwrap_or_else(|panic| resume_unwind(panic))
        })
        .await
    }

    /// The step returned this error. One that only says that the job has to stop is no failure.
    pub(crate) fn failed(&self, error: &JobError) {
        let stops = |cause: &(dyn StdError + 'static)| cause.is::<StopReason>() || matches!(cause.downcast_ref(), Some(Error::Stopped(_)));
        if let (Some(span), false) = (&self.0, causes(error.get_ref()).any(stops)) {
            span.fail(&Failure::from_job_error(error), true);
        }
    }
}

impl Failure {
    fn from_error(error: &Error) -> Self {
        let kind = kind_of(error).to_owned();
        Failure { kind, text: safe(|| without_values(error)).unwrap_or_default() }
    }

    fn from_job_error(error: &JobError) -> Self {
        // The error is the user's code, which may panic.
        let ours = safe(|| causes(error.get_ref()).find_map(<dyn StdError>::downcast_ref).map(kind_of)).flatten();
        let kind = ours.unwrap_or(match error.kind {
            // Not the type of an error, so take the name that the conventions have for this.
            kind if kind.ends_with("str") || kind.ends_with("String") || kind.contains("dyn ") => "_OTHER",
            kind => kind,
        });
        Failure { kind: kind.to_owned(), text: safe(|| without_values(error.get_ref())).unwrap_or_default() }
    }
}

fn kind_of(error: &Error) -> &str {
    match error {
        Error::Api { code, .. } => code.as_str(),
        Error::Network { .. } => "network",
        Error::UnexpectedResponse { .. } => "unexpected_response",
        Error::InvalidInput(_) | Error::Decode { .. } => "invalid",
        Error::Stopped(StopReason::Cancelled) => "cancelled",
        Error::Stopped(_) => "stopped",
    }
}

fn causes<'a>(error: &'a (dyn StdError + 'static)) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&error| error.source()).take(32)
}

/// The error and what caused it. Not why JSON doesn't fit a type, because that text quotes the payload.
fn without_values(error: &(dyn StdError + 'static)) -> String {
    let mut text = String::new();
    for cause in causes(error) {
        let quotes = cause.is::<serde_json::Error>();
        if quotes && !text.is_empty() {
            break;
        }
        let message = if quotes { "JSON does not fit its type".into() } else { cause.to_string() };
        if text.is_empty() {
            text = message;
        } else if !text.ends_with(&message) {
            text.push_str(": ");
            text.push_str(&message);
        }
    }
    text.truncate(text.char_indices().nth(4_000).map_or(text.len(), |(end, _)| end));
    text
}

/// The server refuses a job with a malformed one, and a tracer must not cost the job.
fn is_traceparent(header: &str) -> bool {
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
    fn a_failure_names_its_type_and_quotes_no_values() {
        let failure = |error: JobError| {
            let Failure { kind, text } = Failure::from_job_error(&error);
            (kind, text)
        };
        assert_eq!(failure("no such user".into()), ("_OTHER".into(), "no such user".into()));
        let (kind, text) = failure("x".parse::<u32>().unwrap_err().into());
        assert_eq!((kind.as_str(), text.as_str()), ("core::num::error::ParseIntError", "invalid digit found in string"));
        let json = crate::Json::new("secret").unwrap();
        let (kind, text) = failure(json.parse_as::<u32>("the payload").unwrap_err().into());
        assert_eq!((kind.as_str(), text.as_str()), ("invalid", "the payload does not fit"));
        let wrapped = std::io::Error::other(json.parse_as::<u32>("the payload").unwrap_err());
        assert_eq!(failure(wrapped.into()).1, "the payload does not fit");
        let own = serde_json::from_str::<u32>(json.get()).unwrap_err();
        assert_eq!(failure(own.into()), ("serde_json::error::Error".into(), "JSON does not fit its type".into()));
    }
}
