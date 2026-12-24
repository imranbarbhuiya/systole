//! Spans, with the real OpenTelemetry SDK and `tracing-opentelemetry`.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{Event, SpanKind, Status, TraceContextExt, TracerProvider as _};
use opentelemetry::{SpanId, Value};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use systole::{Client, Context, JobError, JobResult, JobState, NewJob, TraceContext, When};
use tokio::sync::Notify;
use tokio::time::sleep;
use tracing::subscriber::DefaultGuard;
use tracing::{Instrument, Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::{Registry, filter};

use crate::harness::{Counter, Fault, Network, Seen, Server, TOKEN, client, finished, get, ms, older_than, until, work};

const GIVEN: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

struct Otel;

impl TraceContext for Otel {
    fn traceparent(&self, span: &Span) -> Option<String> {
        let mut headers = HashMap::new();
        TraceContextPropagator::new().inject_context(&span.context(), &mut headers);
        headers.remove("traceparent")
    }

    fn set_parent(&self, span: &Span, traceparent: &str) {
        let headers = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
        span.set_parent(TraceContextPropagator::new().extract(&headers)).unwrap();
    }
}

/// What was exported by the subscriber of this test's thread. Tests run on one thread each, so they
/// don't see each other's spans.
struct Spans {
    exporter: InMemorySpanExporter,
    _guard: DefaultGuard,
}

impl Spans {
    fn sampled(sampler: Sampler) -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).with_sampler(sampler).build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        Spans { exporter, _guard: tracing::subscriber::set_default(Registry::default().with(layer)) }
    }

    fn new() -> Self {
        Spans::sampled(Sampler::AlwaysOn)
    }

    fn all(&self) -> Vec<SpanData> {
        self.exporter.get_finished_spans().unwrap()
    }

    fn named(&self, name: &str) -> Vec<SpanData> {
        self.all().into_iter().filter(|span| span.name == name).collect()
    }

    fn one(&self, name: &str) -> SpanData {
        let mut found = self.named(name);
        assert_eq!(found.len(), 1, "{name}: {:?}", self.names());
        found.remove(0)
    }

    fn names(&self) -> Vec<String> {
        self.all().into_iter().map(|span| span.name.into_owned()).collect()
    }

    fn outcomes(&self) -> Vec<String> {
        self.named("process q").iter().map(|span| text(span, "systole.job.outcome")).collect()
    }

    async fn attempts(&self, count: usize) -> Vec<SpanData> {
        until(&format!("{count} attempts end"), async || self.outcomes().len() >= count).await;
        assert_eq!(self.outcomes().len(), count);
        self.named("process q")
    }
}

fn value(span: &SpanData, key: &str) -> Option<Value> {
    span.attributes.iter().find(|attribute| attribute.key.as_str() == key).map(|attribute| attribute.value.clone())
}

fn text(span: &SpanData, key: &str) -> String {
    value(span, key).map(|value| value.to_string()).unwrap_or_default()
}

/// The attributes that this crate sets.
fn ours(span: &SpanData) -> HashMap<String, Value> {
    let ours = |key: &str| ["messaging.", "systole.", "server.", "error."].iter().any(|start| key.starts_with(start));
    span.attributes.iter().filter(|found| ours(found.key.as_str())).map(|found| (found.key.to_string(), found.value.clone())).collect()
}

fn attributes(operation: &'static str, server: &Server, more: &[(&str, Value)]) -> HashMap<String, Value> {
    let mut all = HashMap::from([
        ("messaging.system.name".to_owned(), Value::from("systole")),
        ("messaging.operation.name".to_owned(), operation.into()),
        ("messaging.operation.type".to_owned(), operation.into()),
        ("messaging.destination.name".to_owned(), "q".into()),
        ("server.address".to_owned(), "127.0.0.1".into()),
        ("server.port".to_owned(), i64::from(server.port).into()),
    ]);
    all.extend(more.iter().map(|(key, value)| ((*key).to_owned(), value.clone())));
    all
}

fn id(span: &SpanData) -> SpanId {
    span.span_context.span_id()
}

fn header(span: &SpanData) -> String {
    let context = &span.span_context;
    format!("00-{}-{}-{:02x}", context.trace_id(), context.span_id(), context.trace_flags().to_u8())
}

/// Without the events of the HTTP client.
fn exceptions(span: &SpanData) -> Vec<&Event> {
    span.events.iter().filter(|event| event.name == "exception").collect()
}

fn is_no_error(span: &SpanData) {
    assert_eq!((&span.status, exceptions(span).len(), value(span, "error.type")), (&Status::Unset, 0, None), "{}", span.name);
}

fn is_error(span: &SpanData, kind: &str, message: &str) {
    assert_eq!((&span.status, text(span, "error.type").as_str()), (&Status::error(message.to_owned()), kind), "{}", span.name);
}

fn exception(span: &SpanData) -> HashMap<String, String> {
    let [event] = exceptions(span)[..] else { panic!("{:?}", span.events) };
    event.attributes.iter().map(|attribute| (attribute.key.to_string(), attribute.value.to_string())).collect()
}

fn traced(url: &str, context: impl TraceContext) -> Client {
    Client::builder().url(url).token(TOKEN).tracing(context).build().unwrap()
}

fn job(name: &str) -> NewJob {
    NewJob::new("q").name(name).backoff(systole::Backoff::fixed(ms(1)))
}

async fn nothing(_: serde_json::Value, _: Context) -> JobResult {
    Ok(())
}

#[tokio::test]
async fn a_trace_goes_into_the_handler() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let added = client.enqueue(job("mail").payload(&1)).instrument(info_span!("request")).await.unwrap();
    let given = Seen::new();
    let working = work(&client, |worker| {
        let given = given.clone();
        worker.name("w1").handle("mail", move |_: u32, ctx: Context| {
            given.push(ctx.info().traceparent.clone());
            async move {
                info_span!("own work").in_scope(|| {});
                ctx.step("charge", async { Ok(sleep(ms(5)).instrument(info_span!("bank")).await) }).await?;
                let other = tokio::spawn(async move { ctx.step("other task", async { Ok(()) }).await });
                other.await?
            }
        })
    });
    spans.attempts(1).await;
    working.stop().await;
    let (request, send, attempt) = (spans.one("request"), spans.one("send q"), spans.one("process q"));
    let (own, step, bank, other) = (spans.one("own work"), spans.one("step charge"), spans.one("bank"), spans.one("step other task"));
    assert_eq!(spans.all().len(), 7);
    assert_eq!(spans.all().iter().map(|span| span.span_context.trace_id()).collect::<HashSet<_>>().len(), 1);
    assert_eq!((send.parent_span_id, attempt.parent_span_id, attempt.parent_span_is_remote), (id(&request), id(&send), true));
    assert_eq!([&own, &step, &other].map(|span| span.parent_span_id), [id(&attempt); 3]);
    assert_eq!(bank.parent_span_id, id(&step));
    assert_eq!((send.span_kind.clone(), attempt.span_kind.clone()), (SpanKind::Producer, SpanKind::Consumer));
    assert_eq!(step.span_kind, SpanKind::Internal);
    assert!(attempt.end_time >= step.end_time && step.start_time >= attempt.start_time);
    assert_eq!(given.all(), [Some(header(&send))]);
    assert_eq!(get(&client, &added.id).await.job.traceparent, Some(header(&send)));
    let about = [("messaging.message.id", Value::from(added.id)), ("systole.job.name", "mail".into())];
    assert_eq!(ours(&send), attributes("send", &server, &about));
    let more = [("messaging.client.id", "w1".into()), ("systole.job.attempt", 1.into()), ("systole.job.outcome", "completed".into())];
    assert_eq!(ours(&attempt), attributes("process", &server, &[about.as_slice(), more.as_slice()].concat()));
    assert_eq!(ours(&step), HashMap::from([("systole.step.key".to_owned(), "charge".into())]));
    spans.all().iter().for_each(is_no_error);
}

#[tokio::test]
async fn a_batch_links_to_a_span_for_each_job() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let jobs = [NewJob::new("q").name("a"), NewJob::new("q"), NewJob::new("q").traceparent(GIVEN.to_owned())];
    let added = client.enqueue_many_then(jobs, NewJob::new("q"), When::Completed).instrument(info_span!("request")).await.unwrap();
    let (request, creates, send) = (spans.one("request"), spans.named("create q"), spans.one("send q"));
    let [first, second, given] = added.jobs.as_slice() else { panic!("{added:?}") };
    let find = |id: &str| creates.iter().find(|span| text(span, "messaging.message.id") == id).unwrap();
    let ids = [first, second, &added.then].map(|job| job.id.as_str());
    let [one, two, then] = ids.map(find);
    assert_eq!(creates.len(), 3);
    assert_eq!(
        ours(one),
        attributes("create", &server, &[("messaging.message.id", first.id.clone().into()), ("systole.job.name", "a".into())])
    );
    assert_eq!(ours(two), attributes("create", &server, &[("messaging.message.id", second.id.clone().into())]));
    assert_eq!(ours(&send), attributes("send", &server, &[("messaging.batch.message_count", 4.into())]));
    assert!(creates.iter().all(|span| span.span_kind == SpanKind::Producer) && send.span_kind == SpanKind::Client);
    let links: Vec<_> = send.links.iter().map(|link| link.span_context.span_id()).collect();
    assert_eq!(links, [one, two, then].map(id));
    assert!(creates.iter().chain([&send]).all(|span| span.parent_span_id == id(&request)));
    for (job, traceparent) in [(first, header(one)), (second, header(two)), (given, GIVEN.into()), (&added.then, header(then))] {
        assert_eq!(get(&client, &job.id).await.job.traceparent, Some(traceparent));
    }

    client.enqueue_many([NewJob::new("q"), NewJob::new("other")]).await.unwrap();
    assert_eq!(value(&spans.one("send"), "messaging.destination.name"), None);
    client.enqueue_many_then([], NewJob::new("alone"), When::Completed).await.unwrap();
    assert_eq!(spans.one("send alone").span_kind, SpanKind::Producer);
}

#[tokio::test]
async fn a_given_traceparent_wins_and_starts_no_span() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    async {
        let added = client.enqueue(job("a").traceparent(GIVEN.to_owned())).await.unwrap();
        client.enqueue_many([job("a").traceparent(GIVEN.to_owned())]).await.unwrap();
        assert_eq!(get(&client, &added.id).await.job.traceparent.as_deref(), Some(GIVEN));
    }
    .instrument(info_span!("request"))
    .await;
    assert_eq!(spans.names(), ["request"]);
    let _working = work(&client, |worker| worker.handle("a", nothing));
    for span in spans.attempts(2).await {
        assert_eq!(format!("00-{}-{}-01", span.span_context.trace_id(), span.parent_span_id), GIVEN);
    }
}

#[tokio::test]
async fn a_span_that_is_not_kept_still_passes_its_trace_on() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = traced(&server.url(), Otel);
    {
        let spans = Spans::sampled(Sampler::AlwaysOff);
        let request = info_span!("request");
        let added = client.enqueue(job("a")).instrument(request.clone()).await.unwrap();
        let found = get(&client, &added.id).await.job.traceparent.unwrap();
        let context = request.context().span().span_context().clone();
        assert!(found.starts_with(&format!("00-{}-", context.trace_id())) && found.ends_with("-00"), "{found}");
        assert!(!found.contains(&context.span_id().to_string()) && spans.all().is_empty());
    }
    // An app may filter our spans out. Its own one is then the parent. With a second subscriber in the
    // process, a span that one layer doesn't want looks like any other to us.
    for others in [vec![], vec![tracing::Dispatch::new(Registry::default())]] {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        let layer = layer.with_filter(filter::filter_fn(|metadata| metadata.target() != "systole"));
        let guard = tracing::subscriber::set_default(Registry::default().with(layer));
        let added = client.enqueue(job("a")).instrument(info_span!("request")).await.unwrap();
        let request = exporter.get_finished_spans().unwrap().remove(0);
        assert_eq!(get(&client, &added.id).await.job.traceparent, Some(header(&request)));
        drop((guard, others));
    }
}

#[tokio::test]
async fn a_failed_attempt_is_an_error_and_the_next_joins_the_trace() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let added = client.enqueue(job("a")).await.unwrap();
    let _working = work(&client, |worker| {
        worker.handle("a", |(): (), ctx: Context| async move {
            match ctx.attempt() {
                1 => Err("x".parse::<u32>().unwrap_err().into()),
                2 => panic!("too far"),
                _ => Ok(()),
            }
        })
    });
    let attempts = spans.attempts(3).await;
    assert_eq!(spans.outcomes(), ["failed", "failed", "completed"]);
    assert_eq!(attempts.iter().map(|span| text(span, "systole.job.attempt")).collect::<Vec<_>>(), ["1", "2", "3"]);
    let [first, second, third] = attempts.as_slice() else { panic!("{attempts:?}") };
    is_error(first, "core::num::error::ParseIntError", "invalid digit found in string");
    let told = exception(first);
    assert_eq!(told["exception.type"], "core::num::error::ParseIntError");
    assert_eq!(told["exception.message"], "invalid digit found in string");
    is_error(second, "panic", "the handler panicked: too far");
    is_no_error(third);
    assert!(attempts.iter().all(|span| span.parent_span_id == id(&spans.one("send q"))));

    client.enqueue(job("nobody").max_attempts(1)).await.unwrap();
    let attempts = spans.attempts(4).await;
    is_error(&attempts[3], "_OTHER", r#"this worker has no handler for "nobody""#);
    assert_eq!(finished(&client, &added.id).await.job.state, JobState::Completed);
}

#[tokio::test]
async fn a_waiting_workflow_is_one_trace() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let added = client.enqueue(job("a")).await.unwrap();
    let _working = work(&client, |worker| {
        worker.handle("a", |(): (), ctx: Context| async move {
            ctx.step("once", async { Ok(1) }).await?;
            ctx.sleep("nap", ms(300)).await?;
            ctx.wait_for_signal::<()>("go", Duration::from_secs(60)).await?;
            Ok(())
        })
    });
    spans.attempts(2).await;
    client.signal(&added.id, "go", &()).await.unwrap();
    let attempts = spans.attempts(3).await;
    assert_eq!(spans.outcomes(), ["sleeping", "waiting", "completed"]);
    let send = spans.one("send q");
    assert!(attempts.iter().all(|span| span.parent_span_id == id(&send)));
    assert_eq!(spans.one("step once").parent_span_id, id(&attempts[0]));
    spans.all().iter().for_each(is_no_error);
}

#[tokio::test]
async fn steps_that_fail_or_are_told_to_stop() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let added = client.enqueue(job("a")).await.unwrap();
    let waits = Arc::new(Notify::new());
    let _working = work(&client, |worker| {
        let waits = Arc::clone(&waits);
        worker.lease(Duration::from_secs(1)).handle("a", move |(): (), ctx: Context| {
            let waits = Arc::clone(&waits);
            async move {
                assert!(ctx.step::<(), _>("bad", async { Err("no".into()) }).await.is_err());
                let cut = async {
                    waits.notify_one();
                    Err(ctx.cancelled().await.into())
                };
                ctx.step::<(), _>("cut", cut).await
            }
        })
    });
    waits.notified().await;
    client.cancel(&added.id).await.unwrap();
    let attempts = spans.attempts(1).await;
    assert_eq!(spans.outcomes(), ["cancelled"]);
    is_error(&spans.one("step bad"), "_OTHER", "no");
    assert_eq!(exception(&spans.one("step bad"))["exception.message"], "no");
    is_no_error(&spans.one("step cut"));
    is_no_error(&attempts[0]);
}

#[tokio::test]
async fn held_lost_and_released_jobs_are_no_errors() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    client.enqueue(job("unsure")).await.unwrap();
    let handlers = |worker: systole::WorkerBuilder| {
        worker
            .handle("unsure", |(): (), _| async { Err::<(), _>(JobError::outcome_unknown("who knows")) })
            .handle("slow", |(): (), _| async { Ok(sleep(Duration::from_secs(60)).await) })
            .shutdown_timeout(ms(1))
            .stop_grace(ms(1))
    };
    let working = work(&client, handlers);
    spans.attempts(1).await;
    let slow = client.enqueue(job("slow")).await.unwrap();
    let active = async |id: &str| until("it runs", async || get(&client, id).await.job.state == JobState::Active).await;
    active(&slow.id).await;
    sleep(ms(100)).await; // The handler starts after its claim.
    working.stop().await;
    assert_eq!(spans.outcomes(), ["held", "released"]);
    client.cancel(&slow.id).await.unwrap();

    let network = Network::to(&server).await;
    network.fault(|sent| if sent.path.ends_with("/heartbeat") { Fault::Lost } else { Fault::None });
    client.enqueue(job("slow")).await.unwrap();
    let cut_off = traced(&format!("http://127.0.0.1:{}", network.port), Otel);
    let _working = work(&cut_off, |worker| handlers(worker).lease(Duration::from_secs(1)));
    spans.attempts(3).await.iter().for_each(is_no_error);
    assert_eq!(spans.outcomes(), ["held", "released", "lease_lost"]);
}

#[tokio::test]
async fn a_refused_request_is_an_error() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    client.enqueue(job("a").priority(1_000)).await.unwrap_err();
    let send = spans.one("send q");
    assert_eq!((text(&send, "error.type").as_str(), exception(&send)["exception.type"].as_str()), ("invalid", "invalid"));
    client.enqueue_many([job("a").priority(1_000), job("a")]).await.unwrap_err();
    let creates = spans.named("create q");
    assert_eq!(creates.len(), 2);
    for create in creates {
        assert!(matches!(create.status, Status::Error { .. }) && exceptions(&create).is_empty());
        assert_eq!(text(&create, "error.type"), "invalid");
    }
    assert_eq!(exception(&spans.named("send q")[1])["exception.type"], "invalid");
}

#[tokio::test]
async fn nothing_private_is_in_a_span() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let client = traced(&server.url(), Otel);
    let private = |payload: &str| job("a").payload(payload).group("SECRET-group").unique_for(Duration::from_secs(60));
    let added = client.enqueue(private("SECRET-1").unique_key("SECRET-key-1")).await.unwrap();
    client.enqueue_many([private("SECRET-2").unique_key("SECRET-key-2")]).await.unwrap();
    client.enqueue(job("number").payload("SECRET-3")).await.unwrap();
    let _working = work(&client, |worker| {
        worker.handle("number", |_: u32, _| async { Ok(()) }).handle("a", |_: String, ctx: Context| async move {
            ctx.step("s", async { Ok("SECRET-step".to_owned()) }).await?;
            Ok("SECRET-result")
        })
    });
    let mut outcomes = spans.attempts(3).await.iter().map(|span| text(span, "systole.job.outcome")).collect::<Vec<_>>();
    outcomes.sort();
    assert_eq!(outcomes, ["completed", "completed", "failed"]);
    assert_eq!(finished(&client, &added.id).await.result.get(), r#""SECRET-result""#);
    let shown = format!("{:?}", spans.all());
    assert!(shown.contains("the payload does not fit") && !shown.contains("SECRET"), "{shown}");
}

/// Panics wherever it is told to.
struct Broken(&'static str);

impl Broken {
    fn at(&self, place: &str) {
        assert!(self.0 != place, "broken {place}");
    }
}

impl TraceContext for Broken {
    fn traceparent(&self, span: &Span) -> Option<String> {
        self.at("traceparent");
        if self.0 == "malformed" { Some("no header\n".into()) } else { Otel.traceparent(span) }
    }

    fn set_parent(&self, span: &Span, traceparent: &str) {
        self.at("set_parent");
        Otel.set_parent(span, traceparent);
    }
}

impl<S: tracing::Subscriber> Layer<S> for Broken {
    fn on_new_span(&self, _: &tracing::span::Attributes<'_>, _: &tracing::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        self.at("new_span");
    }

    fn on_record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        self.at("record");
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        // Not in the HTTP client.
        if event.metadata().target() == "systole" {
            self.at("event");
        }
    }

    fn on_enter(&self, _: &tracing::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        self.at("enter");
    }

    fn on_exit(&self, _: &tracing::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        self.at("exit");
    }

    fn on_close(&self, _: tracing::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        self.at("close");
    }
}

/// An error that panics when it is written out.
#[derive(Debug)]
struct Unreadable;

impl fmt::Display for Unreadable {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("unreadable")
    }
}

impl std::error::Error for Unreadable {}

#[tokio::test]
async fn a_tracer_that_panics_harms_no_job() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let plain = server.client();
    let places = ["traceparent", "malformed", "set_parent", "new_span", "record", "event", "enter", "exit", "close"];
    for place in places {
        let _guard = tracing::subscriber::set_default(Registry::default().with(Broken(place)));
        let client = traced(&server.url(), Broken(place));
        let runs = Counter::default();
        let working = work(&client, |worker| {
            let (first, second) = (runs.clone(), runs.clone());
            worker
                .handle("ok", move |(): (), ctx: Context| {
                    let runs = first.clone();
                    async move {
                        runs.add();
                        ctx.step("s", async { Ok(runs.add()) }).await
                    }
                })
                .handle("bad", move |(): (), _| {
                    second.add();
                    async { Err::<(), _>(JobError::fatal(Unreadable)) }
                })
                .handle("panics", |(): (), _| async { if true { panic!("on purpose") } else { Ok(()) } })
        });
        let good = client.enqueue(job("ok")).await.unwrap();
        let bad = client.enqueue_many([job("bad"), job("panics").max_attempts(1)]).await.unwrap();
        assert_eq!(finished(&plain, &good.id).await.job.state, JobState::Completed, "{place}");
        assert!(finished(&plain, &bad[0].id).await.job.error.unwrap().contains("panicked while"), "{place}");
        assert!(finished(&plain, &bad[1].id).await.job.error.unwrap().contains("on purpose"), "{place}");
        assert_eq!(working.reports.kinds(), ["failed", "failed"], "{place}");
        working.stop().await;
        assert_eq!(runs.get(), 3, "{place}");
    }
}

#[tokio::test]
async fn without_a_tracer_there_are_no_spans() {
    if older_than(3) {
        return;
    }
    let (server, spans) = (Server::start().await, Spans::new());
    let plain = client(&server.url());
    let added = plain.enqueue(job("a")).instrument(info_span!("request")).await.unwrap();
    plain.enqueue_many([job("a")]).await.unwrap();
    assert_eq!(get(&plain, &added.id).await.job.traceparent, None);
    {
        let _working = work(&plain, |worker| worker.handle("a", nothing));
        finished(&plain, &added.id).await;
    }
    assert_eq!(spans.names(), ["request"]);
    // The attempt of a job without a trace starts one, whatever is active where the worker starts.
    let traced = traced(&server.url(), Otel);
    let added = plain.enqueue(job("a")).await.unwrap();
    let start = info_span!("start");
    let _working = start.in_scope(|| work(&traced, |worker| worker.handle("a", nothing)));
    finished(&plain, &added.id).await;
    until("it ends", async || !spans.outcomes().is_empty()).await;
    assert!(spans.named("process q").iter().all(|span| span.parent_span_id == SpanId::INVALID));
}
