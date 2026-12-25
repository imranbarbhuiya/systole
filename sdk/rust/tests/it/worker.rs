use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use systole::{Backoff, Client, Code, Context, Error, JobError, JobState, NewJob, QueueSettings, StopReason, Worker};
use tokio::sync::oneshot;
use tokio::time::sleep;

use crate::harness::{Counter, Fault, Network, Seen, Server, answer, finished, get, ms, older_than, until, work};

fn job(name: &str) -> NewJob {
    NewJob::new("q").name(name)
}

/// Leaves only the events to tell a worker of new work.
const NEVER: Duration = Duration::from_secs(3_600);

fn fast() -> Backoff {
    Backoff::fixed(ms(1))
}

#[tokio::test]
async fn runs_typed_jobs_and_saves_their_results() {
    #[derive(Serialize, Deserialize)]
    struct Add {
        a: i64,
        b: i64,
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Sum {
        sum: i64,
        attempt: u32,
    }
    async fn add(Add { a, b }: Add, ctx: Context) -> Result<Sum, JobError> {
        Ok(Sum { sum: a + b, attempt: ctx.attempt() })
    }
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(job("add").payload(&Add { a: 1, b: 2 })).await.unwrap().id;
    let nothing = client.enqueue(job("nothing")).await.unwrap().id;
    let bad = client.enqueue(job("add").payload(&Some("x"))).await.unwrap().id;
    let working = work(&client, |worker| worker.name("host-1").handle("add", add).handle("nothing", |(): (), _| async { Ok(()) }));
    let found = finished(&client, &id).await;
    assert_eq!(found.result.parse::<Sum>().unwrap(), Sum { sum: 3, attempt: 1 });
    assert_eq!(found.job.worker.as_deref(), Some("host-1"));
    assert_eq!(finished(&client, &nothing).await.result.get(), "null");
    // A payload that doesn't fit will not fit next time either.
    let bad = finished(&client, &bad).await.job;
    assert_eq!((bad.state, bad.attempt), (JobState::Failed, 1));
    assert!(bad.error.as_deref().unwrap().starts_with("the payload does not fit: invalid type"), "{:?}", bad.error);
    assert_eq!(working.reports.kinds(), ["failed"]);
}

#[tokio::test]
async fn never_claims_more_than_its_free_slots() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let added = client.enqueue_many((0..20).map(|_| job("job"))).await.unwrap();
    let (active, limits, most) = (Counter::default(), Seen::new(), Seen::new());
    let (running, seen) = (active.clone(), limits.clone());
    network.fault(move |sent| {
        if sent.path == "/v1/claim" || sent.path == "/v1/next" {
            let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
            seen.push(body["limit"].as_u64().unwrap() <= 3 - running.get());
        } else if sent.path == "/v1/complete" {
            let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
            if let Some(claim) = body.get("claim") {
                seen.push(claim["limit"].as_u64().unwrap() <= 3 - running.get());
            }
        }
        Fault::None
    });
    let peak = most.clone();
    let _working = work(&client, |worker| {
        worker.concurrency(3).handle("job", move |(): (), _| {
            let (active, peak) = (active.clone(), peak.clone());
            async move {
                peak.push(active.add());
                sleep(ms(15)).await;
                active.sub();
                Ok(())
            }
        })
    });
    for added in added {
        assert_eq!(finished(&client, &added.id).await.job.state, JobState::Completed);
    }
    assert_eq!(most.all().into_iter().max(), Some(3));
    let limits = limits.all();
    assert!(limits.len() > 1 && limits.iter().all(|fits| *fits), "{limits:?}");
}

/// The server holds back a full group, and its event says when there is room again.
#[tokio::test]
async fn a_busy_group_leaves_room_for_others() {
    if older_than(2) {
        return; // `client::groups` checks what it does instead.
    }
    let server = Server::start().await;
    let client = server.client();
    client.update_queue("q", QueueSettings::new().max_active_per_group(1)).await.unwrap();
    let busy = client.enqueue_many((0..4).map(|_| job("job").group("busy"))).await.unwrap();
    let other = client.enqueue(job("job").group("other")).await.unwrap();
    let (active, most, order) = (Counter::default(), Seen::new(), Seen::new());
    let _working = work(&client, |worker| {
        let (active, most, order) = (active.clone(), most.clone(), order.clone());
        worker.poll_interval(NEVER).handle("job", move |(): (), ctx: Context| {
            let (active, most, order) = (active.clone(), most.clone(), order.clone());
            async move {
                let group = ctx.info().group.clone().unwrap_or_default();
                order.push(group.clone());
                if group == "busy" {
                    most.push(active.add());
                    sleep(ms(100)).await;
                    active.sub();
                }
                Ok(())
            }
        })
    });
    for added in busy.iter().chain([&other]) {
        assert_eq!(finished(&client, &added.id).await.job.state, JobState::Completed);
    }
    assert_eq!(most.all(), [1; 4]);
    assert!(order.all().iter().position(|group| group == "other") <= Some(1), "{:?}", order.all());
}

#[tokio::test]
async fn an_idle_worker_waits_for_events_and_survives_a_cut_stream() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let _working = work(&client, |worker| worker.poll_interval(NEVER).handle("job", |(): (), _| async { Ok("done") }));
    until("the stream opens", async || network.count("/v1/events") == 1 && network.count("/v1/claim") >= 1).await;
    sleep(ms(300)).await;
    let claims = network.count("/v1/claim");
    sleep(ms(400)).await;
    assert_eq!(network.count("/v1/claim"), claims, "claimed without an event");

    let first = client.enqueue(job("job")).await.unwrap().id;
    assert_eq!(finished(&client, &first).await.result.get(), "\"done\"");

    // This job's event has no stream to arrive on. Opening the next one makes up for it.
    network.cut_streams();
    let second = client.enqueue(job("job")).await.unwrap().id;
    finished(&client, &second).await;
    until("the stream reconnects", async || network.count("/v1/events") == 2).await;
}

#[tokio::test]
async fn completing_refills_free_slots_and_falls_back_on_old_servers() {
    let server = Server::start().await;
    if !older_than(4) {
        let network = Network::to(&server).await;
        let client = network.client();
        let ids = client.enqueue_many((0..12).map(|n| job("job").payload(&n))).await.unwrap();
        let working = work(&client, |worker| {
            worker.concurrency(2).handle("job", |n: usize, _| async move {
                sleep(ms(10)).await;
                Ok(n)
            })
        });
        for (n, added) in ids.iter().enumerate() {
            assert_eq!(finished(&client, &added.id).await.result.parse::<usize>().unwrap(), n);
        }
        let refills = network.sent().iter().filter(|sent| sent.path == "/v1/complete" && sent.body.contains("\"claim\"")).count();
        assert!(refills >= 1, "expected at least one refill complete, saw {refills}");
        let claims = network.count("/v1/claim");
        assert!(claims <= 4, "expected refills to avoid repeated /v1/claim, saw {claims}");
        let reports = working.reports.clone();
        working.stop().await;
        assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
    }

    // An older server that rejects `claim` on `/v1/complete` gets plain completes from then on.
    let old_net = Network::to(&server).await;
    old_net.fault(|sent| {
        if sent.path == "/v1/complete" && sent.body.contains("\"claim\"") {
            Fault::Instead(answer("400 Bad Request", r#"{"error":{"code":"invalid","message":"unknown field claim"}}"#))
        } else {
            Fault::None
        }
    });
    let old_client = old_net.client();
    let ids = old_client.enqueue_many((0..4).map(|n| job("job").payload(&n))).await.unwrap();
    let working = work(&old_client, |worker| worker.concurrency(1).handle("job", |n: usize, _| async move { Ok(n) }));
    for (n, added) in ids.iter().enumerate() {
        assert_eq!(finished(&old_client, &added.id).await.result.parse::<usize>().unwrap(), n);
    }
    let rejected = old_net.sent().iter().filter(|sent| sent.path == "/v1/complete" && sent.body.contains("\"claim\"")).count();
    assert_eq!(rejected, 1, "should stop asking for refill after first 400 invalid");
    let reports = working.reports.clone();
    working.stop().await;
    assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
}

#[tokio::test]
async fn an_idle_worker_waits_on_next_and_falls_back_on_404_and_overload() {
    let server = Server::start().await;

    // 1. Against a server with /v1/next, an idle worker waits on /v1/next and wakes immediately.
    if !older_than(4) {
        let network = Network::to(&server).await;
        let client = network.client();
        let working = work(&client, |worker| worker.poll_interval(NEVER).handle("job", |(): (), _| async { Ok("via-next") }));
        until("the worker waits on /v1/next", async || network.count("/v1/next") >= 1).await;
        let claims_before = network.count("/v1/claim");
        let id = client.enqueue(job("job")).await.unwrap().id;
        assert_eq!(finished(&client, &id).await.result.get(), "\"via-next\"");
        // An event hint may race with /v1/next and trigger one ordinary claim.
        assert!(network.count("/v1/claim") <= claims_before + 1);
        let reports = working.reports.clone();
        working.stop().await;
        assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
    }

    // 2. A 404 on /v1/next disables waiting claims permanently with no error reported.
    let net404 = Network::to(&server).await;
    net404.fault(|sent| {
        if sent.path == "/v1/next" {
            Fault::Instead(answer("404 Not Found", r#"{"error":{"code":"not_found","message":"not found"}}"#))
        } else {
            Fault::None
        }
    });
    let client404 = net404.client();
    let working = work(&client404, |worker| worker.poll_interval(NEVER).handle("job", |(): (), _| async { Ok("via-events") }));
    until("404 fallback observed", async || net404.count("/v1/next") == 1 && net404.count("/v1/events") == 1).await;
    sleep(ms(100)).await;
    let id = client404.enqueue(job("job")).await.unwrap().id;
    assert_eq!(finished(&client404, &id).await.result.get(), "\"via-events\"");
    assert_eq!(net404.count("/v1/next"), 1, "must not retry /v1/next after 404");
    let reports = working.reports.clone();
    working.stop().await;
    assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());

    // 3. An overloaded /v1/next backs off silently without reporting an error.
    let net503 = Network::to(&server).await;
    net503.fault(|sent| {
        if sent.path == "/v1/next" {
            Fault::Instead(answer("503 Service Unavailable", r#"{"error":{"code":"overloaded","message":"too many waiters"}}"#))
        } else {
            Fault::None
        }
    });
    let client503 = net503.client();
    let working = work(&client503, |worker| worker.poll_interval(NEVER).handle("job", |(): (), _| async { Ok("after-503") }));
    until("overload fallback observed", async || net503.count("/v1/next") == 1 && net503.count("/v1/events") == 1).await;
    let id = client503.enqueue(job("job")).await.unwrap().id;
    assert_eq!(finished(&client503, &id).await.result.get(), "\"after-503\"");
    assert_eq!(net503.count("/v1/next"), 1, "must back off /v1/next after overload");
    let reports = working.reports.clone();
    working.stop().await;
    assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
}

#[tokio::test]
async fn a_refresh_event_leads_to_a_claim() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let _working = work(&network.client(), |worker| worker.poll_interval(NEVER).handle("job", |(): (), _| async { Ok(()) }));
    until("the stream opens", async || network.count("/v1/events") == 1).await;
    sleep(ms(300)).await;
    network.forget();
    // The real server sends `refresh` when more than 64 queues get work at once.
    let elsewhere = (0..100).map(|n| NewJob::new(format!("other-{n}")));
    server.client().enqueue_many(elsewhere).await.unwrap();
    until("a claim after the refresh", async || network.count("/v1/claim") > 0).await;
}

#[tokio::test]
async fn polls_and_backs_off_while_the_stream_keeps_failing() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault(|sent| if sent.path.starts_with("/v1/events") { Fault::Lost } else { Fault::None });
    let client = network.client();
    let working = work(&client, |worker| worker.poll_interval(ms(200)).handle("job", |(): (), _| async { Ok(()) }));
    sleep(ms(100)).await;
    let id = client.enqueue(job("job")).await.unwrap().id;
    finished(&client, &id).await;
    sleep(ms(700)).await;
    let tries = network.count("/v1/events");
    assert!((2..=6).contains(&tries), "{tries} tries");
    assert_eq!(working.reports.kinds(), ["server"], "reports an outage once");
}

#[tokio::test]
async fn hears_of_work_in_a_queue_whose_name_has_a_comma() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let _working = work(&client, |worker| worker.poll_interval(NEVER).queue("a,b").handle("job", |(): (), _| async { Ok(()) }));
    until("the stream opens", async || network.count("/v1/events") == 1).await;
    sleep(ms(300)).await;
    let id = client.enqueue(NewJob::new("a,b").name("job")).await.unwrap().id;
    finished(&client, &id).await;
}

#[tokio::test]
async fn heartbeats_keep_a_job_that_outlives_its_lease() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(job("job")).await.unwrap().id;
    let working = work(&client, |worker| {
        worker.lease(ms(1_000)).handle("job", |(): (), ctx: Context| async move {
            ctx.progress(40).await?;
            assert!(matches!(ctx.progress(101).await, Err(Error::InvalidInput(_))));
            sleep(ms(3_500)).await;
            Ok(())
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.job.state, found.job.attempt, found.job.progress, found.attempts.len()), (JobState::Completed, 1, 40, 0));
    assert!(working.reports.kinds().is_empty());
}

#[tokio::test]
async fn cancelling_stops_the_handler_and_saves_nothing() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let polite = client.enqueue(job("polite")).await.unwrap().id;
    let deaf = client.enqueue(job("deaf")).await.unwrap().id;
    let (started, reasons, dropped) = (Counter::default(), Seen::new(), Counter::default());
    let working = work(&client, |worker| {
        let (began, seen) = (started.clone(), reasons.clone());
        let worker = worker.stop_grace(ms(200)).handle("polite", move |(): (), ctx: Context| {
            let (began, seen) = (began.clone(), seen.clone());
            async move {
                began.add();
                seen.push(ctx.cancelled().await);
                assert!(matches!(ctx.progress(1).await, Err(Error::Stopped(StopReason::Cancelled))));
                Ok("too late")
            }
        });
        let (began, dropped) = (started.clone(), dropped.clone());
        worker.handle("deaf", move |(): (), _| {
            let (began, on_drop) = (began.clone(), OnDrop(dropped.clone()));
            async move {
                let _on_drop = on_drop;
                began.add();
                sleep(ms(60_000)).await;
                Ok("never")
            }
        })
    });
    until("both run", async || started.get() == 2).await;
    client.cancel(&polite).await.unwrap();
    client.cancel(&deaf).await.unwrap();
    // The lease is 30 s, so this comes from the event and not from a regular heartbeat.
    let start = Instant::now();
    until("both stop", async || reasons.all().len() == 1 && dropped.get() == 1).await;
    assert!(start.elapsed() < ms(8_000));
    assert_eq!(reasons.all(), [StopReason::Cancelled]);
    working.stop().await;
    for id in [&polite, &deaf] {
        let found = get(&client, id).await;
        assert_eq!((found.job.state, found.result.get()), (JobState::Cancelled, "null"));
    }
    assert_eq!(network.count("/v1/complete") + network.count("/fail"), 0);
}

struct OnDrop(Counter);

impl Drop for OnDrop {
    fn drop(&mut self) {
        self.0.add();
    }
}

#[tokio::test]
async fn a_worker_that_lost_its_lease_stops_and_cannot_overwrite_the_next_one() {
    let server = Server::start().await;
    let cut_off = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job").backoff(fast())).await.unwrap().id;
    let (started, reasons) = (Counter::default(), Seen::new());
    let first = work(&cut_off.client(), |worker| {
        let (started, reasons) = (started.clone(), reasons.clone());
        worker.lease(ms(1_000)).handle("job", move |(): (), ctx: Context| {
            let (started, reasons) = (started.clone(), reasons.clone());
            async move {
                started.add();
                reasons.push(ctx.cancelled().await);
                Ok("stale")
            }
        })
    });
    until("the job runs", async || started.get() == 1).await;
    cut_off.fault(|_| Fault::Lost);

    let second = work(&client, |worker| worker.handle("job", |(): (), _| async { Ok("fresh") }));
    let found = finished(&client, &id).await;
    assert_eq!((found.result.get(), found.job.attempt, found.attempts[0].error.as_str()), ("\"fresh\"", 2, "lease expired"));
    until("the first worker lets go", async || first.reports.about(&id) == ["lease lost"]).await;
    assert_eq!(reasons.all(), [StopReason::LeaseLost]);
    assert_eq!(get(&client, &id).await.result.get(), "\"fresh\"");
    assert!(second.reports.kinds().is_empty());
}

/// The lease ends while the handler, whose worker can't hear of it, still works. Its result arrives
/// after another worker's, and must change nothing.
#[tokio::test]
async fn a_late_result_is_refused() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job").backoff(fast())).await.unwrap().id;
    // The complete leaves in time, but the network holds on to it.
    let (sent, arrived) = oneshot::channel();
    let mut sent = Some(sent);
    network.fault(move |request| {
        if request.path == "/v1/complete" {
            let _ = sent.take().map(|sent| sent.send(request.body.clone()));
            return Fault::Lost;
        }
        if request.path.ends_with("/heartbeat") { Fault::Lost } else { Fault::None }
    });
    let first = work(&network.client(), |worker| worker.lease(ms(1_000)).handle("job", |(): (), _| async { Ok("stale") }));
    let body = arrived.await.unwrap();
    let _second = work(&client, |worker| worker.handle("job", |(): (), _| async { Ok("fresh") }));
    assert_eq!(finished(&client, &id).await.result.get(), "\"fresh\"");
    // Now it gets there.
    let answer = post(&server, "/v1/complete", &body).await;
    assert!(answer.contains("lease_lost"), "{answer}");
    assert_eq!(get(&client, &id).await.result.get(), "\"fresh\"");
    until("the first worker lets go", async || first.reports.about(&id) == ["lease lost"]).await;
}

/// The answer to the claim takes most of the lease, but the server counts from when it got the claim.
#[tokio::test]
async fn a_slow_claim_does_not_cost_the_job() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job").max_attempts(1)).await.unwrap().id;
    network.fault_once("/v1/claim", Fault::Late(ms(1_500)));
    let working = work(&network.client(), |worker| {
        worker.lease(ms(2_000)).handle("job", |(): (), ctx: Context| async move {
            sleep(ms(900)).await;
            Ok(ctx.stop_reason().is_none())
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.job.state, found.result.get()), (JobState::Completed, "true"));
    assert!(working.reports.kinds().is_empty());
}

/// The worker has to assume that its lease is over, but the server still holds it.
#[tokio::test]
async fn the_server_decides_about_a_finished_result() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job").max_attempts(1)).await.unwrap().id;
    let mut claims = 0;
    network.fault(move |sent| {
        claims += u32::from(sent.path == "/v1/claim");
        match sent.path.as_str() {
            "/v1/claim" if claims == 1 => Fault::Late(ms(1_200)),
            path if path.ends_with("/heartbeat") => Fault::Lost,
            _ => Fault::None,
        }
    });
    let reasons = Seen::new();
    let working = work(&network.client(), |worker| {
        let reasons = reasons.clone();
        worker.lease(ms(2_000)).handle("job", move |(): (), ctx: Context| {
            let reasons = reasons.clone();
            async move {
                reasons.push(ctx.cancelled().await);
                Ok("done")
            }
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.job.state, found.result.get()), (JobState::Completed, "\"done\""));
    assert_eq!(reasons.all(), [StopReason::LeaseLost]);
    assert!(working.reports.kinds().is_empty(), "{:?}", working.reports.kinds());
}

#[tokio::test]
async fn no_step_starts_after_the_lease() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(job("job").max_attempts(1)).await.unwrap().id;
    let effects = Counter::default();
    let working = work(&client, |worker| {
        let effects = effects.clone();
        worker.lease(ms(1_000)).handle("job", move |(): (), ctx: Context| {
            let effects = effects.clone();
            async move {
                std::thread::sleep(ms(1_200)); // Holds up the heartbeats as well.
                ctx.step("charge", async { Ok(effects.add()) }).await
            }
        })
    });
    assert_eq!(finished(&client, &id).await.job.state, JobState::Failed);
    until("the loss is reported", async || working.reports.about(&id) == ["lease lost"]).await;
    assert_eq!(effects.get(), 0);
}

async fn post(server: &Server, path: &str, body: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", server.port)).await.unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nhost: 127.0.0.1:{}\r\nauthorization: Bearer {}\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
        server.port,
        crate::harness::TOKEN,
        body.len()
    );
    stream.write_all((head + body).as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

#[tokio::test]
async fn failures_and_panics_retry_unless_the_error_says_not_to() {
    let server = Server::start().await;
    let client = server.client();
    let add = async |job: NewJob| client.enqueue(job).await.unwrap().id;
    let flaky = add(job("flaky").backoff(fast())).await;
    let panics = add(job("panics").backoff(fast())).await;
    let fatal = add(job("fatal")).await;
    let later = add(job("later").backoff(Backoff::fixed(ms(60_000)))).await;
    let unknown = add(job("unknown").max_attempts(1)).await;
    let odd = add(job("odd")).await;
    let large = add(job("large")).await;
    let largest = add(job("largest")).await;
    let patient = add(job("patient")).await;
    let unspeakable = add(job("unspeakable").max_attempts(1)).await;
    let working = work(&client, |worker| {
        worker
            .handle("flaky", |(): (), ctx: Context| async move {
                if ctx.attempt() < 3 {
                    std::fs::read("/does/not/exist")?;
                }
                Ok(ctx.attempt())
            })
            .handle("panics", |(): (), ctx: Context| {
                assert!(ctx.attempt() > 1, "before the future");
                async move {
                    assert!(ctx.attempt() > 2, "in attempt {}", ctx.attempt());
                    Ok(())
                }
            })
            .handle("fatal", |(): (), _| async { Err::<(), _>(JobError::fatal("never")) })
            .handle("later", |(): (), ctx: Context| async move {
                if ctx.attempt() == 1 { Err(JobError::from("soon").retry_in(ms(1))) } else { Ok(()) }
            })
            .handle("odd", |(): (), _| async { Ok(std::collections::HashMap::from([((1, 2), 3)])) })
            .handle("large", |(): (), _| async { Ok("x".repeat(1024 * 1024 - 1)) })
            .handle("largest", |(): (), _| async { Ok("x".repeat(1024 * 1024 - 2)) }) // And two quotes.
            .handle("patient", |(): (), _| async { Err::<(), _>(JobError::from("busy").retry_in(Duration::MAX)) })
            .handle("unspeakable", |(): (), _| async { Err::<(), _>(Unspeakable.into()) })
    });
    let found = finished(&client, &flaky).await;
    assert_eq!((found.result.get(), found.attempts.len()), ("3", 2));
    assert!(found.attempts[0].error.contains("No such file"), "{}", found.attempts[0].error);

    let found = finished(&client, &panics).await;
    let errors: Vec<_> = found.attempts.iter().map(|attempt| attempt.error.as_str()).collect();
    assert_eq!(errors, ["the handler panicked: before the future", "the handler panicked: in attempt 2"]);
    assert_eq!((found.job.state, found.job.attempt), (JobState::Completed, 3));

    assert_eq!(finished(&client, &later).await.job.state, JobState::Completed);
    let largest = finished(&client, &largest).await;
    assert_eq!((largest.job.state, largest.result.get().len()), (JobState::Completed, 1024 * 1024));
    for (id, error) in [
        (&fatal, "never"),
        (&unknown, "no handler for \"unknown\""),
        (&odd, "can't be saved"),
        (&large, "larger than 1 MiB"),
        (&patient, "busy (not tried again: a retry delay must be at most ten years"),
        (&unspeakable, "panicked while it was written out"),
    ] {
        let job = finished(&client, id).await.job;
        assert_eq!((job.state, job.attempt), (JobState::Failed, 1), "{error}");
        assert!(job.error.as_deref().unwrap().contains(error), "{:?}", job.error);
    }
    assert_eq!(working.reports.kinds(), vec!["failed"; 11]);
}

#[derive(Debug)]
struct Unspeakable;

impl std::error::Error for Unspeakable {}

impl std::fmt::Display for Unspeakable {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("in Display")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_that_finish_together_complete_together() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let added = client.enqueue_many((0..40).map(|n| job("job").payload(&n))).await.unwrap();
    let all = Arc::new(tokio::sync::Barrier::new(40));
    let _working = work(&client, |worker| {
        worker.concurrency(40).handle("job", move |n: usize, _| {
            let all = Arc::clone(&all);
            async move {
                all.wait().await;
                Ok(n)
            }
        })
    });
    for (n, added) in added.iter().enumerate() {
        assert_eq!(finished(&client, &added.id).await.result.parse::<usize>().unwrap(), n);
    }
    let requests = network.count("/v1/complete");
    assert!(requests <= 6, "{requests} requests");
}

#[tokio::test]
async fn a_lost_answer_to_a_last_request_is_repeated_and_harmless() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let id = client.enqueue(job("job")).await.unwrap().id;
    let bad = client.enqueue(job("bad").max_attempts(1)).await.unwrap().id;
    let (mut completes, mut fails) = (0, 0);
    network.fault(move |sent| {
        let tries = if sent.path == "/v1/complete" {
            &mut completes
        } else if sent.path.ends_with("/fail") {
            &mut fails
        } else {
            return Fault::None;
        };
        *tries += 1;
        if *tries == 1 { Fault::Unanswered } else { Fault::None }
    });
    let working = work(&client, |worker| {
        worker.handle("job", |(): (), _| async { Ok(1) }).handle("bad", |(): (), _| async { Err::<(), _>("no".into()) })
    });
    assert_eq!(finished(&client, &id).await.result.get(), "1");
    assert_eq!(finished(&client, &bad).await.job.error.as_deref(), Some("no"));
    until("both are repeated", async || network.count("/v1/complete") == 2 && network.count("/fail") == 2).await;
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!(reports.kinds(), ["failed"]);
}

#[tokio::test]
async fn an_answer_that_does_not_confirm_a_result_is_reported() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    for body in [r#"{"results":[{"ok":false}]}"#, r#"{"results":[{}]}"#, r#"{"results":[]}"#] {
        network.fault(move |sent| if sent.path == "/v1/complete" { Fault::Instead(answer("200 OK", body)) } else { Fault::None });
        let id = client.enqueue(job("job")).await.unwrap().id;
        let working = work(&client, |worker| worker.handle("job", |(): (), _| async { Ok(1) }));
        until(body, async || working.reports.about(&id) == ["server"]).await;
    }

    // A batch whose answer is unreadable may be saved. Asking about each job by itself finds out.
    network.fault_once("/v1/complete", Fault::Replaced(answer("200 OK", "<html>")));
    let added = client.enqueue_many([job("two"), job("two")]).await.unwrap();
    let both = Arc::new(tokio::sync::Barrier::new(2));
    let working = work(&client, |worker| {
        worker.handle("two", move |(): (), _| {
            let both = Arc::clone(&both);
            async move {
                both.wait().await;
                Ok(())
            }
        })
    });
    for added in added {
        assert_eq!(finished(&client, &added.id).await.job.state, JobState::Completed);
    }
    let reports = working.reports.clone();
    working.stop().await;
    assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
}

#[tokio::test]
async fn a_result_the_server_refuses_fails_only_its_own_job() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    // The server is right to refuse this. The test only makes it refuse a whole batch.
    network.fault(|sent| {
        let refused = answer("400 Bad Request", r#"{"error":{"code":"invalid","message":"poison"}}"#);
        if sent.path == "/v1/complete" && sent.body.contains("poison") { Fault::Instead(refused) } else { Fault::None }
    });
    let added = client.enqueue_many((0..5).map(|n| job("job").payload(&n))).await.unwrap();
    let all = Arc::new(tokio::sync::Barrier::new(5));
    let _working = work(&client, |worker| {
        worker.handle("job", move |n: u32, _| {
            let all = Arc::clone(&all);
            async move {
                all.wait().await;
                Ok(if n == 2 { "poison" } else { "fine" })
            }
        })
    });
    for (n, added) in added.iter().enumerate() {
        let job = finished(&client, &added.id).await.job;
        assert_eq!((job.state, job.attempt), (if n == 2 { JobState::Failed } else { JobState::Completed }, 1));
    }
}

#[tokio::test]
async fn shutdown_finishes_what_runs_and_claims_nothing_more() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let id = client.enqueue(job("job")).await.unwrap().id;
    let started = Counter::default();
    let mut working = work(&client, |worker| {
        let started = started.clone();
        worker.handle("job", move |(): (), _| {
            started.add();
            async {
                sleep(ms(500)).await;
                Ok("done")
            }
        })
    });
    until("the job runs", async || started.get() == 1).await;
    until("no claim is out", async || network.count("/v1/claim") >= 2).await;
    sleep(ms(100)).await;
    working.ask_to_stop();
    sleep(ms(50)).await;
    let claims = network.count("/v1/claim");
    let next = client.enqueue(job("job")).await.unwrap().id;
    working.wait().await;
    assert_eq!(get(&client, &id).await.result.get(), "\"done\"");
    assert_eq!(get(&client, &next).await.job.state, JobState::Ready);
    assert_eq!(network.count("/v1/claim"), claims);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shutdown_gives_back_the_jobs_that_do_not_finish() {
    let server = Server::start().await;
    let client = server.client();
    let add = async |name: &str| client.enqueue(job(name).max_attempts(1)).await.unwrap().id;
    let (polite, wrapped, deaf, stuck) = (add("polite").await, add("wrapped").await, add("deaf").await, add("stuck").await);
    let (started, reasons) = (Counter::default(), Seen::new());
    let working = work(&client, |worker| {
        let worker = worker.shutdown_timeout(ms(100)).stop_grace(ms(300)).lease(ms(20_000));
        let (began, seen) = (started.clone(), reasons.clone());
        let worker = worker.handle("polite", move |(): (), ctx: Context| {
            let (began, seen) = (began.clone(), seen.clone());
            async move {
                began.add();
                let reason = ctx.cancelled().await;
                seen.push(reason);
                Err::<(), _>(reason.into())
            }
        });
        let began = started.clone();
        let worker = worker.handle("wrapped", move |(): (), ctx: Context| {
            began.add();
            async move {
                sleep(ms(200)).await;
                // The shutdown reaches the handler as an ordinary error, in any wrapper.
                Ok(ctx.step("next", async { Ok(1) }).await.map_err(|error| anyhow::anyhow!("while working: {error}"))?)
            }
        });
        let began = started.clone();
        let worker = worker.handle("deaf", move |(): (), _| {
            began.add();
            async { Ok(sleep(ms(60_000)).await) }
        });
        let began = started.clone();
        worker.handle("stuck", move |(): (), _| {
            began.add();
            async { Ok(std::thread::sleep(ms(5_000))) }
        })
    });
    until("all run", async || started.get() == 4).await;
    let asked = Instant::now();
    let reports = working.reports.clone();
    working.stop().await;
    assert!(asked.elapsed() < ms(4_000), "took {:?}", asked.elapsed());
    assert_eq!(reasons.all(), [StopReason::Shutdown]);
    // On their last attempt, and still not failed: stopping a worker isn't the job's fault.
    for id in [&polite, &wrapped, &deaf] {
        let found = get(&client, id).await;
        assert_eq!((found.job.attempt, found.attempts.len()), (0, 0), "{}", found.job.name);
        assert!(matches!(found.job.state, JobState::Waiting | JobState::Ready), "{}", found.job.name);
    }
    // This one still runs, so nobody else may have it yet.
    assert_eq!(get(&client, &stuck).await.job.state, JobState::Active);
    assert_eq!((reports.about(&stuck), reports.kinds().len()), (vec!["stuck"], 1));
}

#[tokio::test]
async fn shutdown_gives_back_jobs_that_arrive_in_a_late_claim() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job")).await.unwrap().id;
    let (release, until_answered) = oneshot::channel();
    network.fault_once("/v1/claim", Fault::Slow(until_answered));
    let ran = Counter::default();
    let mut working = work(&network.client(), |worker| {
        let ran = ran.clone();
        worker.handle("job", move |(): (), _| {
            ran.add();
            async { Ok(()) }
        })
    });
    until("the claim took the job", async || get(&client, &id).await.job.state == JobState::Active).await;
    working.ask_to_stop();
    sleep(ms(100)).await;
    release.send(()).unwrap();
    working.wait().await;
    assert_eq!((ran.get(), get(&client, &id).await.job.attempt), (0, 0));
}

#[tokio::test]
async fn a_shutdown_that_is_already_due_claims_nothing() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    for _ in 0..10 {
        let worker = Worker::builder(network.client()).queue("q").handle("job", |(): (), _| async { Ok(()) });
        worker.build().unwrap().run_until(std::future::ready(())).await;
    }
    assert_eq!(network.count("/v1/claim"), 0);
}

#[tokio::test]
async fn a_fatal_error_during_a_shutdown_stays_fatal() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(job("job")).await.unwrap().id;
    let started = Counter::default();
    let working = work(&client, |worker| {
        let started = started.clone();
        worker.shutdown_timeout(ms(10)).handle("job", move |(): (), ctx: Context| {
            started.add();
            async move {
                ctx.cancelled().await;
                Err::<(), _>(JobError::fatal("payment rejected"))
            }
        })
    });
    until("the job runs", async || started.get() == 1).await;
    working.stop().await;
    let job = get(&client, &id).await.job;
    assert_eq!((job.state, job.error.as_deref()), (JobState::Failed, Some("payment rejected")));
}

#[tokio::test]
async fn shutdown_ends_in_time_without_a_server() {
    let mut server = Server::start().await;
    let client = server.client();
    client.enqueue(job("job")).await.unwrap();
    let started = Counter::default();
    let working = work(&client, |worker| {
        let started = started.clone();
        worker.shutdown_timeout(ms(100)).stop_grace(ms(100)).handle("job", move |(): (), _| {
            started.add();
            async { Ok(sleep(ms(60_000)).await) }
        })
    });
    until("the job runs", async || started.get() == 1).await;
    server.kill().await;
    let asked = Instant::now();
    working.stop().await;
    assert!(asked.elapsed() < ms(5_000), "took {:?}", asked.elapsed());
}

#[test]
fn settings_are_checked() {
    let client = Client::builder().url("http://127.0.0.1:1").build().unwrap();
    let worker = || Worker::builder(client.clone()).handle("job", |(): (), _| async { Ok(()) });
    assert!(worker().build().is_err(), "no queue");
    assert!(Worker::builder(client.clone()).queue("q").build().is_err(), "no handler");
    assert!(worker().queue("").build().is_err());
    assert!(worker().queues((0..101).map(|n| n.to_string())).build().is_err());
    assert!(worker().queue("q").concurrency(0).build().is_err());
    assert!(worker().queue("q").lease(ms(999)).build().is_err());
    assert!(worker().queue("q").poll_interval(Duration::MAX).build().is_err());
    assert!(worker().queue("q").shutdown_timeout(Duration::MAX).build().is_err());
    assert!(worker().queue("q").stop_grace(Duration::MAX).build().is_err());
    assert!(worker().queue("q").name("host").build().is_ok_and(|worker| worker.name() == "host"));
}

#[tokio::test]
async fn a_result_of_exactly_1_mib_fits_and_one_that_is_redacted_at_once_is_null() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    let _working = work(&client, |worker| worker.handle("echo", |text: String, _| async move { Ok(text) }));
    // Two quotes come on top.
    let largest = "x".repeat(1024 * 1024 - 2);
    let added = client.enqueue(job("echo").payload(&largest)).await.unwrap();
    let found = finished(&client, &added.id).await;
    assert_eq!((found.job.state, found.result.get().len()), (JobState::Completed, 1024 * 1024));
    let refused = client.enqueue(job("echo").payload(&format!("{largest}x"))).await.unwrap_err();
    assert_eq!(refused.code(), Some(&Code::Invalid));
    let refused = client.enqueue(job("echo").payload(&largest.repeat(2))).await.unwrap_err();
    assert_eq!(refused.code(), Some(&Code::TooLarge));

    client.update_queue("q", QueueSettings::new().redact_after(Duration::ZERO)).await.unwrap();
    let added = client.enqueue(job("echo").payload("private")).await.unwrap();
    let found = finished(&client, &added.id).await;
    assert_eq!((found.job.state, found.job.redacted, found.result.get()), (JobState::Completed, true, "null"));
    assert_eq!(found.result.parse::<Option<String>>().unwrap(), None);
}

#[tokio::test]
async fn refill_guards_stop_lost_answer_lease_origin_and_malformed_refill_jobs() {
    if older_than(4) {
        return;
    }
    let server = Server::start().await;

    // 1. Stop during a held refill: refill job must NOT run and must return with attempt 0.
    {
        let network = Network::to(&server).await;
        let client = network.client();
        let j1 = client.enqueue(job("work").payload(&1u32)).await.unwrap().id;
        let j2 = client.enqueue(job("work").payload(&2u32)).await.unwrap().id;
        let (hold_tx, hold_rx) = oneshot::channel::<()>();
        let (seen_refill_tx, seen_refill_rx) = oneshot::channel::<()>();
        let hold_rx = Arc::new(std::sync::Mutex::new(Some(hold_rx)));
        let seen_tx = Arc::new(std::sync::Mutex::new(Some(seen_refill_tx)));
        network.fault(move |req| {
            if req.path == "/v1/complete" && req.body.contains("\"claim\"") {
                if let Some(tx) = seen_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = hold_rx.lock().unwrap().take() {
                    return Fault::Slow(rx);
                }
            }
            Fault::None
        });
        let ran = Seen::new();
        let ran_h = ran.clone();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(client.clone())
            .queue("q")
            .concurrency(1)
            .handle("work", move |v: u32, _| {
                let ran_h = ran_h.clone();
                async move {
                    ran_h.push(v.to_string());
                    Ok(v)
                }
            })
            .build()
            .unwrap();
        let run_task = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        seen_refill_rx.await.unwrap();
        let _ = stop_tx.send(());
        sleep(ms(30)).await;
        let _ = hold_tx.send(());
        run_task.await.unwrap();
        assert_eq!(ran.all(), vec!["1"]);
        assert_eq!(get(&client, &j1).await.job.state, JobState::Completed);
        let d2 = get(&client, &j2).await;
        assert!(matches!(d2.job.state, JobState::Waiting | JobState::Ready));
        assert_eq!(d2.job.attempt, 0, "refill job arriving after stop must be put back with attempt 0");
    }

    // 2. Lost refill answer repeats /v1/complete WITHOUT `claim`, and stopping completion sends no `claim`.
    {
        let network = Network::to(&server).await;
        let client = network.client();
        let j1 = client.enqueue(NewJob::new("q2").name("work").payload(&1u32)).await.unwrap().id;
        let _j2 = client.enqueue(NewJob::new("q2").name("work").payload(&2u32)).await.unwrap().id;
        let dropped_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let d_flag = dropped_once.clone();
        network.fault(move |req| {
            if req.path == "/v1/complete" && req.body.contains("\"claim\"") && !d_flag.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return Fault::Unanswered;
            }
            Fault::None
        });
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(client.clone())
            .queue("q2")
            .concurrency(1)
            .lease(ms(1_000))
            .handle("work", |v: u32, _| async move { Ok(v) })
            .build()
            .unwrap();
        let handle = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        assert_eq!(finished(&client, &j1).await.job.state, JobState::Completed);
        until("retry complete sent", async || network.count("/v1/complete") >= 2).await;
        let _ = stop_tx.send(());
        handle.await.unwrap();
        let completes: Vec<String> = network.sent().into_iter().filter(|s| s.path == "/v1/complete").map(|s| s.body).collect();
        assert!(completes.len() >= 2, "expected retry after lost complete");
        assert!(completes[0].contains("\"claim\""));
        assert!(!completes[1].contains("\"claim\""), "retry after lost refill answer must not send claim: {}", completes[1]);

        // Stopping while a handler finishes -> /v1/complete must NOT include `claim`.
        let net_stop = Network::to(&server).await;
        let c_stop = net_stop.client();
        let j3 = c_stop.enqueue(NewJob::new("q3").name("slow").payload(&3u32)).await.unwrap().id;
        let _j4 = c_stop.enqueue(NewJob::new("q3").name("slow").payload(&4u32)).await.unwrap().id;
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (finish_tx, finish_rx) = oneshot::channel::<()>();
        let started_tx = Arc::new(std::sync::Mutex::new(Some(started_tx)));
        let finish_rx = Arc::new(std::sync::Mutex::new(Some(finish_rx)));
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(c_stop.clone())
            .queue("q3")
            .concurrency(1)
            .handle("slow", move |v: u32, _| {
                let started_tx = started_tx.clone();
                let finish_rx = finish_rx.clone();
                async move {
                    if let Some(tx) = started_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = finish_rx.lock().unwrap().take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                    Ok(v)
                }
            })
            .build()
            .unwrap();
        let handle = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        started_rx.await.unwrap();
        let _ = stop_tx.send(());
        sleep(ms(30)).await;
        let _ = finish_tx.send(());
        handle.await.unwrap();
        assert_eq!(get(&c_stop, &j3).await.job.state, JobState::Completed);
        let stop_completes: Vec<String> = net_stop.sent().into_iter().filter(|s| s.path == "/v1/complete").map(|s| s.body).collect();
        assert_eq!(stop_completes.len(), 1);
        assert!(!stop_completes[0].contains("\"claim\""), "stopping completion must not include claim");
    }

    // 3. Refill lease counts from `asked_at`, not when the refill answer arrives.
    {
        let network = Network::to(&server).await;
        let client = network.client();
        let _j1 = client.enqueue(NewJob::new("q4").name("work").payload(&1u32)).await.unwrap().id;
        let _j2 = client.enqueue(NewJob::new("q4").name("work").payload(&2u32)).await.unwrap().id;
        let delayed_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let d_flag = delayed_once.clone();
        network.fault(move |req| {
            if req.path == "/v1/complete" && req.body.contains("\"claim\"") && !d_flag.swap(true, std::sync::atomic::Ordering::AcqRel) {
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    sleep(ms(700)).await;
                    let _ = tx.send(());
                });
                return Fault::Slow(rx);
            }
            if req.path.ends_with("/heartbeat") {
                return Fault::Lost;
            }
            Fault::None
        });
        let (lost_tx, lost_rx) = oneshot::channel::<Duration>();
        let lost_tx = Arc::new(std::sync::Mutex::new(Some(lost_tx)));
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(client.clone())
            .queue("q4")
            .concurrency(1)
            .lease(ms(2_000))
            .handle("work", move |v: u32, ctx| {
                let lost_tx = lost_tx.clone();
                async move {
                    if v == 1 {
                        return Ok(1u32);
                    }
                    let t0 = Instant::now();
                    let _ = ctx.cancelled().await;
                    if let Some(tx) = lost_tx.lock().unwrap().take() {
                        let _ = tx.send(t0.elapsed());
                    }
                    Ok(v)
                }
            })
            .build()
            .unwrap();
        let handle = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        let elapsed = tokio::time::timeout(Duration::from_secs(4), lost_rx).await.unwrap().unwrap();
        let _ = stop_tx.send(());
        handle.await.unwrap();
        assert!(elapsed < ms(1_600), "refill lease counted from answer instead of asked_at: {elapsed:?}");
    }

    // 4. Point L & P4: unreadable claimed job in /v1/complete `jobs` must not turn saved completions
    //    into job errors, and MUST report the malformed refill through `on_error`.
    {
        let network = Network::to(&server).await;
        let client = network.client();
        let j1 = client.enqueue(NewJob::new("q5").name("work").payload(&1u32)).await.unwrap().id;
        network.rewrite(
            |req, body| {
                if req.path == "/v1/complete" { r#"{"results":[{"ok":true}],"jobs":[{"not_a_job":true}]}"#.into() } else { body }
            },
        );
        let job_errs = Seen::new();
        let refill_errs = Seen::new();
        let job_errs_h = job_errs.clone();
        let refill_errs_h = refill_errs.clone();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(client.clone())
            .queue("q5")
            .concurrency(1)
            .on_error(move |e| {
                if e.job.is_some() {
                    job_errs_h.push(e.to_string());
                } else if matches!(e.kind, systole::WorkerErrorKind::Server(Error::UnexpectedResponse { .. })) {
                    refill_errs_h.push(e.to_string());
                }
            })
            .handle("work", |v: u32, _| async move { Ok(v) })
            .build()
            .unwrap();
        let handle = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        assert_eq!(finished(&client, &j1).await.job.state, JobState::Completed);
        until("refill error reported", async || !refill_errs.all().is_empty()).await;
        let _ = stop_tx.send(());
        handle.await.unwrap();
        assert!(job_errs.all().is_empty(), "malformed refill job turned saved completion into job error: {:?}", job_errs.all());
        assert!(!refill_errs.all().is_empty(), "malformed refill job was dropped silently instead of calling on_error");
    }

    // 5. Point P6: a refill answer with more jobs than completed must be refused and reported via on_error.
    {
        let network = Network::to(&server).await;
        let client = network.client();
        let j1 = client.enqueue(NewJob::new("q6").name("work").payload(&1u32)).await.unwrap().id;
        network.rewrite(|req, body| {
            if req.path == "/v1/complete" {
                r#"{"results":[{"ok":true}],"jobs":[{"id":"fake-a","lease":"fake-a.1","queue":"q6","name":"work","payload":2,"attempt":1,"max_attempts":5,"lease_until":9999999999999,"steps":[],"signals":[]},{"id":"fake-b","lease":"fake-b.1","queue":"q6","name":"work","payload":3,"attempt":1,"max_attempts":5,"lease_until":9999999999999,"steps":[],"signals":[]}]}"#.into()
            } else {
                body
            }
        });
        let ran = Seen::new();
        let ran_h = ran.clone();
        let refill_errs = Seen::new();
        let refill_errs_h = refill_errs.clone();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let worker = Worker::builder(client.clone())
            .queue("q6")
            .concurrency(1)
            .on_error(move |e| {
                if e.job.is_none() && matches!(e.kind, systole::WorkerErrorKind::Server(Error::UnexpectedResponse { .. })) {
                    refill_errs_h.push(e.to_string());
                }
            })
            .handle("work", move |v: u32, _| {
                let ran_h = ran_h.clone();
                async move {
                    ran_h.push(v.to_string());
                    Ok(v)
                }
            })
            .build()
            .unwrap();
        let handle = tokio::spawn(worker.run_until(async {
            let _ = stop_rx.await;
        }));
        assert_eq!(finished(&client, &j1).await.job.state, JobState::Completed);
        until("oversized refill error reported", async || !refill_errs.all().is_empty()).await;
        sleep(ms(50)).await;
        let _ = stop_tx.send(());
        handle.await.unwrap();
        assert_eq!(ran.all(), vec!["1"], "oversized refill jobs must not run");
        assert!(!refill_errs.all().is_empty(), "oversized refill must report via on_error");
    }
}

#[tokio::test]
async fn run_until_waits_for_open_next_even_with_zero_shutdown_timeouts() {
    // Point J: an open `/v1/next` must finish before `run_until` returns even when shutdown_timeout and stop_grace are zero.
    if older_than(4) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let (next_seen_tx, next_seen_rx) = oneshot::channel::<()>();
    let (next_release_tx, next_release_rx) = oneshot::channel::<()>();
    let next_seen_tx = Arc::new(std::sync::Mutex::new(Some(next_seen_tx)));
    let next_release_rx = Arc::new(std::sync::Mutex::new(Some(next_release_rx)));
    network.fault(move |req| {
        if req.path == "/v1/next" {
            if let Some(tx) = next_seen_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = next_release_rx.lock().unwrap().take() {
                return Fault::Slow(rx);
            }
        }
        Fault::None
    });
    let ran = Counter::default();
    let ran_h = ran.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let worker = Worker::builder(client.clone())
        .queue("zero-q")
        .concurrency(1)
        .shutdown_timeout(Duration::ZERO)
        .stop_grace(Duration::ZERO)
        .handle("work", move |v: u32, _| {
            let ran_h = ran_h.clone();
            async move {
                ran_h.add();
                Ok(v)
            }
        })
        .build()
        .unwrap();
    let run_task = tokio::spawn(worker.run_until(async {
        let _ = stop_rx.await;
    }));
    next_seen_rx.await.unwrap();
    // Enqueue a job so the held /v1/next has a job to return when released.
    let id = server.client().enqueue(NewJob::new("zero-q").name("work").payload(&7u32)).await.unwrap().id;
    let t0 = Instant::now();
    let _ = stop_tx.send(());
    tokio::spawn(async move {
        // Hold longer than DROP_TIME * 2 (2 s) so a missing `!waiting` guard returns early.
        sleep(ms(2_300)).await;
        let _ = next_release_tx.send(());
    });
    run_task.await.unwrap();
    assert!(t0.elapsed() >= ms(2_200), "run_until returned before open /v1/next finished: {:?}", t0.elapsed());
    assert_eq!(ran.get(), 0, "job from late /v1/next ran after stop");
    let detail = get(&server.client(), &id).await;
    assert!(matches!(detail.job.state, JobState::Waiting | JobState::Ready));
    assert_eq!(detail.job.attempt, 0);
}
