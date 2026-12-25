use std::time::{Duration, SystemTime, UNIX_EPOCH};

use systole::{Backoff, Client, Code, Error, JobFilter, JobState, NewJob, NewSchedule, QueueSettings};

use crate::harness::{Fault, Network, Server, TOKEN, answer, get, ms, older_than};

fn code<T: std::fmt::Debug>(outcome: Result<T, Error>) -> Code {
    outcome.unwrap_err().code().expect("a code from the server").clone()
}

#[tokio::test]
async fn a_job_keeps_what_it_was_enqueued_with() {
    let server = Server::start().await;
    let client = server.client();
    let run_at = UNIX_EPOCH + Duration::from_secs(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 60);
    let job = NewJob::new("mail")
        .name("welcome")
        .payload(&[("to", "ada é \"x\"")])
        .priority(7)
        .run_at(run_at)
        .max_attempts(2)
        .backoff(Backoff::fixed(ms(5)))
        .unique_key("ada");
    let added = client.enqueue(job).await.unwrap();
    assert!(!added.duplicate);

    let found = get(&client, &added.id).await;
    assert_eq!(found.payload.parse::<Vec<(String, String)>>().unwrap(), [("to".into(), "ada é \"x\"".into())]);
    let job = found.job;
    assert_eq!((job.queue.as_str(), job.name.as_str(), job.state, job.priority), ("mail", "welcome", JobState::Scheduled, 7));
    assert_eq!((job.run_at, job.max_attempts, job.backoff.base, job.unique_key.as_deref()), (run_at, 2, ms(5), Some("ada")));

    let again = client.enqueue(NewJob::new("mail").unique_key("ada")).await.unwrap();
    assert!(again.duplicate && again.id == added.id);
}

#[tokio::test]
async fn a_batch_is_all_or_nothing_and_lists_page_from_the_newest() {
    let server = Server::start().await;
    let client = server.client();
    let bad = NewJob::new("q").delay(ms(1)).run_at(SystemTime::now());
    assert_eq!(code(client.enqueue_many([NewJob::new("q"), bad]).await), Code::Invalid);

    let names = ["a", "b", "c"];
    let added = client.enqueue_many(names.map(|name| NewJob::new("q").name(name))).await.unwrap();
    let ids: Vec<_> = added.iter().map(|job| job.id.as_str()).collect();
    let list = async |filter: JobFilter| client.jobs(filter).await.unwrap().into_iter().map(|job| job.id).collect::<Vec<_>>();
    assert_eq!(list(JobFilter::new()).await, [ids[2], ids[1], ids[0]]);
    assert_eq!(list(JobFilter::new().queue("q").limit(1)).await, [ids[2]]);
    assert_eq!(list(JobFilter::new().queue("q").before(ids[2])).await, [ids[1], ids[0]]);
    assert_eq!(list(JobFilter::new().queue("q").name("b").state(JobState::Ready)).await, [ids[1]]);
}

#[tokio::test]
async fn cancel_retry_and_typed_errors() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(NewJob::new("q")).await.unwrap().id;
    assert_eq!(client.cancel(&id).await.unwrap(), JobState::Cancelled);
    assert_eq!(client.retry(&id).await.unwrap(), JobState::Ready);
    assert_eq!(code(client.retry(&id).await), Code::Conflict);
    assert_eq!(code(client.cancel("999999999").await), Code::NotFound);
    assert!(client.job("999999999").await.unwrap().is_none());
    assert!(matches!(client.enqueue(NewJob::new("")).await, Err(Error::InvalidInput(_))));
    assert!(matches!(client.signal(&id, "..", &()).await, Err(Error::InvalidInput(_))));
    let stranger = Client::builder().url(server.url()).token("wrong").build().unwrap();
    assert_eq!(code(stranger.queues().await), Code::Unauthorized);
}

#[tokio::test]
async fn a_lost_answer_repeats_an_enqueue_only_with_a_unique_key() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();

    network.fault_once("/v1/jobs", Fault::Unanswered);
    let error = client.enqueue(NewJob::new("q")).await.unwrap_err();
    assert!(matches!(error, Error::Network { sent: true, .. }) && error.outcome_unknown(), "{error:?}");
    assert_eq!(network.sent().len(), 1);

    network.forget();
    network.fault_once("/v1/jobs", Fault::Unanswered);
    assert!(client.enqueue(NewJob::new("q").unique_key("k")).await.unwrap().duplicate);
    assert_eq!(network.sent().len(), 2);
    assert_eq!(client.jobs(JobFilter::new()).await.unwrap().len(), 2);

    network.forget();
    network.fault_once("/v1/jobs/batch", Fault::Unanswered);
    let mixed = [NewJob::new("q").unique_key("l"), NewJob::new("q")];
    assert!(client.enqueue_many(mixed).await.unwrap_err().outcome_unknown());
    assert_eq!(network.sent().len(), 1);

    // Nor anything else that would do something twice.
    network.forget();
    network.fault(|_| Fault::Lost);
    assert!(client.cancel("1").await.is_err());
    assert!(client.retry("1").await.is_err());
    assert!(client.run_schedule("s").await.is_err());
    assert!(client.delete_schedule("s").await.is_err());
    assert!(client.run_job("1").await.is_err());
    assert!(client.settle("1", &()).await.is_err());
    assert!(client.cancel_by_key("q", "k").await.is_err());
    assert!(client.run_by_key("q", "k").await.is_err());
    assert_eq!(network.sent().len(), 8);
    network.fault_once("/signals/", Fault::Unanswered);
    let id = &client.jobs(JobFilter::new()).await.unwrap()[0].id;
    client.signal(id, "go", &1).await.unwrap();
    assert_eq!(network.count("/signals/"), 2);
}

#[tokio::test]
async fn only_the_servers_own_refusal_is_certain() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    for code in ["overloaded", "upstream_reset"] {
        network.forget();
        let proxy = answer("502 Bad Gateway", &format!(r#"{{"error":{{"code":"{code}"}}}}"#));
        network.fault_once("/v1/jobs", Fault::Replaced(proxy));
        let error = client.enqueue(NewJob::new("q")).await.unwrap_err();
        assert!(error.outcome_unknown(), "{error:?}");
        assert_eq!(network.sent().len(), 1, "{code}");
    }
    assert_eq!(client.jobs(JobFilter::new()).await.unwrap().len(), 2);

    network.forget();
    network.fault_once("/v1/jobs", Fault::Instead(answer("503 Busy", r#"{"error":{"code":"overloaded"}}"#)));
    client.enqueue(NewJob::new("q")).await.unwrap();
    assert_eq!(network.sent().len(), 2);
}

#[tokio::test]
async fn a_refusal_after_a_lost_answer_does_not_make_the_outcome_certain() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let then = |refusal: &'static str| {
        let mut tries = 0;
        network.fault(move |_| {
            tries += 1;
            if tries == 1 { Fault::Unanswered } else { Fault::Instead(refusal) }
        });
    };
    then(answer("401 Unauthorized", r#"{"error":{"code":"unauthorized","message":"expired"}}"#));
    let error = client.enqueue(NewJob::new("q").unique_key("k")).await.unwrap_err();
    assert!(error.outcome_unknown(), "{error:?}");
    let refusal = std::error::Error::source(&error).and_then(|source| source.downcast_ref::<Error>());
    assert_eq!(refusal.and_then(Error::code), Some(&Code::Unauthorized));
    assert_eq!(server.client().jobs(JobFilter::new()).await.unwrap().len(), 1);

    // A read has no outcome to be unsure of.
    then(answer("404 Not Found", r#"{"error":{"code":"not_found"}}"#));
    assert!(client.job("1").await.unwrap().is_none());
}

#[tokio::test]
async fn a_success_has_to_say_what_the_server_says() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    for body in ["<html>sign in</html>", "{}", r#"{"ok":false}"#, r#"{"jobs":[]}"#, r#"{"jobs":[{"id":"1","duplicate":false}]}"#] {
        network.fault(move |_| Fault::Instead(answer("200 OK", body)));
        let outcomes = [
            client.update_queue("q", QueueSettings::new().paused(true)).await,
            client.run_schedule("s").await,
            client.enqueue_many([NewJob::new("q"), NewJob::new("q")]).await.map(drop),
        ];
        assert!(outcomes.iter().all(|outcome| outcome.as_ref().is_err_and(Error::outcome_unknown)), "{body}: {outcomes:?}");
    }
}

#[tokio::test]
async fn an_enqueue_waits_for_a_server_that_is_not_there_yet() {
    let mut server = Server::start().await;
    let client = Client::builder().url(server.url()).token(TOKEN).retries(12).build().unwrap();
    server.kill().await;
    // No connection means that nothing happened, so no unique key is needed.
    let adding = tokio::spawn({
        let client = client.clone();
        async move { client.enqueue(NewJob::new("q")).await }
    });
    tokio::time::sleep(ms(300)).await;
    server.start_again().await;
    adding.await.unwrap().unwrap();
    assert_eq!(client.jobs(JobFilter::new()).await.unwrap().len(), 1);

    server.kill().await;
    let hasty = Client::builder().url(server.url()).token(TOKEN).retries(0).build().unwrap();
    let error = hasty.enqueue(NewJob::new("q")).await.unwrap_err();
    assert!(matches!(error, Error::Network { sent: false, .. }) && !error.outcome_unknown(), "{error:?}");
    // The query may be private.
    for asked in [hasty.job_by_key("q", "secret").await.map(drop), hasty.jobs(JobFilter::new().group("secret")).await.map(drop)] {
        let text = format!("{0} {0:?}", asked.unwrap_err());
        assert!(text.starts_with("GET /v1/jobs: ") && !text.contains("secret"), "{text}");
    }
}

#[tokio::test]
async fn queues_and_schedules() {
    let server = Server::start().await;
    let client = server.client();
    let settings =
        QueueSettings::new().paused(true).max_active(3).rate_limit(5, Duration::from_secs(1)).push("http://10.0.0.1/", "whsec_c2VjcmV0");
    client.update_queue("a b/c", settings).await.unwrap();
    client.update_queue("a b/c", QueueSettings::new().paused(false).no_push()).await.unwrap();
    let queue = client.queue("a b/c").await.unwrap();
    assert_eq!((queue.name.as_str(), queue.paused, queue.max_active, queue.push), ("a b/c", false, 3, None));
    let rate = queue.rate_limit.unwrap();
    assert_eq!((rate.limit, rate.per), (5, Duration::from_secs(1)));
    client.update_queue("a b/c", QueueSettings::new().no_rate_limit()).await.unwrap();
    assert!(client.queue("a b/c").await.unwrap().rate_limit.is_none());

    let report = || NewJob::new("q").name("report");
    client.put_schedule("weekdays", NewSchedule::cron("0 9 * * 1-5", report()).timezone("Asia/Kolkata")).await.unwrap();
    client.put_schedule("often", NewSchedule::every(Duration::from_secs(3_600), report().delay(ms(5))).paused(true)).await.unwrap();
    let schedules = client.schedules().await.unwrap();
    let weekdays = schedules.iter().find(|schedule| schedule.name == "weekdays").unwrap();
    assert_eq!((weekdays.cron.as_deref(), weekdays.every, weekdays.timezone.as_deref()), (Some("0 9 * * 1-5"), None, Some("Asia/Kolkata")));
    assert!(weekdays.next_at > SystemTime::now() && weekdays.last_at.is_none() && !weekdays.paused);
    let often = schedules.iter().find(|schedule| schedule.name == "often").unwrap();
    assert_eq!((often.every, often.paused), (Some(Duration::from_secs(3_600)), true));

    client.run_schedule("weekdays").await.unwrap();
    let jobs = client.jobs(JobFilter::new().queue("q")).await.unwrap();
    assert_eq!((jobs.len(), jobs[0].name.as_str(), jobs[0].schedule.as_deref()), (1, "report", Some("weekdays")));
    let queues = client.queues().await.unwrap();
    assert_eq!(queues.iter().find(|queue| queue.name == "q").unwrap().counts.ready, 1);
    client.delete_schedule("weekdays").await.unwrap();
    assert_eq!(code(client.run_schedule("weekdays").await), Code::NotFound);
}

/// Servers before 0.2 refuse groups, and leave them out of their answers.
#[tokio::test]
async fn groups() {
    let server = Server::start().await;
    let client = server.client();
    let in_group = || NewJob::new("q").group("customer / 42");
    let cap = QueueSettings::new().max_active_per_group(2);
    if older_than(2) {
        assert_eq!(code(client.enqueue(in_group()).await), Code::Invalid);
        assert_eq!(code(client.update_queue("q", cap).await), Code::Invalid);
        let id = client.enqueue(NewJob::new("q")).await.unwrap().id;
        assert_eq!(get(&client, &id).await.job.group, None);
        assert_eq!(client.queue("q").await.unwrap().max_active_per_group, 0);
        return;
    }
    let added = client.enqueue_many([in_group(), in_group(), NewJob::new("q"), NewJob::new("q").group("other")]).await.unwrap();
    assert_eq!(get(&client, &added[0].id).await.job.group.as_deref(), Some("customer / 42"));
    assert_eq!(get(&client, &added[2].id).await.job.group, None);
    let theirs = client.jobs(JobFilter::new().queue("q").group("customer / 42")).await.unwrap();
    assert_eq!(theirs.iter().map(|job| &job.id).collect::<Vec<_>>(), [&added[1].id, &added[0].id]);
    assert_eq!(code(client.jobs(JobFilter::new().group("customer / 42")).await), Code::Invalid);

    assert_eq!(client.queue("q").await.unwrap().max_active_per_group, 0);
    client.update_queue("q", cap).await.unwrap();
    assert_eq!(client.queue("q").await.unwrap().max_active_per_group, 2);

    client.put_schedule("s", NewSchedule::cron("@daily", NewJob::new("s").group("acme"))).await.unwrap();
    assert!(client.schedules().await.unwrap()[0].job.get().contains("\"group\":\"acme\""));
    client.run_schedule("s").await.unwrap();
    assert_eq!(client.jobs(JobFilter::new().queue("s")).await.unwrap()[0].group.as_deref(), Some("acme"));
}

#[tokio::test]
async fn answers_that_are_not_the_servers() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = Client::builder().url(format!("http://127.0.0.1:{}", network.port)).retries(1).timeout(ms(300)).build().unwrap();
    let cases = [
        (answer("502 Bad Gateway", "<html>"), 502, 2),
        (answer("200 OK", "<html>"), 200, 1),
        (answer("200 OK", "{}"), 200, 1),
        // Not followed: the token would go along.
        (answer("307 Moved\r\nlocation: /v1/queues", ""), 307, 1),
    ];
    for (answer, expected, tries) in cases {
        network.forget();
        network.fault(move |_| Fault::Instead(answer));
        let error = client.queues().await.unwrap_err();
        assert!(matches!(error, Error::UnexpectedResponse { status, .. } if status == expected), "{error:?}");
        assert_eq!(network.sent().len(), tries, "{expected}");
    }
    let new = answer("418 New", r#"{"error":{"code":"teapot","message":"short","x":1}}"#);
    network.fault(move |_| Fault::Instead(new));
    assert_eq!(code(client.queues().await), Code::Other("teapot".into()));

    let (_never, until) = tokio::sync::oneshot::channel();
    network.fault_once("/v1/jobs", Fault::Slow(until));
    let error = client.enqueue(NewJob::new("q")).await.unwrap_err();
    assert!(matches!(error, Error::Network { sent: true, .. }), "{error:?}");
}

#[tokio::test]
async fn a_finished_job_can_be_redacted() {
    let server = Server::start().await;
    let client = server.client();
    let header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    if older_than(3) {
        let added = client.enqueue(NewJob::new("q")).await.unwrap();
        assert_eq!(code(client.enqueue(NewJob::new("q").traceparent(header.to_owned())).await), Code::Invalid);
        assert_eq!(code(client.update_queue("q", QueueSettings::new().redact_after(Duration::ZERO)).await), Code::Invalid);
        assert_eq!(code(client.redact(&added.id).await), Code::NotFound);
        return;
    }
    let added = client.enqueue(NewJob::new("q").payload("private").traceparent(header.to_owned())).await.unwrap();
    assert_eq!(code(client.redact(&added.id).await), Code::Conflict);
    assert_eq!(code(client.enqueue(NewJob::new("q").traceparent("no".to_owned())).await), Code::Invalid);
    client.cancel(&added.id).await.unwrap();
    let before = get(&client, &added.id).await;
    assert_eq!((before.job.redacted, before.payload.get()), (false, r#""private""#));
    assert_eq!(client.redact(&added.id).await.unwrap(), JobState::Cancelled);
    assert_eq!(client.redact(&added.id).await.unwrap(), JobState::Cancelled);
    let after = get(&client, &added.id).await;
    assert_eq!((after.job.redacted, after.job.traceparent.as_deref(), after.payload.get()), (true, Some(header), "null"));
    assert_eq!(after.payload.parse::<Option<String>>().unwrap(), None);
    assert!(client.jobs(JobFilter::new()).await.unwrap()[0].redacted);
    assert_eq!(code(client.retry(&added.id).await), Code::Conflict);

    let settings =
        QueueSettings::new().keep_done(Duration::from_secs(60)).keep_failed(Duration::from_secs(120)).redact_after(Duration::ZERO);
    client.update_queue("q", settings).await.unwrap();
    let queue = client.queue("q").await.unwrap();
    assert_eq!((queue.keep_done, queue.keep_failed), (Some(Duration::from_secs(60)), Some(Duration::from_secs(120))));
    assert_eq!(queue.redact_after, Some(Duration::ZERO));
    client.update_queue("q", QueueSettings::new().keep_done(None).redact_after(None)).await.unwrap();
    let queue = client.queue("q").await.unwrap();
    assert_eq!((queue.keep_done, queue.keep_failed, queue.redact_after), (None, Some(Duration::from_secs(120)), None));
}

#[tokio::test]
async fn a_lost_answer_repeats_a_redact() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let added = client.enqueue(NewJob::new("q")).await.unwrap();
    client.cancel(&added.id).await.unwrap();
    network.fault_once("/redact", Fault::Unanswered);
    assert_eq!(client.redact(&added.id).await.unwrap(), JobState::Cancelled);
    assert_eq!(network.count("/redact"), 2);
}

#[tokio::test]
async fn concurrent_enqueues_share_requests_and_bad_ones_fail_alone() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    let mut tasks = Vec::new();
    for i in 0..32u32 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let job = if i == 17 { NewJob::new("q").delay(ms(1)).run_at(SystemTime::now()) } else { NewJob::new("q").payload(&i) };
            client.enqueue(job).await
        }));
    }
    let mut ok = 0usize;
    let mut bad = 0usize;
    for (i, task) in tasks.into_iter().enumerate() {
        let res = task.await.unwrap();
        if i == 17 {
            assert_eq!(code(res), Code::Invalid);
            bad += 1;
        } else {
            assert!(!res.unwrap().id.is_empty());
            ok += 1;
        }
    }
    assert_eq!((ok, bad), (31, 1));
    assert!(network.count("/v1/jobs/batch") >= 1);
    assert!(network.sent().len() < 16, "expected batching, got {} requests", network.sent().len());
}

#[tokio::test]
async fn concurrent_enqueues_isolate_forbidden_and_proxy_413_and_preserve_order_and_skip_dropped() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::sync::oneshot;

    // 1. Real server app token for queue "a" only: enqueue a, b, a concurrently -> both a jobs added, only b forbidden.
    let server = Server::start().await;
    if !older_than(3) {
        let mut stream = TcpStream::connect(("127.0.0.1", server.port)).await.unwrap();
        let req_body = r#"{"queues":["a"],"access":["enqueue","read"]}"#;
        let req = format!(
            "PUT /v1/tokens/only-a HTTP/1.1\r\nhost: 127.0.0.1:{}\r\nauthorization: Bearer {TOKEN}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{req_body}",
            server.port,
            req_body.len(),
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8(raw).unwrap();
        let (_, json_str) = text.split_once("\r\n\r\n").unwrap();
        let created: serde_json::Value = serde_json::from_str(json_str).unwrap();
        let app_token = created["token"].as_str().unwrap().to_string();

        let scoped = Client::builder().url(server.url()).token(&app_token).retries(0).build().unwrap();
        let (r1, r2, r3) = tokio::join!(
            scoped.enqueue(NewJob::new("a").payload(&"first")),
            scoped.enqueue(NewJob::new("b").payload(&"denied")),
            scoped.enqueue(NewJob::new("a").payload(&"third")),
        );
        let j1 = r1.unwrap();
        assert_eq!(code(r2), Code::Forbidden);
        let j3 = r3.unwrap();
        assert_eq!(get(&scoped, &j1.id).await.payload.parse::<String>().unwrap(), "first");
        assert_eq!(get(&scoped, &j3.id).await.payload.parse::<String>().unwrap(), "third");
    }

    // 2. Proxy HTTP 413 on /v1/jobs/batch splits until single /v1/jobs succeed.
    let network = Network::to(&server).await;
    network.fault(|req| {
        if req.path == "/v1/jobs/batch" { Fault::Instead(answer("413 Payload Too Large", "<html>too large</html>")) } else { Fault::None }
    });
    let client = Client::builder().url(format!("http://127.0.0.1:{}", network.port)).token(TOKEN).retries(0).build().unwrap();
    // Three concurrent callers: first uses the direct /v1/jobs fast path, the other two share a /v1/jobs/batch
    // that hits proxy 413 and splits until each /v1/jobs succeeds.
    let (a, b, c) = tokio::join!(
        client.enqueue(NewJob::new("q").payload(&10u32)),
        client.enqueue(NewJob::new("q").payload(&20u32)),
        client.enqueue(NewJob::new("q").payload(&30u32)),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    let c = c.unwrap();
    assert_eq!(get(&client, &a.id).await.payload.parse::<u32>().unwrap(), 10);
    assert_eq!(get(&client, &b.id).await.payload.parse::<u32>().unwrap(), 20);
    assert_eq!(get(&client, &c.id).await.payload.parse::<u32>().unwrap(), 30);
    assert!(network.count("/v1/jobs/batch") >= 1);

    // 3. Batch results map back to the exact caller in order (catches reversed batch results).
    let client = server.client();
    let mut handles = Vec::new();
    for i in 0..8u32 {
        let c = client.clone();
        handles.push(tokio::spawn(async move { (i, c.enqueue(NewJob::new("order-q").payload(&format!("item-{i}"))).await.unwrap()) }));
    }
    for h in handles {
        let (i, enq) = h.await.unwrap();
        let detail = get(&client, &enq.id).await;
        assert_eq!(detail.payload.parse::<String>().unwrap(), format!("item-{i}"));
    }

    // 4. Dropped callers waiting in the enqueue queue are never sent to the server.
    let net2 = Network::to(&server).await;
    let gates: std::sync::Arc<std::sync::Mutex<Vec<oneshot::Sender<()>>>> = Default::default();
    let gates_clone = gates.clone();
    net2.fault(move |req| {
        if req.path == "/v1/jobs" && req.body.contains("hold-slot") {
            let (tx, rx) = oneshot::channel();
            gates_clone.lock().unwrap().push(tx);
            Fault::Slow(rx)
        } else {
            Fault::None
        }
    });
    let c2 = Client::builder().url(format!("http://127.0.0.1:{}", net2.port)).token(TOKEN).retries(0).build().unwrap();
    // Fill all 4 in-flight batch slots one at a time.
    let mut holders = Vec::new();
    for i in 0..4u32 {
        let c = c2.clone();
        holders.push(tokio::spawn(async move { c.enqueue(NewJob::new("drop-q").payload(&format!("hold-slot-{i}"))).await }));
        // Wait until this request reaches the proxy so each occupies one of the 4 request slots.
        let target = i as usize + 1;
        for _ in 0..200 {
            if gates.lock().unwrap().len() >= target {
                break;
            }
            tokio::time::sleep(ms(5)).await;
        }
    }
    assert_eq!(gates.lock().unwrap().len(), 4);
    // Enqueue a 5th job while all 4 slots are busy, then drop its future before any slot frees.
    let c_drop = c2.clone();
    let mut dropped_task = tokio::spawn(async move { c_drop.enqueue(NewJob::new("drop-q").payload(&"never-send-me")).await });
    tokio::time::sleep(ms(25)).await;
    dropped_task.abort();
    let _ = (&mut dropped_task).await;
    // Release the 4 held slots and flush one sentinel enqueue so any queued dropped item would have been sent.
    for tx in gates.lock().unwrap().drain(..) {
        let _ = tx.send(());
    }
    for h in holders {
        h.await.unwrap().unwrap();
    }
    c2.enqueue(NewJob::new("drop-q").payload(&"sentinel")).await.unwrap();
    // Confirm the dropped job was never sent.
    assert!(!net2.sent().iter().any(|s| s.body.contains("never-send-me")), "dropped enqueue caller was sent to server");
}

#[test]
fn enqueue_recovers_after_runtime_drops_with_waiting_call() {
    // Point B: dropping a current-thread runtime while an enqueue is scheduled must not wedge the Client.
    let server_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let server = server_rt.block_on(Server::start());
    let client = server.client();

    {
        let rt1 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt1.block_on(async {
            let c = client.clone();
            tokio::spawn(async move {
                let _ = c.enqueue(NewJob::new("q").payload(&"abandoned")).await;
            });
            // Let the spawned enqueue register itself and spawn the scheduler task, then drop rt1.
            tokio::task::yield_now().await;
        });
        drop(rt1);
    }

    let rt2 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let res = rt2
        .block_on(async { tokio::time::timeout(Duration::from_secs(3), client.enqueue(NewJob::new("q").payload(&"recovered"))).await })
        .expect("second runtime enqueue hung after first runtime dropped")
        .expect("second runtime enqueue failed");
    assert!(!res.id.is_empty());
    drop(server);
}

#[test]
fn enqueue_cross_runtime_idle_and_drop_guards() {
    use tokio::sync::oneshot;
    // Covers #3 (dropped direct caller wakes queued caller), P3 (waiting caller on runtime B does not hang
    // when runtime A finishes a batch and sits idle between block_on calls), and P6 (RequestGuard releases
    // full slots when a runtime drops, and BatchGuard reports outcome_unknown=true when dropped mid-send).
    let server_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let server = server_rt.block_on(Server::start());

    // 0. #3 (direct fast path + dropped direct caller releases slot and wakes queued caller):
    {
        let net = server_rt.block_on(Network::to(&server));
        let gates: std::sync::Arc<std::sync::Mutex<Vec<oneshot::Sender<()>>>> = Default::default();
        let gates_c = gates.clone();
        net.fault(move |req| {
            if req.path == "/v1/jobs" && req.body.contains("direct-slot") {
                let (tx, rx) = oneshot::channel();
                gates_c.lock().unwrap().push(tx);
                Fault::Slow(rx)
            } else {
                Fault::None
            }
        });
        let client = Client::builder().url(format!("http://127.0.0.1:{}", net.port)).token(TOKEN).retries(0).build().unwrap();
        server_rt.block_on(async {
            // Single idle enqueue uses /v1/jobs directly.
            let single = client.enqueue(NewJob::new("d-q").payload(&"single-direct")).await.unwrap();
            assert!(!single.id.is_empty());
            assert_eq!(net.count("/v1/jobs/batch"), 0);

            // Fill all 4 slots (slot 0 is direct caller; slots 1..3 are spawned batch tasks).
            let mut holders = Vec::new();
            for i in 0..4u32 {
                let c = client.clone();
                holders.push(tokio::spawn(async move { c.enqueue(NewJob::new("d-q").payload(&format!("direct-slot-{i}"))).await }));
                let target = i as usize + 1;
                for _ in 0..200 {
                    if gates.lock().unwrap().len() >= target {
                        break;
                    }
                    tokio::time::sleep(ms(5)).await;
                }
            }
            assert_eq!(gates.lock().unwrap().len(), 4);
            // Queue caller 5 behind the 4 full slots, then drop caller 0 (the direct caller).
            let c5 = client.clone();
            let fifth = tokio::spawn(async move { c5.enqueue(NewJob::new("d-q").payload(&"woken-by-direct-drop")).await });
            tokio::time::sleep(ms(20)).await;
            holders[0].abort();
            let added = tokio::time::timeout(Duration::from_secs(3), fifth)
                .await
                .expect("queued caller hung after direct caller dropped")
                .unwrap()
                .expect("queued caller failed");
            assert!(!added.id.is_empty());
            for tx in gates.lock().unwrap().drain(..) {
                let _ = tx.send(());
            }
            for h in holders.into_iter().skip(1) {
                let _ = h.await;
            }
        });
    }

    // 1. P3: Runtime B does not hang when Runtime A finishes its batches and goes idle (NOT dropped).
    {
        let net = server_rt.block_on(Network::to(&server));
        let gates: std::sync::Arc<std::sync::Mutex<Vec<oneshot::Sender<()>>>> = Default::default();
        let gates_c = gates.clone();
        net.fault(move |req| {
            if req.path == "/v1/jobs" && req.body.contains("p3-slot") {
                let (tx, rx) = oneshot::channel();
                gates_c.lock().unwrap().push(tx);
                Fault::Slow(rx)
            } else {
                Fault::None
            }
        });
        let client = Client::builder().url(format!("http://127.0.0.1:{}", net.port)).token(TOKEN).retries(0).build().unwrap();
        let rt_a = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let rt_b = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

        // Start 4 requests on rt_a to fill all 4 request slots, while keeping rt_a polling in a background thread.
        let c_a = client.clone();
        let gates_a = gates.clone();
        let (a_filled_tx, a_filled_rx) = std::sync::mpsc::channel();
        let (a_release_tx, a_release_rx) = std::sync::mpsc::channel();
        let (a_idle_tx, a_idle_rx) = std::sync::mpsc::channel();
        let (a_done_tx, a_done_rx) = std::sync::mpsc::channel();
        let thread_a = std::thread::spawn(move || {
            rt_a.block_on(async {
                let mut holders = Vec::new();
                for i in 0..4u32 {
                    let c = c_a.clone();
                    holders.push(tokio::spawn(async move { c.enqueue(NewJob::new("p3-q").payload(&format!("p3-slot-{i}"))).await }));
                    let target = i as usize + 1;
                    for _ in 0..200 {
                        if gates_a.lock().unwrap().len() >= target {
                            break;
                        }
                        tokio::time::sleep(ms(5)).await;
                    }
                }
                assert_eq!(gates_a.lock().unwrap().len(), 4);
                a_filled_tx.send(()).unwrap();
                a_release_rx.recv().unwrap();
                for tx in gates_a.lock().unwrap().drain(..) {
                    let _ = tx.send(());
                }
                for h in holders {
                    h.await.unwrap().unwrap();
                }
            });
            // rt_a is now IDLE (not dropped!) between block_on calls.
            a_idle_tx.send(()).unwrap();
            a_done_rx.recv().unwrap();
            drop(rt_a);
        });

        a_filled_rx.recv().unwrap();
        // Queue a caller on rt_b while all 4 slots are busy on rt_a.
        let c_b = client.clone();
        let thread_b = std::thread::spawn(move || {
            rt_b.block_on(async {
                let fut = c_b.enqueue(NewJob::new("p3-q").payload(&"from-rt-b"));
                tokio::pin!(fut);
                // Poll once via select so the caller registers in state.queue before rt_a releases.
                let mut first = None;
                tokio::select! {
                    biased;
                    res = &mut fut => first = Some(res),
                    () = tokio::time::sleep(ms(40)) => {}
                }
                a_release_tx.send(()).unwrap();
                a_idle_rx.recv().unwrap();
                let res = match first {
                    Some(r) => r,
                    None => tokio::time::timeout(Duration::from_secs(3), fut).await.expect("rt_b caller hung while rt_a sat idle"),
                };
                res.expect("rt_b enqueue failed")
            })
        });
        let added = thread_b.join().unwrap();
        assert!(!added.id.is_empty());
        a_done_tx.send(()).unwrap();
        thread_a.join().unwrap();
    }

    // 2. P6 (RequestGuard): dropping a runtime holding all 4 in-flight spawned batch requests frees slots for rt2.
    {
        let net = server_rt.block_on(Network::to(&server));
        let direct_gate: std::sync::Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>> = Default::default();
        let gates: std::sync::Arc<std::sync::Mutex<Vec<oneshot::Sender<()>>>> = Default::default();
        let dg = direct_gate.clone();
        let gates_c = gates.clone();
        net.fault(move |req| {
            if req.path == "/v1/jobs" && req.body.contains("rg-direct") {
                let (tx, rx) = oneshot::channel();
                *dg.lock().unwrap() = Some(tx);
                Fault::Slow(rx)
            } else if req.path == "/v1/jobs" && req.body.contains("rg-slot") {
                let (tx, rx) = oneshot::channel();
                gates_c.lock().unwrap().push(tx);
                Fault::Slow(rx)
            } else {
                Fault::None
            }
        });
        let client = Client::builder().url(format!("http://127.0.0.1:{}", net.port)).token(TOKEN).retries(0).build().unwrap();
        let rt1 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt1.block_on(async {
            // Hold 1 direct slot so the next 3 callers take spawned RequestGuard slots.
            let c0 = client.clone();
            let direct_task = tokio::spawn(async move { c0.enqueue(NewJob::new("rg-q").payload(&"rg-direct")).await });
            for _ in 0..200 {
                if direct_gate.lock().unwrap().is_some() {
                    break;
                }
                tokio::time::sleep(ms(5)).await;
            }
            assert!(direct_gate.lock().unwrap().is_some());
            for i in 0..3u32 {
                let c = client.clone();
                tokio::spawn(async move {
                    let _ = c.enqueue(NewJob::new("rg-q").payload(&format!("rg-slot-{i}"))).await;
                });
                let target = i as usize + 1;
                for _ in 0..200 {
                    if gates.lock().unwrap().len() >= target {
                        break;
                    }
                    tokio::time::sleep(ms(5)).await;
                }
            }
            assert_eq!(gates.lock().unwrap().len(), 3);
            // Finish the direct caller, then take the 4th slot with another spawned RequestGuard task.
            direct_gate.lock().unwrap().take().unwrap().send(()).unwrap();
            direct_task.await.unwrap().unwrap();
            let c4 = client.clone();
            tokio::spawn(async move {
                let _ = c4.enqueue(NewJob::new("rg-q").payload(&"rg-slot-3")).await;
            });
            for _ in 0..200 {
                if gates.lock().unwrap().len() >= 4 {
                    break;
                }
                tokio::time::sleep(ms(5)).await;
            }
            assert_eq!(gates.lock().unwrap().len(), 4);
        });
        // Drop rt1 while all 4 request slots are held strictly by spawned send_batch RequestGuards.
        drop(rt1);
        gates.lock().unwrap().clear();

        let rt2 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let res = rt2
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(2), client.enqueue(NewJob::new("rg-q").payload(&"after-rg-drop"))).await
            })
            .expect("RequestGuard did not release request slots after rt1 dropped")
            .expect("enqueue after rt1 drop failed");
        assert!(!res.id.is_empty());
    }

    // 3. P6 (BatchGuard sent=true): dropping a runtime mid-batch answers a foreign caller with outcome_unknown=true.
    {
        let net = server_rt.block_on(Network::to(&server));
        let slot_gates: std::sync::Arc<std::sync::Mutex<Vec<oneshot::Sender<()>>>> = Default::default();
        let batch_gate: std::sync::Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>> = Default::default();
        let batch_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sg = slot_gates.clone();
        let bg = batch_gate.clone();
        let bs = batch_seen.clone();
        net.fault(move |req| {
            if req.path == "/v1/jobs" && req.body.contains("bg-slot") {
                let (tx, rx) = oneshot::channel();
                sg.lock().unwrap().push(tx);
                Fault::Slow(rx)
            } else if req.path == "/v1/jobs/batch" && req.body.contains("foreign-in-batch") {
                let (tx, rx) = oneshot::channel();
                *bg.lock().unwrap() = Some(tx);
                bs.store(true, std::sync::atomic::Ordering::Release);
                Fault::Slow(rx)
            } else {
                Fault::None
            }
        });
        let client = Client::builder().url(format!("http://127.0.0.1:{}", net.port)).token(TOKEN).retries(0).build().unwrap();
        let rt1 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let rt2 = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

        // Fill all 4 slots on rt1.
        rt1.block_on(async {
            for i in 0..4u32 {
                let c = client.clone();
                tokio::spawn(async move {
                    let _ = c.enqueue(NewJob::new("bg-q").payload(&format!("bg-slot-{i}"))).await;
                });
                let target = i as usize + 1;
                for _ in 0..200 {
                    if slot_gates.lock().unwrap().len() >= target {
                        break;
                    }
                    tokio::time::sleep(ms(5)).await;
                }
            }
            assert_eq!(slot_gates.lock().unwrap().len(), 4);
        });

        // Push foreign caller into state.queue on rt2 without polling further, then stop polling rt2.
        let mut foreign_fut = Box::pin(client.enqueue(NewJob::new("bg-q").payload(&"foreign-in-batch")));
        rt2.block_on(async {
            tokio::select! {
                biased;
                _ = &mut foreign_fut => panic!("foreign caller should wait while all 4 slots are busy"),
                () = tokio::time::sleep(ms(20)) => {}
            }
        });

        // On rt1, enqueue a companion caller and free one slot so rt1's spawned send_batch picks up both.
        rt1.block_on(async {
            let c = client.clone();
            tokio::spawn(async move {
                let _ = c.enqueue(NewJob::new("bg-q").payload(&"companion-a")).await;
            });
            tokio::task::yield_now().await;
            if let Some(tx) = slot_gates.lock().unwrap().pop() {
                let _ = tx.send(());
            }
            for _ in 0..200 {
                if batch_seen.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(ms(5)).await;
            }
            assert!(batch_seen.load(std::sync::atomic::Ordering::Acquire), "batch with foreign caller was not sent");
        });

        // Drop rt1 while /v1/jobs/batch is in flight -> BatchGuard must answer foreign caller with outcome_unknown=true.
        drop(rt1);
        let err = rt2
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), foreign_fut).await })
            .expect("foreign caller did not receive BatchGuard reply")
            .expect_err("foreign caller should get an error when rt1 drops mid-batch");
        assert!(err.outcome_unknown(), "BatchGuard dropped mid-send must report outcome_unknown=true, got: {err:?}");
    }

    drop(server);
}
