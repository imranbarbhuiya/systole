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
