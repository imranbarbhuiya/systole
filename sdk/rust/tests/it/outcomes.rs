//! Held and blocked jobs, unique keys, and handlers that don't know what happened. All but the first
//! test need server 0.3.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use systole::{
    AwaitedJob, Backoff, Client, Code, Context, Error, JobError, JobFilter, JobResult, JobState, NewJob, NewSchedule, OnDuplicate, OnLost,
    StopReason, When,
};
use tokio::sync::Notify;
use tokio::time::sleep;

use crate::harness::{Counter, Fault, Network, Seen, Sent, Server, answer, finished, get, ms, older_than, until, work};

fn job(name: &str) -> NewJob {
    NewJob::new("q").name(name)
}

fn fast() -> Backoff {
    Backoff::fixed(ms(1))
}

fn code<T: std::fmt::Debug>(outcome: Result<T, Error>) -> Code {
    outcome.unwrap_err().code().expect("a code from the server").clone()
}

fn awaited(jobs: &Option<Vec<AwaitedJob>>) -> Vec<(&str, Option<JobState>, bool)> {
    jobs.iter().flatten().map(|other| (other.id.as_str(), other.state, other.waiting)).collect()
}

async fn in_state(client: &Client, id: &str, state: JobState) {
    until(&format!("job {id} is {state}"), async || client.job(id).await.ok().flatten().is_some_and(|found| found.job.state == state))
        .await;
}

fn without_on_lost(body: &str) -> String {
    body.replace(r#","on_lost":"hold""#, "").replace(r#","on_lost":"retry""#, "")
}

fn lease_lost() -> Fault {
    Fault::Instead(answer("409 Conflict", r#"{"error":{"code":"lease_lost","message":"over"}}"#))
}

/// Loses what a worker says about its jobs.
fn about_jobs(sent: &Sent) -> Fault {
    if sent.path.contains("/jobs/") || sent.path == "/v1/complete" { Fault::Lost } else { Fault::None }
}

#[tokio::test]
async fn older_servers_refuse_the_options_and_fail_what_they_cannot_hold() {
    if !older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    let added = client.enqueue_many([job("good"), job("unsure").backoff(fast())]).await.unwrap();
    assert!(!added[0].replaced);
    let runs = Counter::default();
    let _working = work(&client, |worker| {
        let runs = runs.clone();
        worker.handle("good", |(): (), ctx: Context| async move { Ok(ctx.info().after.is_none() && ctx.info().on_lost.is_none()) }).handle(
            "unsure",
            move |(): (), _| {
                runs.add();
                async { Err::<(), _>(JobError::outcome_unknown("no answer")) }
            },
        )
    });
    assert_eq!(finished(&client, &added[0].id).await.result.get(), "true");
    // It can't hold the job, but the job doesn't run again by itself either.
    let found = finished(&client, &added[1].id).await;
    assert_eq!((found.job.state, found.job.on_lost, found.after, runs.get()), (JobState::Failed, None, None, 1));
    let error = found.job.error.unwrap();
    assert!(error.starts_with("no answer") && error.contains("can't hold jobs"), "{error}");
    let counts = client.queue("q").await.unwrap().counts;
    assert_eq!((counts.completed, counts.held, counts.blocked), (1, 0, 0));
    assert_eq!(client.jobs(JobFilter::new()).await.unwrap().len(), 2);

    assert_eq!(code(client.enqueue(job("a").on_lost(OnLost::Hold)).await), Code::Invalid);
    assert_eq!(code(client.enqueue(job("a").unique_key("k").on_duplicate(OnDuplicate::Replace)).await), Code::Invalid);
    assert_eq!(code(client.enqueue(job("a").after([&added[0].id], When::Finished)).await), Code::Invalid);
    assert_eq!(code(client.enqueue_many_then([job("a")], job("b"), When::Completed).await), Code::Invalid);
    assert_eq!(code(client.job_by_key("q", "k").await), Code::Invalid);
}

#[tokio::test]
async fn options_reach_the_server_and_come_back() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    let first = client.enqueue(job("first")).await.unwrap().id;
    let second = client.enqueue_many([job("second").on_lost(OnLost::Hold).after([&first], When::Finished)]).await.unwrap().remove(0).id;
    let found = get(&client, &second).await;
    assert_eq!((found.job.state, found.job.on_lost), (JobState::Blocked, Some(OnLost::Hold)));
    assert_eq!(awaited(&found.after), [(first.as_str(), Some(JobState::Ready), true)]);
    assert_eq!(client.jobs(JobFilter::new().state(JobState::Blocked)).await.unwrap().len(), 1);
    assert_eq!(client.queue("q").await.unwrap().counts.blocked, 1);
    assert_eq!(code(client.enqueue(job("a").after([&first], When::Completed).delay(ms(1))).await), Code::Invalid);

    for refused in [
        client.enqueue(job("a").on_lost(OnLost::Unknown)).await.unwrap_err(),
        client.enqueue_many([job("a").on_lost(OnLost::Unknown)]).await.unwrap_err(),
        client.put_schedule("a", NewSchedule::cron("@daily", job("a").on_lost(OnLost::Unknown))).await.unwrap_err(),
    ] {
        assert!(matches!(refused, Error::InvalidInput(_)), "{refused:?}");
    }

    let digest = |n: u32| job("digest").payload(&n).unique_key("k").delay(Duration::from_secs(60));
    let added = client.enqueue(digest(1)).await.unwrap();
    let replaced = client.enqueue(digest(2).on_duplicate(OnDuplicate::Replace)).await.unwrap();
    assert_eq!((replaced.id.as_str(), replaced.duplicate, replaced.replaced), (added.id.as_str(), true, true));
    assert!(!client.enqueue(digest(3).on_duplicate(OnDuplicate::Keep)).await.unwrap().replaced);
    let found = get(&client, &added.id).await;
    assert_eq!((found.payload.get(), found.job.on_lost, found.after), ("2", Some(OnLost::Retry), None));

    client.put_schedule("s", NewSchedule::cron("@daily", job("s").on_lost(OnLost::Hold))).await.unwrap();
    client.run_schedule("s").await.unwrap();
    assert_eq!(client.jobs(JobFilter::new().name("s")).await.unwrap()[0].on_lost, Some(OnLost::Hold));
}

#[tokio::test]
async fn a_job_is_found_run_and_cancelled_by_its_key() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    assert!(client.job_by_key("q", "k & 1").await.unwrap().is_none());
    let id = client.enqueue(job("a").unique_key("k & 1").delay(Duration::from_secs(60))).await.unwrap().id;
    let found = client.job_by_key("q", "k & 1").await.unwrap().unwrap();
    assert_eq!((found.id.as_str(), found.state), (id.as_str(), JobState::Scheduled));
    assert_eq!(client.run_by_key("q", "k & 1").await.unwrap(), JobState::Ready);
    assert_eq!(client.run_job(&id).await.unwrap(), JobState::Ready);
    assert_eq!(client.cancel_by_key("q", "k & 1").await.unwrap(), JobState::Cancelled);
    for dots in [".", ".."] {
        let id = client.enqueue(job("a").unique_key(dots).delay(Duration::from_secs(60))).await.unwrap().id;
        assert_eq!(client.job_by_key("q", dots).await.unwrap().unwrap().id, id);
        assert_eq!(client.cancel_by_key("q", dots).await.unwrap(), JobState::Cancelled);
    }
    assert_eq!(code(client.run_by_key("q", "k & 1").await), Code::NotFound);
    assert_eq!(code(client.settle(&id, &()).await), Code::Conflict);
}

#[tokio::test]
async fn a_job_runs_after_a_batch_and_sees_how_that_ended() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    let pages = (0..2).map(|page| job("page").payload(&page).max_attempts(1));
    let added = client.enqueue_many_then(pages, job("bind"), When::Finished).await.unwrap();
    assert_eq!((added.jobs.len(), get(&client, &added.then.id).await.job.state), (2, JobState::Blocked));
    let alone = client.enqueue_many_then([], job("page").payload(&0), When::Completed).await.unwrap();
    let seen = Seen::new();
    let _working = work(&client, |worker| {
        let seen = seen.clone();
        worker
            .handle("page", |page: u32, ctx: Context| async move {
                assert!(ctx.info().after.is_none());
                if page == 0 { Ok(()) } else { Err(JobError::fatal("torn")) }
            })
            .handle("bind", move |(): (), ctx: Context| {
                seen.push(ctx.info().after.clone());
                async { Ok(()) }
            })
    });
    assert_eq!(finished(&client, &added.then.id).await.job.state, JobState::Completed);
    assert_eq!((alone.jobs.len(), finished(&client, &alone.then.id).await.job.state), (0, JobState::Completed));
    let ended = [(added.jobs[0].id.as_str(), Some(JobState::Completed), false), (added.jobs[1].id.as_str(), Some(JobState::Failed), false)];
    assert_eq!(awaited(&seen.all()[0]), ended);
}

#[tokio::test]
async fn a_batch_with_a_job_after_it_is_repeated_only_if_all_have_keys() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    network.fault_once("/batch", Fault::Unanswered);
    let error = client.enqueue_many_then([job("a").unique_key("a")], job("b"), When::Completed).await.unwrap_err();
    assert!(error.outcome_unknown() && network.count("/batch") == 1, "{error:?}");
    network.fault_once("/batch", Fault::Unanswered);
    let added = client.enqueue_many_then([job("a").unique_key("c")], job("b").unique_key("d"), When::Completed).await.unwrap();
    assert!(added.jobs[0].duplicate && added.then.duplicate);
    assert_eq!(server.client().jobs(JobFilter::new()).await.unwrap().len(), 4);
}

/// One bad job of a list used to make all of it unreadable in other clients.
#[tokio::test]
async fn states_of_a_newer_server_are_unknown() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = network.client();
    client.enqueue_many([job("a"), job("b").delay(Duration::from_secs(60))]).await.unwrap();
    network.rewrite(|_, body| body.replace(r#""ready""#, r#""paused""#));
    let states: Vec<_> = client.jobs(JobFilter::new()).await.unwrap().into_iter().map(|job| job.state).collect();
    assert_eq!(states, [JobState::Scheduled, JobState::Unknown]);
}

#[tokio::test]
async fn a_handler_that_does_not_know_holds_its_job() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let added = client.enqueue_many(["unsure", "step", "decided"].map(|name| job(name).backoff(fast()))).await.unwrap();
    let beating = Gate::default();
    let beat = beating.clone();
    let mut answers_to_lose = 1;
    network.fault(move |sent| {
        if sent.path.ends_with("/heartbeat") && !sent.body.contains("progress") {
            beat.0.notify_one();
            return Fault::Late(ms(150)); // If it came after the hold, the job would be active again.
        }
        if sent.body.contains("cut off") && answers_to_lose > 0 {
            answers_to_lose -= 1;
            return Fault::Unanswered;
        }
        Fault::None
    });
    let runs = Counter::default();
    let working = work(&network.client(), |worker| {
        let (first, second, third) = (runs.clone(), runs.clone(), runs.clone());
        worker
            .lease(ms(1_000))
            .handle("unsure", move |(): (), ctx: Context| {
                first.add();
                let beating = beating.clone();
                async move {
                    // What a handler leaves behind may not bring the job back either.
                    tokio::spawn(async move { while ctx.progress(50).await.is_ok() {} });
                    beating.0.notified().await;
                    Err::<(), _>(JobError::outcome_unknown("the bank did not answer"))
                }
            })
            .handle("step", move |(): (), ctx: Context| {
                second.add();
                async move { ctx.step("pay", async { Err::<(), _>(JobError::outcome_unknown(std::io::Error::other("cut off"))) }).await }
            })
            .handle("decided", move |(): (), _| {
                third.add();
                async { Err::<(), _>(JobError::fatal("the bank said no")) }
            })
    });
    let ids: Vec<_> = added.iter().map(|added| added.id.as_str()).collect();
    in_state(&client, ids[0], JobState::Held).await;
    in_state(&client, ids[1], JobState::Held).await;
    in_state(&client, ids[2], JobState::Failed).await;
    sleep(ms(1_800)).await; // Longer than a lease, and than its end takes to be noticed.
    for (id, error) in [(ids[0], "the bank did not answer"), (ids[1], "cut off")] {
        let found = get(&client, id).await;
        assert_eq!((found.job.state, found.job.error.as_deref(), found.attempts.len()), (JobState::Held, Some(error), 1));
    }
    assert_eq!((runs.get(), client.queue("q").await.unwrap().counts.held), (3, 2));
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!(reports.kinds(), ["failed"; 3]);

    assert_eq!(client.settle(ids[0], "transfer-7").await.unwrap(), JobState::Completed);
    assert_eq!(get(&client, ids[0]).await.result.get(), "\"transfer-7\"");
    assert_eq!(client.retry(ids[1]).await.unwrap(), JobState::Ready);
}

#[tokio::test]
async fn not_knowing_still_holds_the_job_after_the_lease() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("job").backoff(fast())).await.unwrap().id;
    // The server renews the lease, but we never learn of it.
    network.fault(|sent| if sent.path.ends_with("/heartbeat") { Fault::Unanswered } else { Fault::None });
    let working = work(&network.client(), |worker| {
        worker.lease(ms(1_000)).handle("job", |(): (), ctx: Context| async move {
            let reason = ctx.cancelled().await;
            Err::<(), _>(JobError::outcome_unknown(reason))
        })
    });
    in_state(&client, &id, JobState::Held).await;
    assert_eq!(get(&client, &id).await.job.error.as_deref(), Some("the lease ended before the job did"));
    until("it is reported", async || working.reports.kinds() == ["failed"]).await;
}

async fn no_answer(_: (), _: Context) -> JobResult {
    Err(JobError::outcome_unknown("no answer"))
}

#[tokio::test]
async fn a_refused_repeat_of_a_hold_means_that_the_first_one_worked() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let answers = Seen::new();
    let heard = answers.clone();
    network.fault_once("/fail", Fault::Unanswered);
    network.rewrite(move |sent, body| {
        if sent.path.ends_with("/fail") {
            heard.push(body.contains("lease_lost"));
        }
        body
    });
    let id = client.enqueue(job("job")).await.unwrap().id;
    let working = work(&network.client(), |worker| worker.handle("job", no_answer));
    until("it is repeated", async || answers.all() == [false, true]).await;
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!((get(&client, &id).await.job.state, reports.kinds()), (JobState::Held, vec!["failed"]));
}

#[tokio::test]
async fn a_hold_waits_for_everything_that_uses_the_lease() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let ids: Vec<_> = client.enqueue_many(["beats", "saves"].map(job)).await.unwrap().into_iter().map(|added| added.id).collect();
    let uses_lease = |sent: &Sent| sent.path.ends_with("/heartbeat") || sent.path.contains("/steps/");
    let (out, at_hold, beating, saving) = (Arc::new(Mutex::new(0)), Seen::new(), Gate::default(), Gate::default());
    let (sent_out, holds, beat, save) = (Arc::clone(&out), at_hold.clone(), beating.clone(), saving.clone());
    let beats = format!("/v1/jobs/{}/", ids[0]);
    network.fault(move |sent| {
        if sent.path.ends_with("/fail") {
            holds.push(*sent_out.lock().unwrap());
        }
        if !uses_lease(sent) {
            return Fault::None;
        }
        *sent_out.lock().unwrap() += 1;
        if sent.path.starts_with(&beats) { &beat } else { &save }.0.notify_one();
        Fault::Late(ms(150))
    });
    network.rewrite(move |sent, body| {
        *out.lock().unwrap() -= i32::from(uses_lease(sent));
        body
    });
    // One after the other, so that all that is out belongs to the job that is held.
    let working = work(&network.client(), |worker| {
        worker
            // A heartbeat may take a third of this. After that the client counts it as gone.
            .lease(ms(3_000))
            .concurrency(1)
            .handle("beats", move |(): (), ctx| {
                let beating = beating.clone();
                async move {
                    beating.0.notified().await;
                    no_answer((), ctx).await
                }
            })
            .handle("saves", move |(): (), ctx: Context| {
                let saving = saving.clone();
                async move {
                    let left = ctx.clone();
                    tokio::spawn(async move { left.step("left behind", async { Ok(7) }).await.map(drop) });
                    saving.0.notified().await;
                    no_answer((), ctx).await
                }
            })
    });
    for id in &ids {
        in_state(&client, id, JobState::Held).await;
    }
    working.stop().await;
    assert_eq!(at_hold.all(), [0, 0]);
    assert_eq!(get(&client, &ids[1]).await.steps[0].result.get(), "7");
}

#[tokio::test]
async fn a_hold_that_is_on_its_way_when_the_lease_ends_still_counts() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    network.fault(|sent| match &sent.path {
        path if path.ends_with("/heartbeat") => Fault::Unanswered, // The server does extend the lease.
        // Arrives after the lease, and well before the request gives up at 1,500 ms.
        path if path.ends_with("/fail") => Fault::Late(ms(1_000)),
        _ => Fault::None,
    });
    let id = client.enqueue(job("job")).await.unwrap().id;
    let working = work(&network.client(), |worker| {
        worker.lease(ms(3_000)).handle("job", |(): (), ctx: Context| async move {
            sleep(ms(2_200)).await;
            assert!(ctx.stop_reason().is_none());
            no_answer((), ctx).await
        })
    });
    in_state(&client, &id, JobState::Held).await;
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!((get(&client, &id).await.job.error.as_deref(), reports.kinds()), (Some("no answer"), vec!["failed"]));
}

#[tokio::test]
async fn a_handler_that_does_not_know_is_heard_even_if_its_job_is_gone() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let added = client.enqueue_many(["cancelled", "lost", "quiet"].map(|how| job("job").payload(how))).await.unwrap();
    let beat = format!("/v1/jobs/{}/heartbeat", added[1].id);
    network.fault(move |sent| if sent.path == beat { lease_lost() } else { Fault::None });
    let started = Counter::default();
    let working = work(&network.client(), |worker| {
        let began = started.clone();
        worker.lease(ms(1_000)).handle("job", move |how: String, ctx: Context| {
            began.add();
            async move {
                let reason = ctx.cancelled().await;
                Err::<(), _>(if how == "quiet" { reason.into() } else { JobError::outcome_unknown(reason) })
            }
        })
    });
    until("all run", async || started.get() == 3).await;
    for added in [&added[0], &added[2]] {
        client.cancel(&added.id).await.unwrap();
    }
    until("they are heard", async || working.reports.kinds().len() >= 3).await;
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!(
        added.iter().map(|added| reports.about(&added.id)).collect::<Vec<_>>(),
        [vec!["failed"], vec!["failed", "lease lost"], vec![]]
    );
}

#[tokio::test]
async fn a_handler_does_not_start_before_its_lease_is_sure() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let client = server.client();
    for stops in [false, true] {
        let network = Network::to(&server).await;
        // The first one has no handler, and hearing of that blocks the thread for longer than the lease.
        let jobs = [job("nobody").max_attempts(1), job("pay").on_lost(OnLost::Hold), job("plain").backoff(fast())];
        let added = client.enqueue_many(jobs).await.unwrap();
        let (pay, plain) = (added[1].id.clone(), added[2].id.clone());
        let beat = format!("/v1/jobs/{pay}/heartbeat");
        let lost = beat.clone();
        network.fault(move |sent| if stops && sent.path == lost { Fault::Lost } else { Fault::None });
        let attempts = Seen::new();
        let working = work(&network.client(), |worker| {
            let (one, two, blocked) = (attempts.clone(), attempts.clone(), Counter::default());
            worker
                .lease(ms(1_000))
                .shutdown_timeout(ms(10))
                .on_error(move |_| {
                    if blocked.add() == 1 {
                        std::thread::sleep(ms(1_100));
                    }
                })
                .handle("pay", move |(): (), ctx: Context| {
                    one.push(("pay", ctx.attempt() > 1));
                    async { Ok(()) }
                })
                .handle("plain", move |(): (), ctx: Context| {
                    two.push(("plain", ctx.attempt() > 1));
                    async { Ok(()) }
                })
        });
        if stops {
            until("it asks for the lease", async || network.count(&beat) > 0).await;
            working.stop().await;
            // It never started, so nothing speaks against another worker.
            in_state(&client, &pay, JobState::Ready).await;
            assert_eq!(get(&client, &pay).await.job.attempt, 0);
            assert!(!attempts.all().iter().any(|(name, _)| *name == "pay"));
        } else {
            for id in [&pay, &plain] {
                assert_eq!(finished(&client, id).await.job.state, JobState::Completed);
            }
            let mut seen = attempts.all();
            seen.sort_unstable();
            assert_eq!(seen, [("pay", false), ("plain", true)]);
            assert!(network.count(&beat) > 0);
        }
    }
}

#[tokio::test]
async fn a_proxys_size_limit_fails_only_what_is_too_large() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault(|sent| match sent.path.as_str() {
        "/v1/complete" if sent.body.len() > 1_000 => Fault::Instead(answer("413 Payload Too Large", "<h1>413</h1>")),
        _ => Fault::None,
    });
    let client = server.client();
    let added = client.enqueue_many([2_000, 1].map(|size| job("job").payload(&size).backoff(fast()))).await.unwrap();
    let runs = Counter::default();
    let _working = work(&network.client(), |worker| {
        let runs = runs.clone();
        worker.handle("job", move |size: usize, _| {
            runs.add();
            async move { Ok("x".repeat(size)) }
        })
    });
    let large = finished(&client, &added[0].id).await.job;
    assert!(large.error.as_deref().unwrap().starts_with("the result can't be saved"), "{:?}", large.error);
    assert_eq!((large.state, finished(&client, &added[1].id).await.job.state), (JobState::Failed, JobState::Completed));
    assert_eq!(runs.get(), 2);
}

#[tokio::test]
async fn a_shutdown_holds_only_what_must_not_run_twice() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let jobs =
        [("pay", "told"), ("pay", "deaf"), ("plain", "told"), ("plain", "deaf"), ("plain", "asks"), ("pay", "own"), ("pay", "final")];
    let added = client
        .enqueue_many(jobs.map(|(name, how)| job(name).payload(how).on_lost(if name == "pay" { OnLost::Hold } else { OnLost::Retry })))
        .await
        .unwrap();
    let started = Counter::default();
    async fn handle(how: String, ctx: Context) -> JobResult {
        if how == "deaf" {
            sleep(ms(60_000)).await;
        }
        let reason = ctx.cancelled().await;
        Err(match how.as_str() {
            "asks" => JobError::outcome_unknown(reason),
            "own" => JobError::from("the request was aborted").retry_in(ms(1)),
            "final" => JobError::fatal("the bank said no"),
            _ => reason.into(),
        })
    }
    let working = work(&network.client(), |worker| {
        let (one, two) = (started.clone(), started.clone());
        let worker = worker.shutdown_timeout(ms(50)).stop_grace(ms(200));
        worker
            .handle("pay", move |how, ctx| {
                one.add();
                handle(how, ctx)
            })
            .handle("plain", move |how, ctx| {
                two.add();
                handle(how, ctx)
            })
    });
    until("all run", async || started.get() == 7).await;
    working.stop().await;
    let mut states = Vec::new();
    for added in &added {
        // Given back for a moment first, which looks like a wait.
        until("it is settled", async || !matches!(get(&client, &added.id).await.job.state, JobState::Waiting | JobState::Active)).await;
        let job = get(&client, &added.id).await.job;
        states.push((job.state, job.attempt));
    }
    use JobState::{Failed, Held, Ready};
    assert_eq!(states, [(Held, 1), (Held, 1), (Ready, 0), (Ready, 0), (Held, 1), (Held, 1), (Failed, 1)]);
}

/// Something that a handler waits for and a test releases.
#[derive(Clone, Default)]
struct Gate(Arc<Notify>);

#[tokio::test]
async fn a_network_break_ends_only_an_ordinary_job() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let pay = client.enqueue(job("pay").on_lost(OnLost::Hold)).await.unwrap().id;
    let plain = client.enqueue(job("plain").max_attempts(1)).await.unwrap().id;
    let (started, steps, reasons, finish) = (Counter::default(), Counter::default(), Seen::new(), Gate::default());
    let working = work(&network.client(), |worker| {
        let (began, effects, over) = (started.clone(), steps.clone(), finish.clone());
        let worker = worker.lease(ms(1_000)).handle("pay", move |(): (), ctx: Context| {
            began.add();
            let (effects, over) = (effects.clone(), over.clone());
            async move {
                over.0.notified().await;
                ctx.step("charge", async { Ok(effects.add()) }).await?;
                Ok(ctx.stop_reason().is_none() && ctx.info().on_lost == Some(OnLost::Hold))
            }
        });
        let (began, seen) = (started.clone(), reasons.clone());
        worker.handle("plain", move |(): (), ctx: Context| {
            began.add();
            let seen = seen.clone();
            async move {
                assert_eq!(ctx.info().on_lost, Some(OnLost::Retry));
                seen.push(ctx.cancelled().await);
                Ok(())
            }
        })
    });
    until("both run", async || started.get() == 2).await;
    network.fault(|_| Fault::Lost);
    in_state(&client, &pay, JobState::Held).await;
    in_state(&client, &plain, JobState::Failed).await;
    until("the ordinary one stops", async || reasons.all() == [StopReason::LeaseLost]).await;
    finish.0.notify_one();
    sleep(ms(400)).await;
    assert_eq!(steps.get(), 0, "a step started on a lease that nobody confirmed");
    network.fault(|_| Fault::None);
    let found = finished(&client, &pay).await;
    assert_eq!((found.job.state, found.result.get(), found.job.attempt), (JobState::Completed, "true", 1));
    assert!(found.attempts.is_empty());
    assert_eq!((steps.get(), working.reports.about(&pay).len()), (1, 0));
}

#[tokio::test]
async fn a_finished_result_of_a_held_job_waits_for_the_network() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("pay").on_lost(OnLost::Hold)).await.unwrap().id;
    let finish = Gate::default();
    network.fault(about_jobs);
    let working = work(&network.client(), |worker| {
        let over = finish.clone();
        worker.lease(ms(1_000)).handle("pay", move |(): (), _| {
            let over = over.clone();
            async move {
                over.0.notified().await;
                Ok("paid")
            }
        })
    });
    in_state(&client, &id, JobState::Held).await;
    finish.0.notify_one();
    until("some tries fail", async || network.count("/complete") >= 2).await;
    network.fault(|_| Fault::None);
    let found = finished(&client, &id).await;
    assert_eq!((found.result.get(), found.attempts.len()), ("\"paid\"", 0));
    assert!(working.reports.about(&id).is_empty());
}

#[tokio::test]
async fn a_job_held_by_its_lease_still_gets_the_handlers_own_words() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("pay").on_lost(OnLost::Hold)).await.unwrap().id;
    let finish = Gate::default();
    network.fault(about_jobs);
    let working = work(&network.client(), |worker| {
        let over = finish.clone();
        worker.lease(ms(1_000)).handle("pay", move |(): (), ctx| {
            let over = over.clone();
            async move {
                over.0.notified().await;
                no_answer((), ctx).await
            }
        })
    });
    in_state(&client, &id, JobState::Held).await;
    finish.0.notify_one();
    until("some tries fail", async || network.count("/fail") >= 2).await;
    network.fault(|_| Fault::None);
    until("it says why", async || get(&client, &id).await.job.error.as_deref() == Some("no answer")).await;
    let reports = working.reports.clone();
    working.stop().await;
    assert_eq!((get(&client, &id).await.job.state, reports.about(&id)), (JobState::Held, vec!["failed"]));
}

#[tokio::test]
async fn a_held_job_that_a_person_settled_ends_its_handler() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(job("pay").on_lost(OnLost::Hold)).await.unwrap().id;
    let reasons = Seen::new();
    network.fault(about_jobs);
    let working = work(&network.client(), |worker| {
        let seen = reasons.clone();
        worker.lease(ms(1_000)).handle("pay", move |(): (), ctx: Context| {
            let seen = seen.clone();
            async move {
                seen.push(ctx.cancelled().await);
                Ok("too late")
            }
        })
    });
    in_state(&client, &id, JobState::Held).await;
    sleep(ms(300)).await;
    assert!(reasons.all().is_empty());
    client.settle(&id, "by hand").await.unwrap();
    network.fault(|_| Fault::None);
    until("the worker lets go", async || working.reports.about(&id) == ["lease lost"]).await;
    assert_eq!(reasons.all(), [StopReason::LeaseLost]);
    assert_eq!(get(&client, &id).await.result.get(), "\"by hand\"");
}

#[tokio::test]
async fn a_claim_that_does_not_say_what_is_lost_gets_no_more_time() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.rewrite(|sent, body| if sent.path == "/v1/claim" { without_on_lost(&body) } else { body });
    let client = server.client();
    let id = client.enqueue(job("pay").on_lost(OnLost::Hold)).await.unwrap().id;
    network.fault(about_jobs);
    let working = work(&network.client(), |worker| {
        worker.lease(ms(1_000)).handle("pay", |(): (), ctx: Context| async move { Err::<(), _>(ctx.cancelled().await.into()) })
    });
    until("the worker lets go", async || working.reports.about(&id) == ["lease lost"]).await;
    in_state(&client, &id, JobState::Held).await;
}
