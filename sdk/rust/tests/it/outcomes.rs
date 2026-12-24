//! Held and blocked jobs, unique keys, and handlers that don't know what happened. All but the first
//! test need server 0.3.

use std::sync::Arc;
use std::time::Duration;

use systole::{
    AwaitedJob, Backoff, Client, Code, Context, Error, JobError, JobFilter, JobResult, JobState, NewJob, NewSchedule, OnDuplicate, OnLost,
    StopReason, When,
};
use tokio::sync::Notify;
use tokio::time::sleep;

use crate::harness::{Counter, Fault, Network, Seen, Sent, Server, finished, get, ms, older_than, until, work};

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

/// Stands in for a server that says `on_lost` in a claim: `hold` for jobs called `pay`.
fn claims_say_what_is_lost(network: &Network) {
    network.rewrite(|sent, body| {
        if sent.path != "/v1/claim" {
            return body;
        }
        let body = without_on_lost(&body);
        body.replace(r#""name":"pay""#, r#""name":"pay","on_lost":"hold""#)
            .replace(r#""name":"plain""#, r#""name":"plain","on_lost":"retry""#)
    });
}

fn without_on_lost(body: &str) -> String {
    body.replace(r#","on_lost":"hold""#, "").replace(r#","on_lost":"retry""#, "")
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
        worker.handle("good", |(): (), ctx: Context| async move { Ok(ctx.info().after.is_none()) }).handle("unsure", move |(): (), _| {
            runs.add();
            async { Err::<(), _>(JobError::outcome_unknown("no answer")) }
        })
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

#[tokio::test]
async fn a_shutdown_holds_only_what_must_not_run_twice() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    claims_say_what_is_lost(&network);
    let client = server.client();
    let jobs = [("pay", "told"), ("pay", "deaf"), ("plain", "told"), ("plain", "deaf"), ("plain", "asks")];
    let added = client.enqueue_many(jobs.map(|(name, how)| job(name).payload(how))).await.unwrap();
    let started = Counter::default();
    async fn handle(how: String, ctx: Context) -> JobResult {
        if how == "deaf" {
            sleep(ms(60_000)).await;
        }
        let reason = ctx.cancelled().await;
        Err(if how == "asks" { JobError::outcome_unknown(reason) } else { reason.into() })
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
    until("all run", async || started.get() == 5).await;
    working.stop().await;
    let mut states = Vec::new();
    for added in &added {
        // Given back for a moment first, which looks like a wait.
        until("it is settled", async || !matches!(get(&client, &added.id).await.job.state, JobState::Waiting | JobState::Active)).await;
        let job = get(&client, &added.id).await.job;
        states.push((job.state, job.attempt));
    }
    use JobState::{Held, Ready};
    assert_eq!(states, [(Held, 1), (Held, 1), (Ready, 0), (Ready, 0), (Held, 1)]);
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
    claims_say_what_is_lost(&network);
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
                Ok(ctx.stop_reason().is_none())
            }
        });
        let (began, seen) = (started.clone(), reasons.clone());
        worker.handle("plain", move |(): (), ctx: Context| {
            began.add();
            let seen = seen.clone();
            async move {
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
    claims_say_what_is_lost(&network);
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
async fn a_held_job_that_a_person_settled_ends_its_handler() {
    if older_than(3) {
        return;
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    claims_say_what_is_lost(&network);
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
