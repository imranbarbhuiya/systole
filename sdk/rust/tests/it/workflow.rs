use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use systole::{Backoff, Context, Error, JobError, JobState, NewJob, StopReason};
use tokio::sync::oneshot;
use tokio::time::sleep;

use crate::harness::{Counter, Fault, Network, Seen, Server, answer, finished, get, ms, until, work};

const MINUTE: Duration = Duration::from_secs(60);

fn flow() -> NewJob {
    NewJob::new("q").name("flow").backoff(Backoff::fixed(ms(1)))
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis().try_into().unwrap()
}

#[tokio::test]
async fn a_saved_step_does_not_run_again() {
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Charge {
        run: u64,
        note: Option<String>,
    }
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault_once("/steps/", Fault::Unanswered); // The repeat gets the saved result back.
    let client = network.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let (runs, seen) = (Counter::default(), Seen::new());
    let _working = work(&client, |worker| {
        let (runs, seen) = (runs.clone(), seen.clone());
        worker.handle("flow", move |(): (), ctx: Context| {
            let (runs, seen) = (runs.clone(), seen.clone());
            async move {
                let charge = ctx.step("charge", async { Ok(Charge { run: runs.add(), note: None }) }).await?;
                ctx.step("nothing", async { Ok(()) }).await?;
                seen.push(charge.clone());
                if ctx.attempt() < 3 {
                    return Err("crash".into());
                }
                Ok(charge)
            }
        })
    });
    let expected = Charge { run: 1, note: None };
    assert_eq!(finished(&client, &id).await.result.parse::<Charge>().unwrap(), expected);
    assert_eq!((runs.get(), seen.all()), (1, vec![expected; 3]));
}

/// The work is done, so only its save may still be under way when the step's future is dropped.
#[tokio::test]
async fn a_step_dropped_during_its_save_does_not_repeat_its_work() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault(|sent| if sent.path.contains("/steps/") { Fault::Late(ms(400)) } else { Fault::None });
    let client = network.client();
    let add = async |name: &str| client.enqueue(flow().name(name)).await.unwrap().id;
    let (again, crash, park) = (add("again").await, add("crash").await, add("park").await);
    let effects = Seen::new();
    let working = work(&client, |mut worker| {
        for name in ["again", "crash", "park"] {
            let effects = effects.clone();
            worker = worker.handle(name, move |(): (), ctx: Context| {
                let effects = effects.clone();
                async move {
                    let charge = async || {
                        let work = async {
                            effects.push(name);
                            Ok(ctx.attempt())
                        };
                        ctx.step("charge", work).await
                    };
                    let first = tokio::time::timeout(ms(100), charge()).await;
                    if first.is_err() && name == "crash" {
                        return Err("crash".into());
                    }
                    if name == "park" {
                        ctx.sleep("nap", ms(10)).await?;
                    }
                    match first {
                        Ok(saved) => saved,
                        Err(_) => charge().await,
                    }
                }
            });
        }
        worker
    });
    for id in [&again, &crash, &park] {
        let found = finished(&client, id).await;
        assert_eq!((found.job.state, found.result.get()), (JobState::Completed, "1"), "{}", found.job.name);
    }
    let mut effects = effects.all();
    effects.sort_unstable();
    assert_eq!(effects, ["again", "crash", "park"]);
    assert_eq!(working.reports.kinds(), ["failed"]);
}

#[tokio::test]
async fn a_failed_step_may_be_tried_again_but_a_key_names_one_step() {
    let server = Server::start().await;
    let client = server.client();
    let add = async |name: &str| client.enqueue(NewJob::new("q").name(name)).await.unwrap().id;
    let (again, twice, inside, dollar) = (add("again").await, add("twice").await, add("inside").await, add("dollar").await);
    let _working = work(&client, |worker| {
        worker
            .handle("again", |(): (), ctx: Context| async move {
                let first: Result<String, JobError> = ctx.step("a", async { Err("no".into()) }).await;
                assert_eq!(first.unwrap_err().to_string(), "no");
                // One that was dropped halfway saved nothing either.
                let slow = ctx.step("a", async { Ok(sleep(MINUTE).await) });
                assert!(tokio::time::timeout(ms(20), slow).await.is_err());
                ctx.step("a", async { Ok("yes".to_owned()) }).await
            })
            .handle("twice", |(): (), ctx: Context| async move {
                for n in [1, 2] {
                    ctx.step("same", async { Ok(n) }).await?;
                }
                Ok(())
            })
            .handle(
                "inside",
                |(): (), ctx: Context| async move { ctx.step("outer", async { Ok(ctx.sleep("inner", ms(10)).await?) }).await },
            )
            .handle("dollar", |(): (), ctx: Context| async move { Ok(ctx.sleep("$x", ms(10)).await?) })
    });
    assert_eq!(finished(&client, &again).await.result.get(), "\"yes\"");
    for (id, error) in
        [(&twice, "\"same\" is used twice"), (&inside, "can't park while the step \"outer\" runs"), (&dollar, "may not start with")]
    {
        let job = finished(&client, id).await.job;
        assert_eq!((job.state, job.attempt), (JobState::Failed, 1));
        assert!(job.error.as_deref().unwrap().contains(error), "{:?}", job.error);
    }
}

#[tokio::test]
async fn a_sleep_holds_no_slot_uses_no_attempt_and_ends_once() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow().max_attempts(1).priority(1)).await.unwrap().id;
    let other = client.enqueue(NewJob::new("q").name("other")).await.unwrap().id;
    let order = Seen::new();
    let _working = work(&client, |worker| {
        let (flows, others) = (order.clone(), order.clone());
        worker
            .concurrency(1)
            .handle("flow", move |(): (), ctx: Context| {
                let order = flows.clone();
                async move {
                    let start = ctx.step("start", async { Ok(now()) }).await?;
                    order.push("flow");
                    ctx.sleep("one", ms(400)).await?;
                    ctx.sleep("two", ms(200)).await?;
                    Ok(now() - start)
                }
            })
            .handle("other", move |(): (), _| {
                others.push("other");
                async { Ok(()) }
            })
    });
    let found = finished(&client, &id).await;
    let slept: u64 = found.result.parse().unwrap();
    assert!(slept >= 595, "slept {slept} ms");
    assert_eq!((found.job.state, found.job.attempt), (JobState::Completed, 1));
    finished(&client, &other).await;
    assert_eq!(order.all(), ["flow", "other", "flow", "flow"]);
}

#[tokio::test]
async fn a_signal_wakes_a_waiting_job_and_one_that_came_first_is_kept() {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Note {
        n: u8,
    }
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    client.signal(&id, "early", &Note { n: 1 }).await.unwrap();
    client.signal(&id, "early", &Note { n: 2 }).await.unwrap();
    let _working = work(&client, |worker| {
        worker.handle("flow", |(): (), ctx: Context| async move {
            let early: Option<Note> = ctx.wait_for_signal("early", MINUTE).await?;
            let late: Option<()> = ctx.wait_for_signal("late", MINUTE).await?;
            Ok((early, late.is_some()))
        })
    });
    until("the job waits", async || get(&client, &id).await.job.state == JobState::Waiting).await;
    client.signal(&id, "other", &()).await.unwrap(); // Not the one it waits for.
    sleep(ms(100)).await;
    assert_eq!(get(&client, &id).await.job.state, JobState::Waiting);
    client.signal(&id, "late", &()).await.unwrap();
    let result: (Option<Note>, bool) = finished(&client, &id).await.result.parse().unwrap();
    assert_eq!(result, (Some(Note { n: 1 }), true));
}

#[tokio::test]
async fn a_signal_between_the_claim_and_the_wait_is_not_lost() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let (runs, sender) = (Counter::default(), client.clone());
    let _working = work(&client, |worker| {
        let runs = runs.clone();
        worker.handle("flow", move |(): (), ctx: Context| {
            let (runs, sender) = (runs.clone(), sender.clone());
            async move {
                if runs.add() == 1 {
                    sender.signal(ctx.id(), "go", "now").await?;
                }
                Ok(ctx.wait_for_signal::<String>("go", MINUTE).await?)
            }
        })
    });
    assert_eq!(finished(&client, &id).await.result.get(), "\"now\"");
    assert_eq!(runs.get(), 2);
}

#[tokio::test]
async fn a_wait_that_timed_out_stays_timed_out() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let (seen, sender) = (Seen::new(), client.clone());
    let _working = work(&client, |worker| {
        let seen = seen.clone();
        worker.handle("flow", move |(): (), ctx: Context| {
            let (seen, sender) = (seen.clone(), sender.clone());
            async move {
                let answer: Option<String> = ctx.wait_for_signal("approve", ms(100)).await?;
                seen.push(answer.clone());
                if ctx.attempt() == 1 {
                    sender.signal(ctx.id(), "approve", "too late").await?;
                    return Err("crash".into());
                }
                Ok(answer)
            }
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.result.get(), found.signals.len()), ("null", 1));
    assert_eq!(seen.all(), [None, None]);
}

#[tokio::test]
async fn parallel_sleeps_take_as_long_as_the_longest() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    // The others are ready to park long before this one has saved its deadline.
    network.fault_once("sleep%3Ac", Fault::Late(ms(300)));
    let client = network.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let working = work(&client, |worker| {
        worker.handle("flow", |(): (), ctx: Context| async move {
            tokio::try_join!(ctx.sleep("a", ms(1_000)), ctx.sleep("b", ms(900)), ctx.sleep("c", ms(1_100)))?;
            Ok(())
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.job.state, found.job.attempt), (JobState::Completed, 1));
    // All three deadlines were saved in the first run, or they would lie further apart.
    let deadlines: Vec<i64> = found.steps.iter().map(|step| step.result.parse().unwrap()).collect();
    let apart = deadlines.iter().max().unwrap() - deadlines.iter().min().unwrap();
    assert!(deadlines.len() == 3 && (150..700).contains(&apart), "{deadlines:?}");
    assert!(working.reports.kinds().is_empty());
}

#[tokio::test]
async fn a_sleep_whose_answer_gets_lost_parks_all_the_same() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault_once("/wait", Fault::Unanswered);
    let client = network.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let working = work(&client, |worker| {
        worker.handle("flow", |(): (), ctx: Context| async move {
            ctx.sleep("a", ms(1_500)).await?;
            Ok("slept")
        })
    });
    let found = finished(&client, &id).await;
    assert_eq!((found.result.get(), found.job.attempt), ("\"slept\"", 1));
    assert!(working.reports.kinds().is_empty(), "{:?}", working.reports.kinds());
}

/// Nobody waits for the sleep any more, and heartbeats alone must not keep the job for ever.
#[tokio::test]
async fn a_dropped_sleep_that_gets_no_answer_gives_up() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault(|sent| if sent.path.ends_with("/wait") { Fault::Lost } else { Fault::None });
    let client = server.client();
    let add = async |name: &str| client.enqueue(NewJob::new("q").name(name).max_attempts(1)).await.unwrap().id;
    let (returns, goes_on) = (add("returns").await, add("goes on").await);
    let working = work(&network.client(), |worker| {
        let nap = async |ctx: &Context| tokio::time::timeout(ms(200), ctx.sleep("nap", MINUTE)).await.is_err();
        worker.lease(ms(1_000)).handle("returns", move |(): (), ctx: Context| async move { Ok(nap(&ctx).await) }).handle(
            "goes on",
            move |(): (), ctx: Context| async move {
                nap(&ctx).await;
                ctx.step("next", async { Ok(1) }).await
            },
        )
    });
    // The job never was parked, so its result counts.
    let found = finished(&client, &returns).await;
    assert_eq!((found.job.state, found.result.get()), (JobState::Completed, "true"));
    let found = finished(&client, &goes_on).await;
    assert_eq!((found.job.state, found.steps.len()), (JobState::Failed, 1)); // Only the sleep's deadline.
    until("both are reported", async || working.reports.kinds() == ["server"; 2]).await;
}

#[tokio::test]
async fn a_sleep_needs_a_real_answer_and_a_possible_duration() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    network.fault_once("/wait", Fault::Instead(answer("200 OK", "{}")));
    let client = network.client();
    let id = client.enqueue(flow().max_attempts(1)).await.unwrap().id;
    let long = client.enqueue(NewJob::new("q").name("long")).await.unwrap().id;
    let naps = Counter::default();
    let working = work(&client, |worker| {
        worker.handle("flow", |(): (), ctx: Context| async move { Ok(ctx.sleep("nap", MINUTE).await?) }).handle(
            "long",
            move |(): (), ctx: Context| {
                let nap = if naps.add() == 1 { Duration::MAX } else { ms(1) };
                async move { Ok(ctx.sleep("nap", nap).await?) }
            },
        )
    });
    assert_eq!(finished(&client, &id).await.job.state, JobState::Failed);
    assert_eq!(working.reports.about(&id), ["failed"]);
    client.retry(&id).await.unwrap();
    until("the real answer parks it", async || get(&client, &id).await.job.state == JobState::Waiting).await;

    let found = finished(&client, &long).await;
    assert!(found.job.error.as_deref().unwrap().contains("at most ten years"), "{:?}", found.job.error);
    assert!(found.steps.is_empty(), "{:?}", found.steps);
    client.retry(&long).await.unwrap();
    until("the shorter sleep ends", async || get(&client, &long).await.job.state == JobState::Completed).await;
}

/// Parking never shows up as an error in the handler: its future is dropped where it waits.
#[tokio::test]
async fn a_parked_handler_is_dropped_and_can_neither_complete_nor_fail_its_job() {
    let server = Server::start().await;
    let client = server.client();
    let add = async |name: &str| client.enqueue(NewJob::new("q").name(name)).await.unwrap().id;
    let (swallows, impatient, spawned) = (add("swallows").await, add("impatient").await, add("spawned").await);
    let (after, left_behind) = (Counter::default(), Seen::new());
    let working = work(&client, |worker| {
        let after = after.clone();
        let left_behind = left_behind.clone();
        worker
            .handle("swallows", move |(): (), ctx: Context| {
                let after = after.clone();
                async move {
                    if ctx.sleep("s", ms(1_000)).await.is_err() {
                        after.add();
                        return Ok("wrong");
                    }
                    Ok("right")
                }
            })
            .handle("impatient", |(): (), ctx: Context| async move {
                // Gives up on the sleep while its request may be out. The job is parked all the same.
                for wait in 1..200 {
                    let nap = ctx.sleep("s", ms(300));
                    match tokio::time::timeout(ms(wait), nap).await {
                        Ok(Ok(())) => return Ok("right"),
                        Err(_) => sleep(ms(5)).await,
                        Ok(Err(error)) => return Err(error.into()),
                    }
                }
                Ok("wrong")
            })
            .handle("spawned", move |(): (), ctx: Context| {
                let left_behind = left_behind.clone();
                async move {
                    let task = tokio::spawn(async move {
                        let outcome = ctx.sleep("s", ms(2_000)).await;
                        if let Err(Error::Stopped(reason)) = &outcome {
                            left_behind.push(*reason);
                        }
                        outcome
                    });
                    task.await??;
                    Ok("right")
                }
            })
    });
    for id in [&swallows, &impatient, &spawned] {
        let found = finished(&client, id).await;
        assert_eq!((found.result.get(), found.job.attempt, found.attempts.len()), ("\"right\"", 1, 0), "{}", found.job.name);
    }
    until("the task hears of it", async || left_behind.all() == [StopReason::Parked]).await;
    assert_eq!(after.get(), 0);
    assert!(working.reports.kinds().is_empty());
}

#[tokio::test]
async fn a_task_that_outlives_its_handler_can_do_nothing() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    // While the job's result is still on the way.
    let (release, answered) = oneshot::channel();
    network.fault_once("/v1/complete", Fault::Slow(answered));
    let id = client.enqueue(flow()).await.unwrap().id;
    let seen = Seen::new();
    let working = work(&network.client(), |worker| {
        let seen = seen.clone();
        worker.handle("flow", move |(): (), ctx: Context| {
            let seen = seen.clone();
            async move {
                tokio::spawn(async move {
                    sleep(ms(300)).await;
                    seen.push(ctx.step("late", async { Ok(1) }).await.unwrap_err().to_string());
                });
                Ok("done")
            }
        })
    });
    assert_eq!(finished(&client, &id).await.result.get(), "\"done\"");
    until("the task fails", async || seen.all() == ["the handler has already returned"]).await;
    release.send(()).unwrap();
    let reports = working.reports.clone();
    working.stop().await;
    assert!(reports.kinds().is_empty(), "{:?}", reports.kinds());
    assert!(get(&client, &id).await.steps.is_empty());
}

#[tokio::test]
async fn a_step_that_its_handler_left_behind_stops() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let (effects, seen) = (Counter::default(), Seen::new());
    let _working = work(&client, |worker| {
        let (effects, seen) = (effects.clone(), seen.clone());
        worker.handle("flow", move |(): (), ctx: Context| {
            let (effects, seen) = (effects.clone(), seen.clone());
            async move {
                let (started, running) = oneshot::channel();
                tokio::spawn(async move {
                    let work = async {
                        let _ = started.send(());
                        sleep(ms(500)).await;
                        Ok(effects.add())
                    };
                    seen.push(ctx.step("charge", work).await.unwrap_err().to_string());
                });
                Ok(running.await?)
            }
        })
    });
    assert_eq!(finished(&client, &id).await.job.state, JobState::Completed);
    until("the step stops", async || seen.all().len() == 1).await;
    sleep(ms(600)).await;
    assert_eq!((effects.get(), seen.all()), (0, vec!["the handler has already returned".to_owned()]));
}

#[tokio::test]
async fn a_cancelled_workflow_that_waits_never_runs_again() {
    let server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(flow()).await.unwrap().id;
    let runs = Counter::default();
    let _working = work(&client, |worker| {
        let runs = runs.clone();
        worker.handle("flow", move |(): (), ctx: Context| {
            runs.add();
            async move { Ok(ctx.wait_for_signal::<()>("go", MINUTE).await?.is_some()) }
        })
    });
    until("the job waits", async || get(&client, &id).await.job.state == JobState::Waiting).await;
    client.cancel(&id).await.unwrap();
    let start = Instant::now();
    while start.elapsed() < ms(500) {
        sleep(ms(50)).await;
    }
    assert_eq!((runs.get(), get(&client, &id).await.job.state), (1, JobState::Cancelled));
}
