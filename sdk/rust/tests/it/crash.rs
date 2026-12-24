use std::time::Duration;

use systole::{Backoff, Context, JobFilter, JobState, NewJob, Worker};
use tokio::time::sleep;

use crate::harness::{Counter, Fault, Network, Seen, Server, finished, get, ms, until, work};

/// `kill -9` in the middle of each part of a workflow, one after the other.
#[tokio::test]
async fn a_workflow_goes_on_after_the_server_is_killed() {
    let mut server = Server::start().await;
    let client = server.client();
    let id = client.enqueue(NewJob::new("q").name("order").payload("A-1").backoff(Backoff::fixed(ms(1)))).await.unwrap().id;
    let (charges, ships, inside) = (Counter::default(), Counter::default(), Counter::default());
    let working = work(&client, |worker| {
        let (charges, ships, inside) = (charges.clone(), ships.clone(), inside.clone());
        worker.poll_interval(ms(500)).handle("order", move |order: String, ctx: Context| {
            let (charges, ships, inside) = (charges.clone(), ships.clone(), inside.clone());
            async move {
                let receipt = ctx.step("charge", async { Ok(format!("{order}-{}", charges.add())) }).await?;
                let by: Option<String> = ctx.wait_for_signal("approval", Duration::from_secs(60)).await?;
                ctx.sleep("settle", ms(700)).await?;
                let shipped = ctx
                    .step("ship", async {
                        inside.add();
                        sleep(ms(1_500)).await; // The server dies in here.
                        Ok(ships.add())
                    })
                    .await?;
                Ok((receipt, by, shipped))
            }
        })
    });

    // While it waits for a person.
    until("the job waits", async || get(&client, &id).await.job.state == JobState::Waiting).await;
    server.kill().await;
    server.start_again().await;
    let found = get(&client, &id).await;
    assert_eq!((found.job.state, found.steps[0].key.as_str(), found.steps[0].result.get()), (JobState::Waiting, "charge", "\"A-1-1\""));
    client.signal(&id, "approval", "ada").await.unwrap();

    // While it sleeps.
    until("the job sleeps", async || get(&client, &id).await.steps.iter().any(|step| step.key == "$sleep:settle")).await;
    server.kill().await;
    server.start_again().await;

    // While a step runs. The step's save finds the server gone, and waits for it to come back.
    until("the job ships", async || inside.get() == 1).await;
    server.kill().await;
    until("the step is over", async || ships.get() == 1).await;
    sleep(ms(300)).await;
    server.start_again().await;

    let found = finished(&client, &id).await;
    let result: (String, Option<String>, u64) = found.result.parse().unwrap();
    assert_eq!(result, ("A-1-1".into(), Some("ada".into()), 1));
    assert_eq!((charges.get(), ships.get(), found.job.attempt, found.attempts.len()), (1, 1, 1, 0));
    assert!(working.reports.about(&id).is_empty(), "{:?}", working.reports.kinds());
}

/// Enqueues, claims and completes while the server dies again and again. Nothing confirmed is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_confirmed_job_runs_across_restarts() {
    let mut server = Server::start().await;
    let client = server.client();
    let ran = Seen::new();
    let _working = work(&client, |worker| {
        let ran = ran.clone();
        worker.lease(ms(1_000)).poll_interval(ms(300)).handle("job", move |n: u32, _| {
            ran.push(n);
            async move {
                sleep(ms(5)).await;
                Ok(n)
            }
        })
    });
    let adding = tokio::spawn({
        let client = client.clone();
        async move {
            let mut confirmed = Vec::new();
            for n in 0..150_u32 {
                let job = NewJob::new("q").name("job").payload(&n).backoff(Backoff::fixed(ms(1))).unique_key(n.to_string());
                // The key outlives the job, so a repeat can't add it twice.
                if let Ok(added) = client.enqueue(job.unique_for(Duration::from_secs(3_600))).await {
                    confirmed.push((n, added.id));
                }
                sleep(ms(10)).await;
            }
            confirmed
        }
    });
    for _ in 0..3 {
        sleep(ms(500)).await;
        server.kill().await;
        server.start_again().await;
    }
    let confirmed = adding.await.unwrap();
    assert!(confirmed.len() > 100, "{} confirmed", confirmed.len());
    for (n, id) in &confirmed {
        let found = finished(&client, id).await;
        assert_eq!((found.job.state, found.result.parse::<u32>().unwrap()), (JobState::Completed, *n));
        assert!(ran.all().contains(n));
    }
    let all: Vec<_> = client.jobs(JobFilter::new().limit(200)).await.unwrap().into_iter().filter_map(|job| job.unique_key).collect();
    assert_eq!(all.iter().collect::<std::collections::HashSet<_>>().len(), all.len(), "a job was added twice");
}

/// The worker dies without a word in the middle of a workflow. Another one goes on from the last
/// saved step.
#[tokio::test]
async fn another_worker_takes_over_from_a_dead_one() {
    let server = Server::start().await;
    let network = Network::to(&server).await;
    let client = server.client();
    let id = client.enqueue(NewJob::new("q").name("flow").backoff(Backoff::fixed(ms(1)))).await.unwrap().id;
    let (firsts, seconds) = (Counter::default(), Counter::default());
    let configure = |worker: systole::WorkerBuilder| {
        let (firsts, seconds) = (firsts.clone(), seconds.clone());
        worker.lease(ms(1_000)).handle("flow", move |(): (), ctx: Context| {
            let (firsts, seconds) = (firsts.clone(), seconds.clone());
            async move {
                let first = ctx.step("first", async { Ok(firsts.add()) }).await?;
                let second = ctx
                    .step("second", async {
                        if seconds.add() == 1 {
                            sleep(Duration::from_secs(60)).await;
                        }
                        Ok(seconds.get())
                    })
                    .await?;
                Ok((first, second))
            }
        })
    };
    let first = work(&network.client(), configure);
    until("the second step runs", async || seconds.get() == 1).await;
    network.fault(|_| Fault::Lost);
    drop(first);
    let _second = work(&client, configure);
    let found = finished(&client, &id).await;
    assert_eq!((found.result.get(), found.job.attempt), ("[1,2]", 2));
}

/// Dropping the future of a worker drops its handlers with it.
#[tokio::test]
async fn a_dropped_worker_leaves_nothing_behind() {
    struct OnDrop(Counter);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.add();
        }
    }
    let server = Server::start().await;
    let client = server.client();
    client.enqueue(NewJob::new("q").name("job")).await.unwrap();
    let (started, dropped) = (Counter::default(), Counter::default());
    let worker = {
        let (started, dropped) = (started.clone(), dropped.clone());
        Worker::builder(client.clone()).queue("q").handle("job", move |(): (), _| {
            let (started, on_drop) = (started.clone(), OnDrop(dropped.clone()));
            async move {
                let _on_drop = on_drop;
                started.add();
                sleep(Duration::from_secs(60)).await;
                Ok(())
            }
        })
    };
    let running = tokio::spawn(worker.build().unwrap().run());
    until("the job runs", async || started.get() == 1).await;
    running.abort();
    until("the handler is dropped", async || dropped.get() == 1).await;
}
