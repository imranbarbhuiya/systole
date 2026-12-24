//! Payouts that must never silently run twice, and a report after the last one. Start a server (0.3 or
//! newer), then:
//!
//! ```sh
//! cargo run --example payout
//! cargo run --example payout -- settle <job id>    # after you looked up a held one at the bank
//! ```

use std::io;
use std::time::Duration;

use systole::{Client, Context, JobError, JobFilter, JobResult, JobState, NewJob, OnLost, When, Worker};

/// Stands in for a bank that sometimes doesn't answer.
async fn bank(to: &str) -> io::Result<String> {
    if to == "bob" { Err(io::Error::other("connection reset")) } else { Ok(format!("transfer-to-{to}")) }
}

/// The money may be on its way when the bank doesn't answer. That holds the job until a person settles,
/// retries or cancels it.
async fn payout(to: String, _ctx: Context) -> JobResult<String> {
    bank(&to).await.map_err(JobError::outcome_unknown)
}

async fn report(_: (), ctx: Context) -> JobResult {
    for job in ctx.info().after.iter().flatten() {
        println!("payout {} is {}", job.id, job.state.map_or("deleted", JobState::as_str));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), systole::Error> {
    let client = Client::from_env()?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if let [command, id] = arguments.as_slice()
        && command == "settle"
    {
        client.settle(id, "looked up by hand").await?;
        println!("Settled {id}");
        return Ok(());
    }

    let payouts = ["ada", "bob"].map(|to| {
        let job = NewJob::new("payouts").name("payout").payload(to).unique_key(format!("payout:{to}"));
        job.on_lost(OnLost::Hold) // The same if this program dies in the middle of one.
    });
    // It runs once every payout has ended, however it ended. A held one hasn't.
    let report_job = NewJob::new("payouts").name("report").unique_key("report:today");
    let added = client.enqueue_many_then(payouts, report_job, When::Finished).await?;
    println!("Report {} waits for {} payouts", added.then.id, added.jobs.len());

    let worker = Worker::builder(client.clone()).queue("payouts").handle("payout", payout).handle("report", report).build()?;
    worker.run_until(tokio::time::sleep(Duration::from_secs(1))).await;
    for job in client.jobs(JobFilter::new().queue("payouts").state(JobState::Held)).await? {
        println!("cargo run --example payout -- settle {}", job.id);
    }
    Ok(())
}
