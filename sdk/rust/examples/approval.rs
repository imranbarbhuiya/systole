//! A refund that a person has to approve. Start a server, then:
//!
//! ```sh
//! cargo run --example approval
//! cargo run --example approval -- approve <job id>
//! ```

use std::time::Duration;

use serde::{Deserialize, Serialize};
use systole::{Client, Context, JobResult, NewJob, Worker};

#[derive(Serialize, Deserialize)]
struct Refund {
    order: String,
    cents: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Receipt {
    refund: String,
    cents: u64,
}

/// After each wait, this starts again from the top. Saved steps return their results at once.
async fn refund(Refund { order, cents }: Refund, ctx: Context) -> JobResult<Option<Receipt>> {
    ctx.step("ask", async {
        println!("Refund {cents} cents for {order}? cargo run --example approval -- approve {}", ctx.id());
        Ok(())
    })
    .await?;

    // The job holds no worker while it waits. You can stop this program and start it again.
    let day = Duration::from_secs(24 * 60 * 60);
    let Some(approver) = ctx.wait_for_signal::<String>("approval", day).await? else {
        return Ok(None);
    };

    // A crash right after the refund repeats this step, so the payment service gets a key to spot that.
    let receipt = ctx.step("pay", async { Ok(Receipt { refund: format!("refund-{}", ctx.id()), cents }) }).await?;

    ctx.sleep("settle", Duration::from_secs(2)).await?;
    println!("{receipt:?}, approved by {approver}");
    Ok(Some(receipt))
}

#[tokio::main]
async fn main() -> Result<(), systole::Error> {
    let client = Client::from_env()?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if let [command, id] = arguments.as_slice()
        && command == "approve"
    {
        client.signal(id, "approval", "ada").await?;
        println!("Approved {id}");
        return Ok(());
    }

    let job = NewJob::new("refunds").name("refund").payload(&Refund { order: "A-1001".into(), cents: 4200 });
    client.enqueue(job.unique_key("refund:A-1001")).await?;

    let worker = Worker::builder(client).queue("refunds").handle("refund", refund).build()?;
    println!("{} waits for refunds. Stop it with Ctrl-C.", worker.name());
    worker.run_until(tokio::signal::ctrl_c()).await;
    Ok(())
}
