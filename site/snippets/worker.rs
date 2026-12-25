use std::time::Duration;
use systole::{Client, Context, JobResult, Worker};

#[derive(serde::Deserialize)]
struct Welcome {
    to: String,
}

async fn welcome(job: Welcome, ctx: Context) -> JobResult {
    ctx.step("send", async { Ok(send_welcome(&job.to).await?) }).await?;
    ctx.sleep("a-day", Duration::from_secs(24 * 60 * 60)).await?;
    ctx.step("tips", async { Ok(send_tips(&job.to).await?) }).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), systole::Error> {
    let worker = Worker::builder(Client::from_env()?).queue("mail").handle("welcome", welcome).build()?;
    worker.run_until(tokio::signal::ctrl_c()).await;
    Ok(())
}
