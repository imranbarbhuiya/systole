use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::error::{Code, Error, StopReason};
use crate::model::{Claimed, Json, Refusal};
use crate::run::Run;
use crate::time::backoff;
use crate::transport::{Call, Transport};

const MAX_ITEMS: usize = 1_000;
/// Half of what the server takes.
const MAX_BYTES: usize = 8 * 1024 * 1024;

/// Shared flags coordinating refill claims between [`Worker`](crate::Worker) and [`Completer`].
pub(crate) struct RefillState {
    pub(crate) may_have_work: AtomicBool,
    pub(crate) stopping: AtomicBool,
    pub(crate) refilling: AtomicBool,
    /// Jobs already claimed by a refill response and queued on the delivery channel, not yet in `runs`.
    pub(crate) pending_jobs: AtomicUsize,
}

impl RefillState {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(RefillState {
            may_have_work: AtomicBool::new(true),
            stopping: AtomicBool::new(false),
            refilling: AtomicBool::new(false),
            pending_jobs: AtomicUsize::new(0),
        })
    }
}

pub(crate) struct RefillConfig {
    pub(crate) queues: Vec<String>,
    pub(crate) worker: String,
    pub(crate) lease_ms: i64,
    pub(crate) max_claim: usize,
    pub(crate) state: Arc<RefillState>,
    pub(crate) tx: mpsc::UnboundedSender<RefillDelivery>,
}

pub(crate) enum RefillDelivery {
    Jobs { jobs: Vec<Claimed>, asked_at: Instant, limit: usize },
    Bad(Error),
}

/// Sends results in batches without ever waiting to fill one: whatever finishes while a request is
/// out goes with the next.
#[derive(Clone)]
pub(crate) struct Completer {
    items: mpsc::UnboundedSender<Item>,
}

struct Item {
    run: Arc<Run>,
    result: Json,
    /// An earlier request with this result got no answer.
    unsure: bool,
    /// The server refused a whole batch with this in it. Send it by itself, to find the culprit.
    alone: bool,
    reply: oneshot::Sender<Result<(), Error>>,
}

#[derive(Serialize)]
struct Completion<'a> {
    id: &'a str,
    lease: &'a str,
    result: &'a Json,
}

#[derive(Serialize)]
struct ClaimBody<'a> {
    queues: &'a [String],
    limit: usize,
    worker: &'a str,
    lease_ms: i64,
}

#[derive(Serialize)]
struct Batch<'a> {
    jobs: Vec<Completion<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    claim: Option<ClaimBody<'a>>,
}

#[derive(Deserialize)]
struct Answer {
    results: Vec<Outcome>,
    #[serde(default)]
    jobs: Option<Box<serde_json::value::RawValue>>,
}

/// `{"ok":true}` or an error. Anything else is not our server's.
#[derive(Deserialize)]
struct Outcome {
    #[serde(default)]
    ok: bool,
    error: Option<Refusal>,
}

const PATH: &str = "/v1/complete";

impl Completer {
    /// Also returns what does the sending. It ends when every `Completer` is gone.
    pub(crate) fn new(transport: Arc<Transport>, timeout: Duration, refill: RefillConfig) -> (Self, impl Future<Output = ()> + Send) {
        let (items, queue) = mpsc::unbounded_channel();
        (Completer { items }, send_all(transport, timeout, queue, refill))
    }

    /// Returns once the server has answered, or a try got no answer and the lease has ended. The
    /// server gets every result at least once, because it may keep a job for longer than we count on.
    pub(crate) async fn complete(&self, run: &Arc<Run>, result: Json) -> Result<(), Error> {
        let (reply, answer) = oneshot::channel();
        let item = Item { run: Arc::clone(run), result, unsure: false, alone: false, reply };
        if self.items.send(item).is_err() {
            return Err(Error::Stopped(StopReason::Shutdown));
        }
        match answer.await.unwrap_or(Err(Error::Stopped(StopReason::Shutdown))) {
            Err(error) if error.lease_gone() => Err(run.lost().await),
            answer => answer,
        }
    }
}

async fn send_all(transport: Arc<Transport>, timeout: Duration, mut items: mpsc::UnboundedReceiver<Item>, refill: RefillConfig) {
    let mut queue = VecDeque::new();
    let mut failures = 0;
    let mut refill_supported = true;
    loop {
        if queue.is_empty() {
            let Some(item) = items.recv().await else { return };
            queue.push_back(item);
            // Handlers that finish together share the first request.
            tokio::task::yield_now().await;
        }
        while let Ok(item) = items.try_recv() {
            queue.push_back(item);
        }
        let mut batch = take(&mut queue);
        let want_refill = refill_supported
            && batch.len() <= refill.max_claim
            && !batch.iter().any(|item| item.unsure)
            && !refill.state.stopping.load(Ordering::Acquire)
            && refill.state.may_have_work.swap(false, Ordering::AcqRel);
        let claimed_refill = if want_refill {
            if refill.state.refilling.swap(true, Ordering::AcqRel) {
                refill.state.may_have_work.store(true, Ordering::Release);
                false
            } else {
                true
            }
        } else {
            false
        };

        let asked_at = Instant::now();
        let outcome = if claimed_refill {
            match send(&transport, timeout, &batch, Some(&refill)).await {
                Ok(ans) => Ok(ans),
                Err(error) if error.permanent() || error.code() == Some(&Code::Forbidden) => {
                    if error.code() == Some(&Code::Invalid) {
                        refill_supported = false;
                    }
                    refill.state.refilling.store(false, Ordering::Release);
                    refill.state.may_have_work.store(true, Ordering::Release);
                    send(&transport, timeout, &batch, None).await
                }
                Err(error) => {
                    refill.state.refilling.store(false, Ordering::Release);
                    refill.state.may_have_work.store(true, Ordering::Release);
                    Err(error)
                }
            }
        } else {
            send(&transport, timeout, &batch, None).await
        };

        match outcome {
            Ok((results, jobs)) => {
                failures = 0;
                let count = batch.len();
                let mut outcomes = Vec::with_capacity(count);
                let mut all_ok = true;
                for (item, result) in batch.into_iter().zip(results) {
                    let outcome = match result {
                        Outcome { ok: true, error: None } => Ok(()),
                        // After a lost answer, a refusal within the lease means that the first request got through.
                        Outcome { ok: false, error: Some(Refusal { code, .. }) }
                            if item.unsure && code == "lease_lost" && item.run.gone().is_none() =>
                        {
                            Ok(())
                        }
                        Outcome { ok: false, error: Some(Refusal { code, message }) } => {
                            all_ok = false;
                            Err(Error::Api { code: Code::parse(&code), status: 200, message, request: request() })
                        }
                        _ => {
                            all_ok = false;
                            Err(odd("a result is neither saved nor refused"))
                        }
                    };
                    outcomes.push((item.reply, outcome));
                }
                if claimed_refill {
                    // Hand off refill jobs before waking completing tasks so slots pass directly
                    // to the replacements and the ordinary claim loop cannot over-claim.
                    match jobs {
                        Some(Ok(jobs)) => {
                            if all_ok && jobs.len() <= count {
                                let n = jobs.len();
                                if n == count {
                                    refill.state.may_have_work.store(true, Ordering::Release);
                                }
                                if n > 0 {
                                    refill.state.pending_jobs.fetch_add(n, Ordering::AcqRel);
                                    if refill.tx.send(RefillDelivery::Jobs { jobs, asked_at, limit: count }).is_err() {
                                        refill.state.pending_jobs.fetch_sub(n, Ordering::AcqRel);
                                    }
                                }
                            } else {
                                refill.state.may_have_work.store(true, Ordering::Release);
                                let _ = refill.tx.send(RefillDelivery::Bad(odd("the refill claim does not match the completed jobs")));
                            }
                        }
                        Some(Err(err)) => {
                            refill.state.may_have_work.store(true, Ordering::Release);
                            let _ = refill.tx.send(RefillDelivery::Bad(err));
                        }
                        None => {
                            refill.state.may_have_work.store(true, Ordering::Release);
                        }
                    }
                    refill.state.refilling.store(false, Ordering::Release);
                }
                for (reply, outcome) in outcomes {
                    let _ = reply.send(outcome);
                }
            }
            Err(error) if error.worth_repeating(true) => {
                for mut item in batch.into_iter().rev() {
                    item.unsure |= error.outcome_unknown();
                    match item.run.gone() {
                        None => queue.push_front(item), // Fencing makes the repeat safe.
                        Some(reason) => drop(item.reply.send(Err(Error::Stopped(reason)))),
                    }
                }
                tokio::time::sleep(backoff(failures, Duration::from_millis(100), Duration::from_secs(2))).await;
                failures += 1;
            }
            Err(error) if batch.len() == 1 => {
                if let Some(item) = batch.pop() {
                    let hides = item.unsure && !error.permanent();
                    let _ = item.reply.send(Err(if hides { error.after_unknown() } else { error }));
                }
            }
            Err(error) => {
                for mut item in batch.into_iter().rev() {
                    item.alone = true;
                    item.unsure |= error.outcome_unknown();
                    queue.push_front(item);
                }
            }
        }
    }
}

async fn send(
    transport: &Transport,
    timeout: Duration,
    batch: &[Item],
    refill: Option<&RefillConfig>,
) -> Result<(Vec<Outcome>, Option<Result<Vec<Claimed>, Error>>), Error> {
    let jobs = batch.iter().map(|item| Completion { id: &item.run.info.id, lease: &item.run.lease, result: &item.result }).collect();
    let claim = refill.map(|cfg| ClaimBody { queues: &cfg.queues, limit: batch.len(), worker: &cfg.worker, lease_ms: cfg.lease_ms });
    let answer: Answer = transport.once(&Call::post(PATH).body(&Batch { jobs, claim })?, timeout).await?;
    if answer.results.len() != batch.len() {
        return Err(odd("the number of results is wrong"));
    }
    // Parse refill jobs separately so an unreadable claimed job never turns saved completions into errors,
    // while still reporting the bad refill answer via `on_error`.
    let jobs = answer.jobs.and_then(|raw| match serde_json::from_str::<Option<Vec<Claimed>>>(raw.get()) {
        Ok(Some(jobs)) => Some(Ok(jobs)),
        Ok(None) => None,
        Err(error) => Some(Err(Error::UnexpectedResponse {
            status: 200,
            message: format!("the refill answer is not what a Systole server sends: {error}"),
            request: request(),
        })),
    });
    Ok((answer.results, jobs))
}

fn take(queue: &mut VecDeque<Item>) -> Vec<Item> {
    let mut batch = Vec::new();
    let mut bytes = 0;
    while let Some(item) = queue.front() {
        bytes += item.result.get().len() + 200;
        if !batch.is_empty() && (batch.len() == MAX_ITEMS || bytes > MAX_BYTES || item.alone) {
            break;
        }
        let alone = item.alone;
        batch.extend(queue.pop_front());
        if alone {
            break;
        }
    }
    batch
}

fn request() -> String {
    format!("POST {PATH}")
}

fn odd(message: &str) -> Error {
    Error::UnexpectedResponse { status: 200, message: message.into(), request: request() }
}
