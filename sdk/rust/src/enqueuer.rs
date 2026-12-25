use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde::de::Error as _;
use tokio::sync::{Notify, oneshot};

use crate::error::{Code, Error};
use crate::job::NewJob;
use crate::model::{Enqueued, Jobs};
use crate::run::lock;
use crate::transport::{Call, Transport};

const MAX_ITEMS: usize = 1_000;
/// Half of what the server takes.
const MAX_BYTES: usize = 8 * 1024 * 1024;
/// Several, so that a slow answer doesn't hold up every other job.
const MAX_REQUESTS: usize = 4;

struct Item {
    /// Serialized `NewJob` JSON bytes.
    body: Bytes,
    reply: oneshot::Sender<Result<Enqueued, Error>>,
    /// Set once popped into an in-flight batch so this caller never schedules a foreign batch.
    taken: Arc<AtomicBool>,
}

struct State {
    queue: VecDeque<Item>,
    requests: usize,
    scheduled: bool,
}

/// Sends concurrent `Client::enqueue` calls in shared `/v1/jobs/batch` requests without waiting on a
/// timer to fill a batch. When idle, sends directly on the caller's own task with zero spawns.
#[derive(Clone)]
pub(crate) struct Enqueuer {
    inner: Arc<Inner>,
}

struct Inner {
    transport: Arc<Transport>,
    repeatable: bool,
    state: Mutex<State>,
    /// Wakes queued callers on their own runtime whenever a request slot frees up or a guard drops.
    slot_free: Notify,
}

impl Enqueuer {
    pub(crate) fn new(transport: Arc<Transport>, repeatable: bool) -> Self {
        Enqueuer {
            inner: Arc::new(Inner {
                transport,
                repeatable,
                state: Mutex::new(State { queue: VecDeque::new(), requests: 0, scheduled: false }),
                slot_free: Notify::new(),
            }),
        }
    }

    pub(crate) async fn add(&self, job: &NewJob) -> Result<Enqueued, Error> {
        let json = serde_json::to_vec(job).map_err(|source| Error::decode("the request", source))?;
        let body: Bytes = json.into();
        let direct = {
            let mut state = lock(&self.inner.state);
            if state.requests == 0 && state.queue.is_empty() && !state.scheduled {
                state.requests = 1;
                true
            } else {
                false
            }
        };
        if direct {
            let _guard = CallerSlotGuard { inner: Arc::clone(&self.inner) };
            let call = Call::post("/v1/jobs").raw_body(body).repeatable(self.inner.repeatable);
            return self.inner.transport.call::<Enqueued>(call).await;
        }

        let (reply, mut answer) = oneshot::channel();
        let taken = Arc::new(AtomicBool::new(false));
        {
            let mut state = lock(&self.inner.state);
            state.queue.push_back(Item { body, reply, taken: Arc::clone(&taken) });
        }
        loop {
            if taken.load(Ordering::Acquire) {
                return unwrap_answer(answer.await);
            }
            let notified = self.inner.slot_free.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Schedule on THIS caller's runtime while still queued, so a caller on runtime B
            // never depends on an idle runtime A to drive its batch.
            if claim_schedule(&self.inner, &taken) {
                let mut guard = ScheduleGuard { inner: Arc::clone(&self.inner), active: true };
                tokio::task::yield_now().await;
                guard.disarm();
                start(&self.inner);
            }
            if taken.load(Ordering::Acquire) {
                return unwrap_answer(answer.await);
            }
            tokio::select! {
                biased;
                res = &mut answer => return unwrap_answer(res),
                () = notified => {}
            }
        }
    }
}

fn unwrap_answer(res: Result<Result<Enqueued, Error>, oneshot::error::RecvError>) -> Result<Enqueued, Error> {
    res.unwrap_or_else(|_| {
        Err(Error::Network { sent: true, request: "POST /v1/jobs".into(), source: "the enqueue task stopped before answering".into() })
    })
}

/// Releases the slot taken by a direct caller even if its future is dropped mid-request.
struct CallerSlotGuard {
    inner: Arc<Inner>,
}

impl Drop for CallerSlotGuard {
    fn drop(&mut self) {
        let wake = {
            let mut state = lock(&self.inner.state);
            state.requests = state.requests.saturating_sub(1);
            !state.queue.is_empty()
        };
        if wake {
            self.inner.slot_free.notify_waiters();
        }
    }
}

struct ScheduleGuard {
    inner: Arc<Inner>,
    active: bool,
}

impl ScheduleGuard {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for ScheduleGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let wake = {
            let mut state = lock(&self.inner.state);
            state.scheduled = false;
            state.queue.retain(|item| !item.reply.is_closed());
            !state.queue.is_empty()
        };
        if wake {
            self.inner.slot_free.notify_waiters();
        }
    }
}

struct RequestGuard {
    inner: Arc<Inner>,
    active: bool,
}

impl RequestGuard {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let wake = {
            let mut state = lock(&self.inner.state);
            state.requests = state.requests.saturating_sub(1);
            state.queue.retain(|item| !item.reply.is_closed());
            !state.queue.is_empty()
        };
        if wake {
            self.inner.slot_free.notify_waiters();
        }
    }
}

struct BatchGuard {
    items: Vec<Item>,
    sent: bool,
}

impl BatchGuard {
    fn take(&mut self) -> Vec<Item> {
        std::mem::take(&mut self.items)
    }
}

impl Drop for BatchGuard {
    fn drop(&mut self) {
        for item in self.items.drain(..) {
            let _ = item.reply.send(Err(Error::Network {
                sent: self.sent,
                request: "POST /v1/jobs".into(),
                source: "the enqueue task stopped before answering".into(),
            }));
        }
    }
}

fn claim_schedule(inner: &Inner, taken: &AtomicBool) -> bool {
    let mut state = lock(&inner.state);
    if !taken.load(Ordering::Acquire) && !state.queue.is_empty() && !state.scheduled && state.requests < MAX_REQUESTS {
        state.scheduled = true;
        true
    } else {
        false
    }
}

fn start(inner: &Arc<Inner>) {
    let mut to_send = Vec::new();
    {
        let mut state = lock(&inner.state);
        state.scheduled = false;
        while !state.queue.is_empty() && state.requests < MAX_REQUESTS {
            let batch = take(&mut state.queue);
            if batch.is_empty() {
                break;
            }
            state.requests += 1;
            to_send.push(batch);
        }
    }
    for batch in to_send {
        let inner = Arc::clone(inner);
        let mut guard = RequestGuard { inner: Arc::clone(&inner), active: true };
        let mut pending_batch = BatchGuard { items: batch, sent: false };
        tokio::spawn(async move {
            let batch = pending_batch.take();
            send_batch(&inner, batch, false).await;
            guard.disarm();
            let wake = {
                let mut state = lock(&inner.state);
                state.requests = state.requests.saturating_sub(1);
                !state.queue.is_empty()
            };
            if wake {
                // Wake waiting callers so their own runtime drives the next batch.
                inner.slot_free.notify_waiters();
            }
        });
    }
}

fn take(queue: &mut VecDeque<Item>) -> Vec<Item> {
    let mut batch = Vec::new();
    let mut bytes = 0usize;
    while let Some(front) = queue.front() {
        let next = front.body.len().saturating_add(1);
        if !batch.is_empty() && (batch.len() == MAX_ITEMS || bytes.saturating_add(next) > MAX_BYTES) {
            break;
        }
        if let Some(item) = queue.pop_front()
            && !item.reply.is_closed()
        {
            item.taken.store(true, Ordering::Release);
            bytes = bytes.saturating_add(next);
            batch.push(item);
        }
    }
    batch
}

fn send_batch<'a>(inner: &'a Inner, items: Vec<Item>, answer_lost: bool) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let mut guard = BatchGuard { items, sent: answer_lost };
        let len = guard.items.len();
        if len == 1 {
            let body = match guard.items.first() {
                Some(only) => only.body.clone(),
                None => return,
            };
            guard.sent = true;
            let call = Call::post("/v1/jobs").raw_body(body).repeatable(inner.repeatable);
            let outcome = inner
                .transport
                .call::<Enqueued>(call)
                .await
                .map_err(|err| if answer_lost && !err.outcome_unknown() { err.after_unknown() } else { err });
            if let Some(only) = guard.items.pop() {
                let _ = only.reply.send(outcome);
            }
            return;
        }

        let total_bytes: usize = guard.items.iter().map(|item| item.body.len() + 1).sum();
        let mut body = Vec::with_capacity(total_bytes + 12);
        body.extend_from_slice(b"{\"jobs\":[");
        for (idx, item) in guard.items.iter().enumerate() {
            if idx > 0 {
                body.push(b',');
            }
            body.extend_from_slice(&item.body);
        }
        body.extend_from_slice(b"]}");

        guard.sent = true;
        let call = Call::post("/v1/jobs/batch").raw_body(body.into()).repeatable(inner.repeatable);
        let read = |text: &[u8]| {
            let Jobs { jobs } = serde_json::from_slice::<Jobs<Enqueued>>(text)?;
            if jobs.len() != len {
                return Err(serde_json::Error::custom(format!("expected {len} jobs, got {}", jobs.len())));
            }
            Ok(jobs)
        };
        match inner.transport.call_with(call, read).await {
            Ok(jobs) => {
                for (item, job) in std::mem::take(&mut guard.items).into_iter().zip(jobs) {
                    let _ = item.reply.send(Ok(job));
                }
            }
            Err(error) => {
                let lost = answer_lost || error.outcome_unknown();
                if matches!(error.code(), Some(Code::Invalid | Code::TooLarge | Code::Conflict | Code::Forbidden))
                    || matches!(error, Error::UnexpectedResponse { status: 413, .. })
                {
                    // The server added none of them. Halve until the bad one is alone with its error.
                    let mut left = std::mem::take(&mut guard.items);
                    let half = len / 2;
                    let right = left.split_off(half);
                    let mut right_guard = BatchGuard { items: right, sent: lost };
                    send_batch(inner, left, lost).await;
                    let right = std::mem::take(&mut right_guard.items);
                    send_batch(inner, right, lost).await;
                    return;
                }
                let final_err = if answer_lost && !error.outcome_unknown() { error.after_unknown() } else { error };
                let mut iter = std::mem::take(&mut guard.items).into_iter();
                if let Some(first) = iter.next() {
                    let copies: Vec<Error> = (0..iter.len()).map(|_| clone_batch_error(&final_err)).collect();
                    let _ = first.reply.send(Err(final_err));
                    for (item, copy) in iter.zip(copies) {
                        let _ = item.reply.send(Err(copy));
                    }
                }
            }
        }
    })
}

fn clone_batch_error(error: &Error) -> Error {
    match error {
        Error::Api { code, status, message, request } => {
            Error::Api { code: code.clone(), status: *status, message: message.clone(), request: request.clone() }
        }
        Error::UnexpectedResponse { status, message, request } => {
            Error::UnexpectedResponse { status: *status, message: message.clone(), request: request.clone() }
        }
        Error::Network { sent, request, source } => {
            Error::Network { sent: *sent, request: request.clone(), source: source.to_string().into() }
        }
        Error::InvalidInput(msg) => Error::InvalidInput(msg.clone()),
        Error::Stopped(reason) => Error::Stopped(*reason),
        Error::Decode { what, source } => {
            Error::Network { sent: true, request: "POST /v1/jobs/batch".into(), source: format!("{what}: {source}").into() }
        }
    }
}
