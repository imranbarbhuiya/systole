#![doc = include_str!("../README.md")]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::indexing_slicing))]

mod client;
mod completer;
mod enqueuer;
mod error;
mod events;
mod job;
mod model;
mod run;
#[cfg(not(feature = "tracing"))]
#[path = "no_spans.rs"]
mod spans;
#[cfg(feature = "tracing")]
mod spans;
mod time;
mod transport;
mod webhook;
mod worker;

pub use client::{Client, ClientBuilder, JobFilter, NewSchedule, QueueSettings};
pub use error::{Code, Error, JobError, JobResult, StopReason};
pub use job::{NewJob, OnDuplicate, When};
pub use model::{
    Attempt, AwaitedJob, Backoff, BackoffKind, Counts, Enqueued, EnqueuedThen, Job, JobDetail, JobState, Json, OnLost, Push, Queue,
    RateLimit, Schedule, Signal, Step,
};
pub use run::{Context, JobInfo};
#[cfg(feature = "tracing")]
pub use spans::TraceContext;
pub use webhook::{PushedJob, Webhook, WebhookError};
pub use worker::{Worker, WorkerBuilder, WorkerError, WorkerErrorKind};
