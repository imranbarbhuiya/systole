#![doc = include_str!("../README.md")]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::indexing_slicing))]

mod client;
mod completer;
mod error;
mod events;
mod job;
mod model;
mod run;
mod time;
mod transport;
mod webhook;
mod worker;

pub use client::{Client, ClientBuilder, JobFilter, NewSchedule, QueueSettings};
pub use error::{Code, Error, JobError, JobResult, StopReason};
pub use job::NewJob;
pub use model::{
    Attempt, Backoff, BackoffKind, Counts, Enqueued, Job, JobDetail, JobState, Json, Push, Queue, RateLimit, Schedule, Signal, Step,
};
pub use run::{Context, JobInfo};
pub use webhook::{PushedJob, Webhook, WebhookError};
pub use worker::{Worker, WorkerBuilder, WorkerError, WorkerErrorKind};
