//! What `spans.rs` has, for a build without the `tracing` feature: nothing happens.

use crate::error::{Error, JobError, Outcome};
use crate::job::NewJob;
use crate::run::JobInfo;

#[derive(Clone, Default)]
pub(crate) struct Tracer;

impl Tracer {
    pub(crate) fn add(&self, _: &mut NewJob) -> Adding {
        Adding
    }

    pub(crate) fn add_all<'a>(&self, _: impl Iterator<Item = &'a mut NewJob>) -> Adding {
        Adding
    }
}

pub(crate) struct Adding;

impl Adding {
    pub(crate) fn ended<'a, T, I: Iterator<Item = &'a str>>(&self, _: &'a Result<T, Error>, _: impl FnOnce(&'a T) -> I) {}
}

#[derive(Default)]
pub(crate) struct Attempt {}

impl Attempt {
    pub(crate) fn start(&self, _: &Tracer, _: &JobInfo, _: &str) {}

    pub(crate) fn inside(&self) -> Inside {
        Inside
    }

    pub(crate) fn step(&self, _: &str) -> Inside {
        Inside
    }

    pub(crate) fn failed(&self, _: &JobError) {}

    pub(crate) fn end(&self, _: Outcome) {}
}

pub(crate) struct Inside;

impl Inside {
    pub(crate) fn run<F: Future>(&self, work: F) -> F {
        work
    }

    pub(crate) fn failed(&self, _: &JobError) {}
}
