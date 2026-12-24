//! Runs against a real server. `SYSTOLE_BIN` is the program, by default `systole` at the root of
//! the repository.
#![allow(clippy::unit_arg, clippy::type_complexity, clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

mod client;
mod crash;
mod harness;
mod outcomes;
mod worker;
mod workflow;
