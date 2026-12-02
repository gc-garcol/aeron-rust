//! Rust port of the Aeron cookbook "Step-by-step RFQ server" on the `aeron-rust` release crates.
//!
//! - [`protocol`]: hand-written codecs for the upstream RFQ SBE schema (id 101, version 1).
//! - [`domain`]: the pure RFQ engine (users, instruments, RFQ state machine).
//! - [`service`]: the clustered service that drives the engine from the cluster log.
//! - [`snapshot`]: snapshot encoding of the engine state.
//! - [`admin`]: command parsing and egress formatting for the admin REPL.

pub mod admin;
pub mod domain;
pub mod protocol;
pub mod service;
pub mod snapshot;
