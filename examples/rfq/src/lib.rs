//! Rust port of the Aeron cookbook "Step-by-step RFQ server" on the `aeron-rust` crates.
//!
//! - [`protocol`]: hand-written codecs for the upstream RFQ SBE schema (id 101, version 1).
//! - [`domain`]: the pure RFQ engine (users, instruments, RFQ state machine).
//! - [`service`]: the clustered service that drives the engine from the cluster log.
//! - [`snapshot`]: snapshot encoding of the engine state.
//! - [`admin`]: command parsing and egress formatting for the admin REPL.
//! - [`http_client`]: a client that takes the same commands over HTTP, for `curl`.
//! - [`dashboard`]: read-only cluster dashboard and member status over HTTP.
//! - [`local_cluster`]: addresses of the local example cluster.
//! - [`backup`]: backups of the local cluster, and members built from them.
//! - [`standby`]: a backup that also runs the service, and can take over.
//! - [`console`]: commands typed into a terminal.

pub mod admin;
pub mod backup;
pub mod console;
pub mod dashboard;
pub mod domain;
pub mod http_client;
pub mod local_cluster;
pub mod protocol;
pub mod service;
pub mod snapshot;
pub mod standby;
