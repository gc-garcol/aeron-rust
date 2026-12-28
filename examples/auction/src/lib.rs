//! Live auctions on Aeron Cluster.
//!
//! - [`domain`]: the auction rules, a pure state machine.
//! - [`protocol`]: messages between the gateway and the cluster, with the caller's trace context.
//! - [`service`]: the clustered service that runs the rules on the cluster log.
//! - [`snapshot`]: the state in cluster snapshots.
//! - [`gateway`]: HTTP and WebSocket for browsers, on one cluster session.
//! - [`standby`]: a copy of the cluster that can take over.
//! - [`telemetry`]: traces, metrics and logs over OTLP.
//! - [`process`]: directories, metrics and signals of the programs.
//! - [`addresses`]: ports and hosts of the example.

pub mod addresses;
pub mod domain;
pub mod gateway;
pub mod process;
pub mod protocol;
pub mod service;
pub mod snapshot;
pub mod standby;
pub mod telemetry;
mod wire;

pub use wire::WireError;
