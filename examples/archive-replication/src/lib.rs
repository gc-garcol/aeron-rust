//! Rust version of the Aeron cookbook's [archive replication sample]: a backup replicates the
//! recording of the archive host, and a client that has read part of it from the host goes on
//! from the backup, with no number lost or repeated.
//!
//! The host is the one of the multi-host example.
//!
//! - [`backup`]: an archive that replicates the recording of the host.
//! - [`client`]: the client that switches from the host to the backup.
//!
//! [archive replication sample]: https://aeron.io/docs/aeron-archive/replication-sample/

pub mod backup;
pub mod client;

/// Port on which the backup takes requests. On one machine it cannot be the port of the host.
pub const BACKUP_CONTROL_PORT: u16 = 17010;
