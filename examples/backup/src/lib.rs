//! Backup, new nodes from a backup and a standby for the cluster of the RFQ example.
//!
//! - `rfq_backup` copies the cluster's log and snapshots, and keeps following them.
//! - `rfq_restore` builds a member from that copy: for a member that lost its disk, or for every
//!   member of a new cluster.
//! - `rfq_standby` ([`standby`]) also runs the RFQ service on the copy, and can take over.
//!
//! The binaries work with the `rfq_node` members on this machine. A backup uses the ports
//! `2024x`, the standby `2025x`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use aeron_cluster::election::ElectionConfig;
use aeron_cluster::node::{BackupStatus, ClusterBackupConfig};
use aeron_cluster::ClusterMember;
use rfq_example::local_cluster::CLUSTER_MEMBERS;

pub mod console;
pub mod standby;

/// The standby as the only member of a cluster of its own.
pub const STANDBY_MEMBERS: &str =
    "0,localhost:20250,localhost:20251,localhost:20252,localhost:20253,localhost:20254";

/// What clients connect to once the standby took over.
pub const STANDBY_INGRESS_ENDPOINTS: &str = "0=localhost:20250";

fn dir(name: &str) -> PathBuf {
    Path::new("target/rfq-example").join(name)
}

/// Directory of the backup, next to the members'.
pub fn backup_dir() -> PathBuf {
    dir("backup")
}

pub fn standby_dir() -> PathBuf {
    dir("standby")
}

fn config(base_dir: &Path, consensus: &str, catchup: &str) -> ClusterBackupConfig {
    let members = ClusterMember::parse(CLUSTER_MEMBERS).expect("valid cluster members");
    let endpoints: Vec<String> = members.into_iter().map(|m| m.consensus_endpoint).collect();
    let mut config = ClusterBackupConfig::new(&endpoints.join(","), base_dir, consensus, catchup);
    // The defaults are an hour and 30 seconds; new snapshots and failures show sooner here.
    config.backup_interval = Duration::from_secs(10);
    config.cool_down_interval = Duration::from_secs(2);
    config
}

/// A backup of the local RFQ cluster.
pub fn backup_config() -> ClusterBackupConfig {
    config(&backup_dir(), "localhost:20241", "localhost:20243")
}

/// A standby for the local RFQ cluster.
pub fn standby_config() -> ClusterBackupConfig {
    config(&standby_dir(), "localhost:20251", "localhost:20253")
}

/// The timeouts of `rfq_node`.
pub fn election_config() -> ElectionConfig {
    ElectionConfig {
        election_timeout_ns: 1_000_000_000,
        leader_heartbeat_timeout_ns: 2_000_000_000,
        startup_canvass_timeout_ns: 5_000_000_000,
        ..ElectionConfig::default()
    }
}

/// One line about a backup.
pub fn describe(s: &BackupStatus) -> String {
    let source = match (s.source_member_id, s.leader_member_id) {
        (None, _) => "none".to_string(),
        (Some(m), leader) if leader == Some(m) => format!("{m} (leader)"),
        (Some(m), _) => format!("{m} (follower)"),
    };
    format!(
        "{:?} source={source} term={} log={} snapshots={}",
        s.state,
        s.leadership_term_id.map_or("-".into(), |t| t.to_string()),
        s.live_log_position,
        s.snapshots.len()
    )
}
