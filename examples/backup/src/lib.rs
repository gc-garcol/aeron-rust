//! Backup and new nodes from a backup for the cluster of the RFQ example.
//!
//! - `rfq_backup` copies the cluster's log and snapshots, and keeps following them.
//! - `rfq_restore` builds a member from that copy: for a member that lost its disk, or for every
//!   member of a new cluster.
//!
//! The binaries work with the `rfq_node` members on this machine. A backup uses the ports
//! `2024x`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use aeron_cluster::node::{BackupStatus, ClusterBackupConfig};
use aeron_cluster::ClusterMember;
use rfq_example::local_cluster::CLUSTER_MEMBERS;

pub mod console;

fn dir(name: &str) -> PathBuf {
    Path::new("target/rfq-example").join(name)
}

/// Directory of the backup, next to the members'.
pub fn backup_dir() -> PathBuf {
    dir("backup")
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
