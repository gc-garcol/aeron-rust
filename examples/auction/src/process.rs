//! What the programs that hold a copy of the log share: directories, timeouts, metrics, signals.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{BackupState, BackupStatus, NodeMonitor, NodeStatus};
use aeron_cluster_dashboard::BackupDashboardConfig;

use crate::telemetry::meter;

/// A directory in `AUCTION_DIR`, by default `target/auction-example`: `member-<id>`, `backup` or
/// `standby`.
pub fn data_dir(name: &str) -> PathBuf {
    std::env::var_os("AUCTION_DIR")
        .map_or_else(|| PathBuf::from("target/auction-example"), PathBuf::from)
        .join(name)
}

/// `port` on the address of `AUCTION_BIND`, by default on localhost only.
pub fn bind_to(port: u16) -> String {
    let host = std::env::var("AUCTION_BIND").unwrap_or_else(|_| "127.0.0.1".into());
    format!("{host}:{port}")
}

/// Serves a backup or the standby at `address`, its `host:port` for the dashboards.
pub fn backup_dashboard(address: &str) -> BackupDashboardConfig {
    let port = address.rsplit(':').next().and_then(|p| p.parse().ok());
    BackupDashboardConfig::new(&bind_to(port.unwrap_or(0)), address)
}

pub fn election_config() -> ElectionConfig {
    ElectionConfig {
        election_timeout_ns: 1_000_000_000,
        leader_heartbeat_timeout_ns: 2_000_000_000,
        startup_canvass_timeout_ns: 5_000_000_000,
        ..ElectionConfig::default()
    }
}

/// Set on Ctrl-C and on SIGTERM.
pub fn stop_signal() -> Result<Arc<AtomicBool>, String> {
    let stop = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&stop);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    std::thread::spawn(move || {
        runtime.block_on(crate::gateway::stopped());
        set.store(true, Ordering::Release);
    });
    Ok(stop)
}

/// The state of a member as metrics, read when they are exported.
pub fn observe_member(monitor: &NodeMonitor) {
    let gauge = |name: &'static str, description: &'static str, read: fn(&NodeStatus) -> i64| {
        let monitor = monitor.clone();
        meter()
            .i64_observable_gauge(name)
            .with_description(description)
            .with_callback(move |o| o.observe(read(&monitor.status()), &[]))
            .build();
    };
    gauge("aeron.cluster.leader", "1 on the leader", |s| {
        i64::from(s.role == Some(Role::Leader) && s.election_state.is_none())
    });
    gauge("aeron.cluster.electing", "1 during an election", |s| {
        i64::from(s.election_state.is_some())
    });
    gauge("aeron.cluster.term", "Leadership term", |s| {
        s.leadership_term_id
    });
    gauge(
        "aeron.cluster.commit.position",
        "Log bytes committed by the cluster, as this member knows",
        |s| s.commit_position,
    );
    gauge(
        "aeron.cluster.append.position",
        "Log bytes this member has recorded",
        |s| s.append_position,
    );
    gauge("aeron.cluster.sessions", "Open client sessions", |s| {
        s.sessions as i64
    });
}

/// The state of a backup or standby as metrics.
pub fn observe_backup(status: impl Fn() -> BackupStatus + Send + Sync + 'static) {
    let status = Arc::new(status);
    let position = Arc::clone(&status);
    meter()
        .i64_observable_gauge("aeron.backup.log.position")
        .with_description("Log bytes copied from the cluster")
        .with_callback(move |o| o.observe(position().live_log_position, &[]))
        .build();
    meter()
        .i64_observable_gauge("aeron.backup.following")
        .with_description("1 while a member sends its log")
        .with_callback(move |o| {
            o.observe(i64::from(status().state == BackupState::BackingUp), &[]);
        })
        .build();
}
