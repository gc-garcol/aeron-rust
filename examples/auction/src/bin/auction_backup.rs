//! Copies the log and snapshots of the auction cluster to `target/auction-example/backup` and
//! keeps following them. Continues where it stopped when started again.

use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::time::Duration;

use aeron_cluster::node::ClusterBackup;
use aeron_cluster_dashboard::BackupDashboard;
use auction_example::addresses::Addresses;
use auction_example::process::{backup_dashboard, data_dir, observe_backup, stop_signal};
use auction_example::telemetry;

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let addresses = Addresses::from_env()?;
    let config = addresses.backup(&data_dir("backup"));
    let _telemetry = telemetry::init("auction-backup", "backup")?;
    let mut backup = ClusterBackup::launch(config);
    let config = backup_dashboard(&addresses.backup_dashboard());
    // The backup works without it.
    let _dashboard = BackupDashboard::launch(&backup, config)
        .inspect_err(|e| tracing::warn!("not on the dashboard: {e}"));
    let stop = stop_signal()?;
    // `ClusterBackup` is not shared between threads; the metrics read a copy of its status.
    let status = std::sync::Arc::new(Mutex::new(backup.status()));
    let for_metrics = std::sync::Arc::clone(&status);
    observe_backup(move || for_metrics.lock().expect("status lock").clone());
    let mut last = None;
    while !stop.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(200));
        let s = backup.status();
        let now = (s.state, s.source_member_id, s.snapshots.len());
        if last != Some(now) {
            tracing::info!(
                source = s.source_member_id,
                log = s.live_log_position,
                snapshots = s.snapshots.len(),
                "backup: {:?}",
                s.state
            );
            last = Some(now);
        }
        *status.lock().expect("status lock") = s;
    }
    backup.close();
    let log = backup.status().live_log_position;
    tracing::info!(log, "backup stopped");
    Ok(())
}
