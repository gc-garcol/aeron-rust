//! A backup of the cluster of `dashboard_node`, shown on its dashboard.
//!
//! ```sh
//! cargo run -p aeron-cluster-dashboard --example dashboard_backup
//! ```
//!
//! It keeps its files under `target/dashboard-example/backup`.

use std::path::Path;
use std::time::Duration;

use aeron_cluster::node::{ClusterBackup, ClusterBackupConfig};
use aeron_cluster_dashboard::{BackupDashboard, BackupDashboardConfig};

const CONSENSUS_ENDPOINTS: &str = "localhost:20311,localhost:20321,localhost:20331";

fn main() {
    let mut config = ClusterBackupConfig::new(
        CONSENSUS_ENDPOINTS,
        Path::new("target/dashboard-example/backup"),
        "localhost:20341",
        "localhost:20343",
    );
    // The defaults are an hour and 30 seconds; new snapshots and failures show sooner here.
    config.backup_interval = Duration::from_secs(10);
    config.cool_down_interval = Duration::from_secs(2);
    let backup = ClusterBackup::launch(config);
    let config = BackupDashboardConfig::new("127.0.0.1:20349", "localhost:20349");
    let _dashboard = BackupDashboard::launch(&backup, config).expect("the address is free");
    println!("backup started; see http://localhost:20319");
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
