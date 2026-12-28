//! A standby: a [`ClusterBackup`] that also runs the auctions on the log it copies, and can take
//! over as a cluster of its own when the cluster is lost.
//!
//! Aeron's own Cluster Standby is a commercial product and not part of the open source this
//! project ports. This is the small design of `examples/backup`: it never votes and the cluster
//! does not wait for it, so what was committed just before a disaster may be missing.

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use aeron_cluster::node::{
    BackupState, BackupStatus, BackupView, ClusterBackup, ClusterBackupConfig,
    ClusterBackupEventsListener, ClusterNode, ClusterNodeConfig,
};
use aeron_cluster::service::ClusteredServiceContainer;
use aeron_cluster::snapshot::decode_service_snapshot;
use aeron_cluster_dashboard::{BackupDashboard, BackupDashboardConfig, ServiceProgress};

use crate::domain::Engine;
use crate::service::AuctionService;

/// The standby's member id once it took over.
const MEMBER: i32 = 0;

/// Where the service is in the log, and why it stopped if it did.
#[derive(Debug, Clone, Default)]
pub struct Progress {
    pub log_position: i64,
    pub error: Option<String>,
}

/// Feeds the copied log to the service, which sees it as a follower does: its egress and timer
/// requests go nowhere.
struct LogFollower {
    engine: Arc<Mutex<Engine>>,
    container: Option<ClusteredServiceContainer>,
    progress: Arc<Mutex<Progress>>,
}

impl LogFollower {
    fn follow(&mut self, backup: &mut BackupView<'_>, log_position: i64) -> Result<(), String> {
        let container = match &mut self.container {
            Some(container) => container,
            None => {
                let container = start_service(Arc::clone(&self.engine), backup)?;
                self.container.insert(container)
            }
        };
        if container.log_position() >= log_position {
            return Ok(());
        }
        let log = backup.read_log(container.log_position(), log_position)?;
        // Delivery pauses after a snapshot action, which a member uses to record the snapshot.
        while container.on_committed_log(&log, log_position) > 0 {
            container.take_requests();
            container.take_egress();
        }
        self.progress.lock().expect("progress lock").log_position = container.log_position();
        Ok(())
    }
}

/// Starts the service from the latest snapshot copied, else from the start of the log.
fn start_service(
    engine: Arc<Mutex<Engine>>,
    backup: &mut BackupView<'_>,
) -> Result<ClusteredServiceContainer, String> {
    let service = AuctionService::standby(MEMBER, engine);
    let mut container = ClusteredServiceContainer::new(MEMBER, 0, Box::new(service));
    let recording = backup.recording_log().get_latest_snapshot(0);
    match recording.map(|s| s.recording_id) {
        Some(id) => {
            let snapshot =
                decode_service_snapshot(&backup.read_snapshot(id)?).map_err(|e| e.to_string())?;
            container.start_from(Some(&snapshot));
        }
        None if backup.log_start_position()? == 0 => container.start_from(None),
        None => return Err("the log does not start at 0 and there is no snapshot".into()),
    }
    Ok(container)
}

impl ClusterBackupEventsListener for LogFollower {
    fn on_live_log_progress(&mut self, backup: &mut BackupView<'_>, log_position: i64) {
        let result = self.follow(backup, log_position);
        // The next call tries again.
        self.progress.lock().expect("progress lock").error = result.err();
    }
}

/// A running standby.
pub struct Standby {
    backup: ClusterBackup,
    base_dir: PathBuf,
    engine: Arc<Mutex<Engine>>,
    progress: Arc<Mutex<Progress>>,
}

impl std::fmt::Debug for Standby {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Standby")
            .field("base_dir", &self.base_dir)
            .finish_non_exhaustive()
    }
}

impl Standby {
    /// Starts the backup that `config` describes, with the auctions on it.
    pub fn launch(mut config: ClusterBackupConfig) -> Self {
        let engine = Arc::<Mutex<Engine>>::default();
        let progress = Arc::<Mutex<Progress>>::default();
        let base_dir = config.base_dir.clone();
        let (e, p) = (Arc::clone(&engine), Arc::clone(&progress));
        config.events_listener = Some(Box::new(move || {
            Box::new(LogFollower {
                engine: e,
                container: None,
                progress: p,
            })
        }));
        Self {
            backup: ClusterBackup::launch(config),
            base_dir,
            engine,
            progress,
        }
    }

    pub fn status(&self) -> BackupStatus {
        self.backup.status()
    }

    pub fn progress(&self) -> Progress {
        self.progress.lock().expect("progress lock").clone()
    }

    /// Shows the standby on the dashboards of the cluster.
    pub fn serve_dashboard(&self, config: BackupDashboardConfig) -> io::Result<BackupDashboard> {
        let progress = Arc::clone(&self.progress);
        let service = move || {
            let p = progress.lock().expect("progress lock").clone();
            ServiceProgress {
                log_position: p.log_position,
                error: p.error,
            }
        };
        let config = BackupDashboardConfig {
            service: Some(Arc::new(service)),
            ..config
        };
        BackupDashboard::launch(&self.backup, config)
    }

    /// Reads the state, which is the cluster's at [`Progress::log_position`].
    pub fn read<T>(&self, f: impl FnOnce(&Engine) -> T) -> T {
        f(&self.engine.lock().expect("engine lock"))
    }

    /// Whether a member of the cluster still sends its log.
    pub fn is_following(&self) -> bool {
        self.status().state == BackupState::BackingUp
    }

    /// Takes over: stops the backup and launches `config`, a member of a new cluster, on the
    /// copy. If the old cluster still runs, there are then two that no longer agree.
    pub fn promote(mut self, mut config: ClusterNodeConfig) -> ClusterNode {
        self.backup.close();
        config.base_dir = self.base_dir;
        config.fresh = false;
        ClusterNode::launch(config)
    }
}
