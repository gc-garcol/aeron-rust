//! A standby: a [`ClusterBackup`] that also runs the RFQ service on the log it copies, and can
//! take over as a cluster of its own when the cluster is lost.
//!
//! Aeron's own Cluster Standby is a commercial product and not part of the open source this
//! project ports. This one is a small design on top of the backup's events. It never votes, and
//! the cluster does not wait for it, so what was committed just before a disaster may be missing.
//!
//! The service runs as on a follower: it sees the same log and ends in the same state, while its
//! egress and timer requests go nowhere.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use aeron_cluster::election::Role;
use aeron_cluster::node::{
    BackupState, BackupStatus, BackupView, ClusterBackup, ClusterBackupConfig,
    ClusterBackupEventsListener, ClusterNode, ClusterNodeConfig,
};
use aeron_cluster::service::ClusteredServiceContainer;
use aeron_cluster::snapshot::decode_service_snapshot;
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_sbe::cluster::CloseReason;
use rfq_example::domain::RfqEngine;
use rfq_example::service::RfqService;

/// The member id the service sees, and the standby's once it took over.
const MEMBER_ID: i32 = 0;

/// The RFQ service with its state in reach of other threads.
#[derive(Clone)]
struct SharedRfqService(Arc<Mutex<RfqService>>);

impl SharedRfqService {
    fn with<T>(&self, f: impl FnOnce(&mut RfqService) -> T) -> T {
        f(&mut self.0.lock().expect("rfq service lock"))
    }
}

impl ClusteredService for SharedRfqService {
    fn on_start(&mut self, cluster: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        self.with(|s| s.on_start(cluster, snapshot));
    }
    fn on_session_open(&mut self, cluster: &mut dyn Cluster, session: &ClientSession, t: i64) {
        self.with(|s| s.on_session_open(cluster, session, t));
    }
    fn on_session_close(
        &mut self,
        cluster: &mut dyn Cluster,
        session: &ClientSession,
        t: i64,
        reason: CloseReason,
    ) {
        self.with(|s| s.on_session_close(cluster, session, t, reason));
    }
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        t: i64,
        payload: &[u8],
    ) {
        self.with(|s| s.on_session_message(cluster, session, t, payload));
    }
    fn on_timer_event(&mut self, cluster: &mut dyn Cluster, correlation_id: i64, t: i64) {
        self.with(|s| s.on_timer_event(cluster, correlation_id, t));
    }
    fn on_take_snapshot(&mut self, cluster: &mut dyn Cluster) -> Vec<u8> {
        self.with(|s| s.on_take_snapshot(cluster))
    }
    fn on_role_change(&mut self, role: Role) {
        self.with(|s| s.on_role_change(role));
    }
    fn on_terminate(&mut self, cluster: &mut dyn Cluster) {
        self.with(|s| s.on_terminate(cluster));
    }
}

/// Where the service is in the log, and why it stopped if it did.
#[derive(Debug, Clone, Default)]
pub struct ServiceProgress {
    pub log_position: i64,
    pub error: Option<String>,
}

/// Feeds the copied log to the service.
struct LogFollower {
    service: SharedRfqService,
    container: Option<ClusteredServiceContainer>,
    progress: Arc<Mutex<ServiceProgress>>,
}

impl LogFollower {
    fn follow(&mut self, backup: &mut BackupView<'_>, log_position: i64) -> Result<(), String> {
        let container = match &mut self.container {
            Some(container) => container,
            None => {
                let container = start_service(self.service.clone(), backup)?;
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
        let mut progress = self.progress.lock().expect("progress lock");
        progress.log_position = container.log_position();
        Ok(())
    }
}

/// Starts the service from the latest snapshot copied, else from the start of the log.
fn start_service(
    service: SharedRfqService,
    backup: &mut BackupView<'_>,
) -> Result<ClusteredServiceContainer, String> {
    let mut container = ClusteredServiceContainer::new(MEMBER_ID, 0, Box::new(service));
    let recording_id = backup
        .recording_log()
        .get_latest_snapshot(0)
        .map(|s| s.recording_id);
    match recording_id {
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
    service: SharedRfqService,
    progress: Arc<Mutex<ServiceProgress>>,
}

impl std::fmt::Debug for Standby {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Standby")
            .field("base_dir", &self.base_dir)
            .finish_non_exhaustive()
    }
}

impl Standby {
    /// Starts the backup `config` describes, with the RFQ service on it.
    pub fn launch(mut config: ClusterBackupConfig) -> Self {
        let service = SharedRfqService(Arc::new(Mutex::new(RfqService::new(MEMBER_ID))));
        let progress = Arc::new(Mutex::new(ServiceProgress::default()));
        let base_dir = config.base_dir.clone();
        let (s, p) = (service.clone(), Arc::clone(&progress));
        config.events_listener = Some(Box::new(move || {
            Box::new(LogFollower {
                service: s,
                container: None,
                progress: p,
            })
        }));
        Self {
            backup: ClusterBackup::launch(config),
            base_dir,
            service,
            progress,
        }
    }

    pub fn status(&self) -> BackupStatus {
        self.backup.status()
    }

    pub fn progress(&self) -> ServiceProgress {
        self.progress.lock().expect("progress lock").clone()
    }

    /// Reads the service's state, which is that of the cluster at
    /// [`log_position`](ServiceProgress::log_position).
    pub fn read<T>(&self, f: impl FnOnce(&RfqEngine) -> T) -> T {
        self.service.with(|s| f(s.engine()))
    }

    /// Whether a member of the cluster still answers and sends its log.
    pub fn is_following(&self) -> bool {
        self.status().state == BackupState::BackingUp
    }

    /// Takes over: stops the backup and launches `config`, a member of a new cluster, on the
    /// copy. Make sure the old cluster is really gone; if it still runs there are two clusters
    /// that no longer agree.
    pub fn promote(mut self, mut config: ClusterNodeConfig) -> ClusterNode {
        self.backup.close();
        config.base_dir = self.base_dir;
        config.fresh = false;
        ClusterNode::launch(config)
    }
}
