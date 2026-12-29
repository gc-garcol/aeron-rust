//! Cluster backup (`ClusterBackup`, `ClusterBackupAgent` at 1.53.0): a process beside the
//! cluster that keeps a copy of its committed log and snapshots in an archive of its own.
//!
//! The backup asks a member with a BackupQuery on the consensus stream, copies the snapshots it
//! does not have yet from that member's archive, records a replay of the member's log bounded by
//! its commit position, and lists all of it in a Recording_Log. It then follows the live log and
//! asks again after [`backup_interval`](ClusterBackupConfig::backup_interval) for new snapshots
//! and leadership terms. When something fails it starts over, with another member if need be; the
//! log continues where the local recording ends. The backup never votes and the cluster does not
//! wait for it.
//!
//! The directories have the layout of a member's, so a member can start from them.
//!
//! Differences to upstream: the backup runs its own driver and archive, connecting to a member's
//! archive blocks the backup's own thread, and the catch-up endpoint needs a fixed port (upstream
//! resolves a wildcard port with channel tags, which the Rust driver does not support).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use aeron_agrona::counters::AtomicCounter;
use aeron_archive_client::{
    AeronArchive, ArchiveClientContext, CredentialsSupplier, NullCredentialsSupplier,
    RecordingSignal, ReplayParams, ReplicationParams, SourceLocation,
};
use aeron_client::{Aeron, Context, ExclusivePublication, Subscription};
use aeron_protocol::counter_types::{
    CLUSTER_BACKUP_LIVE_LOG_POSITION_TYPE_ID, CLUSTER_BACKUP_QUERY_DEADLINE_TYPE_ID,
    CLUSTER_BACKUP_STATE_TYPE_ID,
};
use aeron_sbe::cluster::{
    BackupQuery, BackupResponse, ChallengeResponse, EventCode, Message, SessionEvent,
};

use super::backend::{ARCHIVE_CONTROL_STREAM_ID, LOG_STREAM_ID};
use super::recordings::{self, Descriptor};
use super::{allocate_counter, launch_archive, launch_driver, now_ns, poll_bytes, ErrorRecord};
use crate::cluster_member::{set_is_leader, ClusterMember, NULL_POSITION};
use crate::consensus::{ConsensusMessage, CONSENSUS_STREAM_ID_DEFAULT, SEND_ATTEMPTS};
use crate::consensus_module::CLIENT_PROTOCOL_SEMANTIC_VERSION;
use crate::recording_log::{RecordingLog, Snapshot, CONSENSUS_MODULE_SERVICE_ID, NULL_VALUE};

/// States of a backup (`ClusterBackup.State`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BackupState {
    /// Asking a member what there is to copy.
    #[default]
    BackupQuery,
    /// Copying snapshots.
    SnapshotRetrieve,
    /// Starting to record the log.
    LiveLogRecord,
    /// Starting the member's replay of the log.
    LiveLogReplay,
    UpdateRecordingLog,
    /// Following the live log.
    BackingUp,
    /// Something failed; starts over after the cool down interval.
    ResetBackup,
    Closed,
}

impl BackupState {
    /// Counter value.
    pub fn code(self) -> i64 {
        self as i64
    }
}

/// Which members to copy from (`ClusterBackup.SourceType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SourceType {
    #[default]
    Any,
    Leader,
    Follower,
}

impl SourceType {
    /// `LogSourceValidator.isAcceptable`.
    fn is_acceptable(self, leader_member_id: i32, member_id: i32) -> bool {
        match self {
            Self::Any => true,
            Self::Leader => leader_member_id != -1 && leader_member_id == member_id,
            Self::Follower => leader_member_id == -1 || leader_member_id != member_id,
        }
    }
}

/// Where a new backup starts copying the log (`ClusterBackup.Configuration.ReplayStart`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplayStart {
    /// The start of the member's log.
    #[default]
    Beginning,
    /// The latest snapshot.
    LatestSnapshot,
}

/// Follows a backup's progress (`ClusterBackupEventsListener`); called on the backup's thread.
pub trait ClusterBackupEventsListener {
    fn on_backup_query(&mut self) {}
    fn on_possible_failure(&mut self, _error: &str) {}
    fn on_backup_response(
        &mut self,
        _members: &[ClusterMember],
        _log_source: &ClusterMember,
        _snapshots_to_retrieve: &[Snapshot],
    ) {
    }
    fn on_updated_recording_log(
        &mut self,
        _backup: &mut BackupView<'_>,
        _snapshots_retrieved: &[Snapshot],
    ) {
    }
    /// The log is recorded up to `log_position`; all of it is committed.
    fn on_live_log_progress(&mut self, _backup: &mut BackupView<'_>, _log_position: i64) {}
}

/// Creates the listener on the backup's thread, so it can own what stays on one thread, such as a
/// [`ClusteredServiceContainer`](crate::service::ClusteredServiceContainer).
pub type EventsListenerSupplier = Box<dyn FnOnce() -> Box<dyn ClusterBackupEventsListener> + Send>;

/// What a backup holds, for its [`ClusterBackupEventsListener`].
pub struct BackupView<'a> {
    archive: AeronArchive<'a>,
    archive_dir: PathBuf,
    recording_log: RecordingLog,
    live_log_recording_id: i64,
    descriptors: HashMap<i64, Descriptor>,
}

impl std::fmt::Debug for BackupView<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupView")
            .field("live_log_recording_id", &self.live_log_recording_id)
            .finish_non_exhaustive()
    }
}

impl BackupView<'_> {
    pub fn recording_log(&self) -> &RecordingLog {
        &self.recording_log
    }

    /// The descriptor of a recording; what reading needs of it does not change.
    fn descriptor(&mut self, recording_id: i64) -> Result<Descriptor, String> {
        if let Some(d) = self.descriptors.get(&recording_id) {
            return Ok(*d);
        }
        let d = recordings::describe(&mut self.archive, recording_id)?;
        self.descriptors.insert(recording_id, d);
        Ok(d)
    }

    /// Where the copy of the log starts.
    pub fn log_start_position(&mut self) -> Result<i64, String> {
        Ok(self.descriptor(self.live_log_recording_id)?.start_position)
    }

    /// Log messages in `[from, to)` as `(position after the message, message)`. Both must be
    /// positions the backup reported or read, i.e. boundaries of messages.
    pub fn read_log(&mut self, from: i64, to: i64) -> Result<Vec<(i64, Vec<u8>)>, String> {
        let d = self.descriptor(self.live_log_recording_id)?;
        if from < d.start_position {
            return Err(format!(
                "position {from} is before the start of the copied log at {}",
                d.start_position
            ));
        }
        self.read(self.live_log_recording_id, &d, from, to)
    }

    /// The fragments of a snapshot recording, see [`crate::snapshot::decode_service_snapshot`].
    pub fn read_snapshot(&mut self, recording_id: i64) -> Result<Vec<Vec<u8>>, String> {
        let d = self.descriptor(recording_id)?;
        if d.stop_position < 0 {
            return Err(format!("snapshot recording {recording_id} is not complete"));
        }
        let messages = self.read(recording_id, &d, d.start_position, d.stop_position)?;
        Ok(messages.into_iter().map(|(_, m)| m).collect())
    }

    fn read(
        &self,
        recording_id: i64,
        d: &Descriptor,
        from: i64,
        to: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>, String> {
        match recordings::read_messages(&self.archive_dir, recording_id, d, from, to) {
            (messages, None) => Ok(messages),
            (_, Some(error)) => Err(error),
        }
    }
}

/// Backup configuration (`ClusterBackup.Context`, subset) with upstream's defaults.
pub struct ClusterBackupConfig {
    /// `host:port,...` of the members' consensus endpoints.
    pub cluster_consensus_endpoints: String,
    /// Holds `aeron/`, `archive/` and `cluster/`; the archive continues what is there.
    pub base_dir: PathBuf,
    /// Where members send responses to. The port may be 0.
    pub consensus_endpoint: String,
    /// Where the source member replays its log to. Needs a fixed port; snapshots and archive
    /// responses are received on ports of the same host the system picks.
    pub catchup_endpoint: String,
    pub source_type: SourceType,
    pub initial_replay_start: ReplayStart,
    /// Time between queries for new snapshots and terms while backing up.
    pub backup_interval: Duration,
    /// After this time without an answer another member is asked.
    pub response_timeout: Duration,
    /// A backup that makes no progress for this long starts over.
    pub progress_timeout: Duration,
    /// Pause before starting over.
    pub cool_down_interval: Duration,
    /// Credentials for the members' consensus modules and archives.
    pub credentials_supplier: Arc<dyn Fn() -> Box<dyn CredentialsSupplier> + Send + Sync>,
    pub events_listener: Option<EventsListenerSupplier>,
}

impl std::fmt::Debug for ClusterBackupConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterBackupConfig")
            .field(
                "cluster_consensus_endpoints",
                &self.cluster_consensus_endpoints,
            )
            .field("base_dir", &self.base_dir)
            .field("catchup_endpoint", &self.catchup_endpoint)
            .field("source_type", &self.source_type)
            .finish_non_exhaustive()
    }
}

impl ClusterBackupConfig {
    pub fn new(
        cluster_consensus_endpoints: &str,
        base_dir: &Path,
        consensus_endpoint: &str,
        catchup_endpoint: &str,
    ) -> Self {
        Self {
            cluster_consensus_endpoints: cluster_consensus_endpoints.to_string(),
            base_dir: base_dir.to_path_buf(),
            consensus_endpoint: consensus_endpoint.to_string(),
            catchup_endpoint: catchup_endpoint.to_string(),
            source_type: SourceType::default(),
            initial_replay_start: ReplayStart::default(),
            backup_interval: Duration::from_secs(60 * 60),
            response_timeout: Duration::from_secs(5),
            progress_timeout: Duration::from_secs(10),
            cool_down_interval: Duration::from_secs(30),
            credentials_supplier: Arc::new(|| Box::new(NullCredentialsSupplier)),
            events_listener: None,
        }
    }
}

/// What a running backup reports.
#[derive(Debug, Clone, Default)]
pub struct BackupStatus {
    pub started: bool,
    pub state: BackupState,
    /// The member the backup copies from.
    pub source_member_id: Option<i32>,
    /// The leader, as the source member said when it was last asked.
    pub leader_member_id: Option<i32>,
    /// The log is copied up to here.
    pub live_log_position: i64,
    /// Last leadership term in the backup's Recording_Log.
    pub leadership_term_id: Option<i64>,
    /// `(leadership term, log position)` of the consensus module snapshots held.
    pub snapshots: Vec<(i64, i64)>,
    pub errors: Vec<String>,
    /// The latest errors with their times, oldest first; one that repeats is a single record.
    pub error_records: Vec<ErrorRecord>,
    /// All errors since the start.
    pub error_count: u64,
    /// When the backup started, in milliseconds since 1970.
    pub started_ms: i64,
    /// When this was written; it gets old when the backup hangs.
    pub updated_ms: i64,
}

impl BackupStatus {
    fn record_error(&mut self, now_ms: i64, error: String) {
        self.error_count += 1;
        ErrorRecord::add(&mut self.error_records, now_ms, error.clone());
        self.errors.push(error);
        let n = self.errors.len();
        if n > 1000 {
            self.errors.drain(..n - 1000);
        }
    }
}

fn now_ms() -> i64 {
    now_ns() / 1_000_000
}

/// Watches a backup from anywhere, also after the [`ClusterBackup`] was closed.
#[derive(Clone)]
pub struct BackupMonitor(Arc<Mutex<BackupStatus>>);

impl std::fmt::Debug for BackupMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupMonitor").finish_non_exhaustive()
    }
}

impl BackupMonitor {
    pub fn status(&self) -> BackupStatus {
        self.0.lock().expect("status lock").clone()
    }
}

/// A running backup; stops when dropped. Its directories stay.
pub struct ClusterBackup {
    stop: Arc<AtomicBool>,
    monitor: BackupMonitor,
    handle: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for ClusterBackup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterBackup").finish_non_exhaustive()
    }
}

impl ClusterBackup {
    /// Starts the backup on a new thread; returns once its driver and archive are up (or
    /// failed, see [`status`](Self::status)).
    pub fn launch(config: ClusterBackupConfig) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let status = Arc::new(Mutex::new(BackupStatus {
            started_ms: now_ms(),
            updated_ms: now_ms(),
            ..BackupStatus::default()
        }));
        let (s, st) = (Arc::clone(&stop), Arc::clone(&status));
        let handle = thread::Builder::new()
            .name("cluster-backup".into())
            .spawn(move || {
                let result = run(config, &s, &st);
                let mut status = st.lock().expect("status lock");
                if let Err(e) = result {
                    status.record_error(now_ms(), format!("backup failed: {e}"));
                }
                status.state = BackupState::Closed;
                status.started = true;
            })
            .expect("backup thread starts");
        let backup = Self {
            stop,
            monitor: BackupMonitor(status),
            handle: Some(handle),
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        while !backup.status().started && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        backup
    }

    pub fn status(&self) -> BackupStatus {
        self.monitor.status()
    }

    /// A handle to watch the backup with from elsewhere.
    pub fn monitor(&self) -> BackupMonitor {
        self.monitor.clone()
    }

    /// Stops the backup; it continues from its directories when launched again.
    pub fn close(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ClusterBackup {
    fn drop(&mut self) {
        self.close();
    }
}

fn run(
    mut config: ClusterBackupConfig,
    stop: &AtomicBool,
    status: &Mutex<BackupStatus>,
) -> Result<(), String> {
    let host = match config.catchup_endpoint.rsplit_once(':') {
        Some((host, port)) if port != "0" => host.to_string(),
        _ => {
            return Err(format!(
                "the catch-up endpoint needs a host and a fixed port: '{}'",
                config.catchup_endpoint
            ))
        }
    };
    let aeron_dir = config.base_dir.join("aeron");
    let archive_dir = config.base_dir.join("archive");
    let cluster_dir = config.base_dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).map_err(|e| e.to_string())?;
    let listener = config.events_listener.take().map(|create| create());
    let mut driver = launch_driver(&aeron_dir, &[])?;
    let replication_channel = format!("aeron:udp?endpoint={host}:0");
    let mut archive = launch_archive(
        &archive_dir,
        &aeron_dir,
        None,
        &replication_channel,
        None,
        Duration::from_micros(100),
    )?;

    let result = (|| -> Result<(), String> {
        let mut ctx = Context::new(&aeron_dir);
        ctx.idle_sleep = Duration::from_millis(1);
        let aeron = Aeron::connect(ctx).map_err(|e| e.to_string())?;
        let mut agent = Agent::new(
            &aeron,
            &config,
            replication_channel,
            archive_dir.clone(),
            &cluster_dir,
            listener,
        )?;
        agent.report(status);
        let mut last_status = Instant::now();
        while !stop.load(Ordering::Acquire) {
            let work = agent.do_work();
            if last_status.elapsed() >= Duration::from_millis(10) {
                last_status = Instant::now();
                agent.report(status);
            }
            if work == 0 {
                thread::sleep(Duration::from_millis(1));
            }
        }
        agent.reset();
        agent.report(status);
        Ok(())
    })();
    archive.close();
    driver.close();
    result
}

/// The consensus endpoints and the publication to the one being asked (`PublicationGroup`).
struct PublicationGroup {
    endpoints: Vec<String>,
    cursor: usize,
    /// Not asked again as long as there are others: it is not the source type wanted.
    excluded: Option<usize>,
    current: Option<ExclusivePublication>,
}

impl PublicationGroup {
    fn new(endpoints: &str) -> Result<Self, String> {
        let endpoints: Vec<String> = endpoints
            .split(',')
            .map(|e| e.trim().to_string())
            .filter(|e| !e.is_empty())
            .collect();
        if endpoints.is_empty() {
            return Err("no cluster consensus endpoints".into());
        }
        // Backups start with different members, as upstream's shuffle.
        let cursor = super::now_ns() as usize / 1000 % endpoints.len();
        Ok(Self {
            endpoints,
            cursor,
            excluded: None,
            current: None,
        })
    }

    fn close(&mut self) {
        if let Some(p) = self.current.take() {
            p.close();
        }
    }

    fn next(&mut self, aeron: &Aeron) -> Result<(), String> {
        self.close();
        self.cursor = (self.cursor + 1) % self.endpoints.len();
        if Some(self.cursor) == self.excluded {
            self.cursor = (self.cursor + 1) % self.endpoints.len();
        }
        let channel = format!(
            "aeron:udp?endpoint={}|term-length=64k",
            self.endpoints[self.cursor]
        );
        let publication = aeron
            .add_exclusive_publication(&channel, CONSENSUS_STREAM_ID_DEFAULT)
            .map_err(|e| e.to_string())?;
        self.current = Some(publication);
        Ok(())
    }

    fn close_and_exclude_current(&mut self) {
        self.excluded = Some(self.cursor);
        self.close();
    }

    fn is_connected(&self) -> bool {
        self.current.as_ref().is_some_and(|p| p.is_connected())
    }

    fn send(&mut self, message: &ConsensusMessage) -> bool {
        let bytes = message.encode();
        self.current.as_mut().is_some_and(|p| {
            (0..SEND_ATTEMPTS).any(|_| matches!(p.offer(&bytes), Ok(r) if r.is_success()))
        })
    }
}

/// The replication of one snapshot recording (`RecordingReplication`).
struct SnapshotReplication {
    id: i64,
    recording_id: i64,
    position: i64,
    synced: bool,
    ended: bool,
    progress_deadline: Instant,
}

/// A leadership term for the Recording_Log.
#[derive(Debug, Clone, Copy)]
struct Term {
    leadership_term_id: i64,
    term_base_log_position: i64,
}

struct Agent<'a> {
    aeron: &'a Aeron,
    config: &'a ClusterBackupConfig,
    replication_channel: String,
    listener: Option<Box<dyn ClusterBackupEventsListener>>,
    credentials: Box<dyn CredentialsSupplier>,
    view: BackupView<'a>,
    consensus: Subscription,
    members: PublicationGroup,
    cluster_archive: Option<AeronArchive<'a>>,
    state_counter: AtomicCounter<'static>,
    live_log_position: AtomicCounter<'static>,
    next_query_deadline_ms: AtomicCounter<'static>,

    state: BackupState,
    log_source: Option<ClusterMember>,
    leader_member_id: Option<i32>,
    /// The query, or the challenge response, an answer is expected to.
    correlation_id: Option<i64>,
    snapshots_to_retrieve: Vec<Snapshot>,
    snapshots_retrieved: Vec<Snapshot>,
    snapshot_replication: Option<SnapshotReplication>,
    /// The source's last term, unless its log was known already (`leaderLogEntry`).
    log_term: Option<Term>,
    /// The source's last term, unless the Recording_Log ends with it (`leaderLastTermEntry`).
    last_term: Option<Term>,
    cluster_log_recording_id: i64,
    commit_position_counter_id: i32,
    catchup_channel: String,
    live_log_subscription_id: Option<i64>,
    live_log_replay_session_id: Option<i64>,
    live_log_counter_id: Option<i32>,
    last_query: Option<Instant>,
    last_progress: Instant,
    next_query: Instant,
    cool_down_deadline: Option<Instant>,
    errors: Vec<String>,
}

impl<'a> Agent<'a> {
    fn new(
        aeron: &'a Aeron,
        config: &'a ClusterBackupConfig,
        replication_channel: String,
        archive_dir: PathBuf,
        cluster_dir: &Path,
        listener: Option<Box<dyn ClusterBackupEventsListener>>,
    ) -> Result<Self, String> {
        let consensus = aeron
            .add_subscription(
                &format!("aeron:udp?endpoint={}", config.consensus_endpoint),
                CONSENSUS_STREAM_ID_DEFAULT,
            )
            .map_err(|e| e.to_string())?;
        let archive = AeronArchive::connect(aeron, ArchiveClientContext::default())
            .map_err(|e| e.to_string())?;
        let recording_log = RecordingLog::open(cluster_dir, true).map_err(|e| e.to_string())?;
        let now = Instant::now();
        Ok(Self {
            aeron,
            config,
            replication_channel,
            listener,
            credentials: (config.credentials_supplier)(),
            view: BackupView {
                archive,
                archive_dir,
                live_log_recording_id: recording_log.find_last_term_recording_id(),
                recording_log,
                descriptors: HashMap::new(),
            },
            consensus,
            members: PublicationGroup::new(&config.cluster_consensus_endpoints)?,
            cluster_archive: None,
            state_counter: allocate_counter(
                aeron,
                CLUSTER_BACKUP_STATE_TYPE_ID,
                "Cluster Backup State",
            )?,
            live_log_position: allocate_counter(
                aeron,
                CLUSTER_BACKUP_LIVE_LOG_POSITION_TYPE_ID,
                "Cluster Backup Live Log Position",
            )?,
            next_query_deadline_ms: allocate_counter(
                aeron,
                CLUSTER_BACKUP_QUERY_DEADLINE_TYPE_ID,
                "Cluster Backup Next Query Deadline (ms)",
            )?,
            state: BackupState::BackupQuery,
            log_source: None,
            leader_member_id: None,
            correlation_id: None,
            snapshots_to_retrieve: Vec::new(),
            snapshots_retrieved: Vec::new(),
            snapshot_replication: None,
            log_term: None,
            last_term: None,
            cluster_log_recording_id: NULL_VALUE,
            commit_position_counter_id: -1,
            catchup_channel: String::new(),
            live_log_subscription_id: None,
            live_log_replay_session_id: None,
            live_log_counter_id: None,
            last_query: None,
            last_progress: now,
            next_query: now,
            cool_down_deadline: None,
            errors: Vec::new(),
        })
    }

    fn report(&mut self, status: &Mutex<BackupStatus>) {
        let mut st = status.lock().expect("status lock");
        st.started = true;
        st.state = self.state;
        st.source_member_id = self.log_source.as_ref().map(|m| m.id);
        st.leader_member_id = self.leader_member_id;
        st.live_log_position = self.live_log_position.get();
        let log = &self.view.recording_log;
        st.leadership_term_id = log.find_last_term().map(|t| t.leadership_term_id);
        st.snapshots = log
            .entries()
            .iter()
            .filter(|e| e.is_valid && Snapshot::from(*e).service_id == CONSENSUS_MODULE_SERVICE_ID)
            .filter(|e| e.entry_type == crate::recording_log::ENTRY_TYPE_SNAPSHOT)
            .map(|e| (e.leadership_term_id, e.log_position))
            .collect();
        st.updated_ms = now_ms();
        for error in self.errors.drain(..) {
            st.record_error(now_ms(), error);
        }
    }

    fn enter(&mut self, state: BackupState) {
        if state == BackupState::BackupQuery {
            if let Some(l) = self.listener.as_mut() {
                l.on_backup_query();
            }
        }
        self.state_counter.set_ordered(state.code());
        self.state = state;
        self.correlation_id = None;
    }

    fn progress(&mut self) {
        self.last_progress = Instant::now();
    }

    /// Reports a failure and starts over.
    fn fail(&mut self, error: String) {
        if let Some(l) = self.listener.as_mut() {
            l.on_possible_failure(&error);
        }
        self.errors.push(error);
        self.enter(BackupState::ResetBackup);
    }

    fn do_work(&mut self) -> usize {
        match self.try_work() {
            Ok(work) => {
                // The recording is active or something else has to happen in time.
                if self.live_log_counter_id.is_none()
                    && self.last_progress.elapsed() > self.config.progress_timeout
                {
                    self.fail("progress has stalled".into());
                }
                work
            }
            Err(e) => {
                self.fail(e);
                1
            }
        }
    }

    fn try_work(&mut self) -> Result<usize, String> {
        if self.state == BackupState::ResetBackup {
            // Whatever still arrives belongs to what is being given up.
            let _ = self.view.archive.poll_for_error_response();
            self.view.archive.poll_for_recording_signals(|_| {});
            poll_bytes(&self.consensus, 10);
            return Ok(self.reset_backup());
        }
        let mut work = self.poll_archives()?;
        for bytes in poll_bytes(&self.consensus, 10) {
            work += 1;
            match Message::decode(&bytes) {
                Ok(Message::BackupResponse(r)) => self.on_backup_response(r)?,
                Ok(Message::SessionEvent(e)) => self.on_session_event(e)?,
                Ok(Message::Challenge(c)) => {
                    let encoded_credentials = self.credentials.on_challenge(&c.encoded_challenge);
                    let correlation_id = self.aeron.next_correlation_id();
                    self.correlation_id = Some(correlation_id);
                    self.members
                        .send(&ConsensusMessage::ChallengeResponse(ChallengeResponse {
                            correlation_id,
                            cluster_session_id: c.cluster_session_id,
                            encoded_credentials,
                        }));
                }
                _ => {}
            }
        }
        work += match self.state {
            BackupState::BackupQuery => self.backup_query()?,
            BackupState::SnapshotRetrieve => self.snapshot_retrieve()?,
            BackupState::LiveLogRecord => self.live_log_record()?,
            BackupState::LiveLogReplay => self.live_log_replay()?,
            BackupState::UpdateRecordingLog => self.update_recording_log()?,
            BackupState::BackingUp => self.backing_up(),
            BackupState::ResetBackup | BackupState::Closed => 0,
        };
        Ok(work)
    }

    /// Errors and signals of both archives, and whether the log is still being recorded
    /// (`slowTick`, `onUnavailableCounter`).
    fn poll_archives(&mut self) -> Result<usize, String> {
        if let Some(error) = self.view.archive.poll_for_error_response() {
            return Err(format!("backup archive: {error}"));
        }
        let mut signals = Vec::new();
        let work = self
            .view
            .archive
            .poll_for_recording_signals(|s| signals.push(s.clone()));
        for s in signals {
            let Some(r) = self
                .snapshot_replication
                .as_mut()
                .filter(|r| r.id == s.correlation_id)
            else {
                continue;
            };
            match s.signal {
                RecordingSignal::Sync => r.synced = true,
                RecordingSignal::ReplicateEnd => r.ended = true,
                RecordingSignal::Delete => {
                    return Err("snapshot recording was deleted during replication".into())
                }
                _ => {}
            }
            if s.recording_id != NULL_VALUE {
                r.recording_id = s.recording_id;
            }
        }
        if let Some(archive) = self.cluster_archive.as_mut() {
            if let Some(error) = archive.poll_for_error_response() {
                return Err(format!("cluster archive: {error}"));
            }
        }
        if let Some(id) = self.live_log_counter_id {
            let counters = self.aeron.counters_reader();
            if !recordings::is_active(&counters, id, self.view.live_log_recording_id) {
                self.live_log_counter_id = None;
                return Err("the log is no longer received".into());
            }
        }
        Ok(work)
    }

    fn on_session_event(&mut self, e: SessionEvent) -> Result<(), String> {
        if self.correlation_id != Some(e.correlation_id) {
            return Ok(());
        }
        match e.code {
            EventCode::Error | EventCode::AuthenticationRejected => {
                Err(format!("{:?}: {}", e.code, e.detail))
            }
            EventCode::Redirect => {
                self.members.close_and_exclude_current();
                self.enter(BackupState::ResetBackup);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn on_backup_response(&mut self, r: BackupResponse) -> Result<(), String> {
        if self.state != BackupState::BackupQuery || self.correlation_id != Some(r.correlation_id) {
            return Ok(());
        }
        if !self
            .config
            .source_type
            .is_acceptable(r.leader_member_id, r.member_id)
        {
            self.members.close_and_exclude_current();
            self.enter(BackupState::ResetBackup);
            return Ok(());
        }
        let known_source = self.log_source.as_ref().map(|m| m.id);
        if known_source.is_some_and(|id| id != r.member_id) {
            // Another member answered: its archive and log are not the ones being followed.
            self.enter(BackupState::ResetBackup);
            return Ok(());
        }
        let mut cluster_members = ClusterMember::parse(&r.cluster_members).map_err(|e| e.0)?;
        set_is_leader(&mut cluster_members, r.leader_member_id);
        let source = cluster_members
            .iter()
            .find(|m| m.id == r.member_id)
            .cloned()
            .ok_or_else(|| format!("member {} not found in {}", r.member_id, r.cluster_members))?;

        for s in &r.snapshots {
            let held = self.view.recording_log.get_latest_snapshot(s.service_id);
            if held.is_some_and(|e| e.log_position == s.log_position) {
                continue;
            }
            self.snapshots_to_retrieve.push(Snapshot {
                recording_id: s.recording_id,
                leadership_term_id: s.leadership_term_id,
                term_base_log_position: s.term_base_log_position,
                log_position: s.log_position,
                timestamp: s.timestamp,
                service_id: s.service_id,
            });
        }
        if known_source.is_none() || r.log_recording_id != self.cluster_log_recording_id {
            self.cluster_log_recording_id = r.log_recording_id;
            self.log_term = Some(Term {
                leadership_term_id: r.log_leadership_term_id,
                term_base_log_position: r.log_term_base_log_position,
            });
        }
        let last_term = self.view.recording_log.find_last_term();
        if last_term.is_none_or(|t| t.leadership_term_id != r.last_leadership_term_id) {
            self.last_term = Some(Term {
                leadership_term_id: r.last_leadership_term_id,
                term_base_log_position: r.last_term_base_log_position,
            });
        }
        self.commit_position_counter_id = r.commit_position_counter_id;
        self.leader_member_id = (r.leader_member_id != -1).then_some(r.leader_member_id);
        if let Some(l) = self.listener.as_mut() {
            l.on_backup_response(&cluster_members, &source, &self.snapshots_to_retrieve);
        }
        self.log_source = Some(source);
        self.last_query = None;
        self.progress();
        self.enter(if self.snapshots_to_retrieve.is_empty() {
            BackupState::LiveLogRecord
        } else {
            BackupState::SnapshotRetrieve
        });
        Ok(())
    }

    fn backup_query(&mut self) -> Result<usize, String> {
        let timed_out = self
            .last_query
            .is_none_or(|at| at.elapsed() > self.config.response_timeout);
        if self.members.current.is_none() || timed_out {
            self.members.next(self.aeron)?;
            self.correlation_id = None;
            self.last_query = Some(Instant::now());
            // Upstream starts over when nobody answered within the progress timeout; asking the
            // next member is all that would do before there is anything to reset.
            if self.log_source.is_none() {
                self.progress();
            }
            return Ok(1);
        }
        if self.correlation_id.is_none() && self.members.is_connected() {
            let Some(endpoint) = self.consensus.resolved_endpoint() else {
                return Ok(0);
            };
            let correlation_id = self.aeron.next_correlation_id();
            let query = ConsensusMessage::BackupQuery(BackupQuery {
                correlation_id,
                response_stream_id: CONSENSUS_STREAM_ID_DEFAULT,
                version: CLIENT_PROTOCOL_SEMANTIC_VERSION,
                log_position: i64::MAX,
                response_channel: format!("aeron:udp?endpoint={endpoint}|term-length=64k"),
                encoded_credentials: self.credentials.encoded_credentials(),
            });
            if self.members.send(&query) {
                self.last_query = Some(Instant::now());
                self.correlation_id = Some(correlation_id);
                return Ok(1);
            }
        }
        Ok(0)
    }

    /// Connects to the archive of the source member.
    fn connect_cluster_archive(&mut self) -> Result<(), String> {
        if self.cluster_archive.is_some() {
            return Ok(());
        }
        let source = self.log_source.as_ref().ok_or("no log source")?;
        let ctx = ArchiveClientContext {
            control_request_channel: archive_channel(source),
            control_request_stream_id: ARCHIVE_CONTROL_STREAM_ID,
            control_response_channel: format!("{}|term-length=64k", self.replication_channel),
            message_timeout: self.config.response_timeout,
            credentials_supplier: (self.config.credentials_supplier)(),
            ..ArchiveClientContext::default()
        };
        let archive = AeronArchive::connect(self.aeron, ctx)
            .map_err(|e| format!("archive of member {}: {e}", source.id))?;
        self.cluster_archive = Some(archive);
        self.progress();
        Ok(())
    }

    /// Copies the snapshots one after the other (`SnapshotReplication`).
    fn snapshot_retrieve(&mut self) -> Result<usize, String> {
        self.connect_cluster_archive()?;
        let Some(snapshot) = self
            .snapshots_to_retrieve
            .get(self.snapshots_retrieved.len())
            .copied()
        else {
            self.progress();
            self.enter(BackupState::LiveLogRecord);
            return Ok(1);
        };
        let Some(r) = self.snapshot_replication.as_mut() else {
            let source = self.log_source.as_ref().ok_or("no log source")?;
            let params = ReplicationParams {
                replication_channel: self.replication_channel.clone(),
                encoded_credentials: self.credentials.encoded_credentials(),
                ..ReplicationParams::default()
            };
            let id = self
                .view
                .archive
                .replicate(
                    snapshot.recording_id,
                    ARCHIVE_CONTROL_STREAM_ID,
                    &archive_channel(source),
                    params,
                )
                .map_err(|e| format!("snapshot replication: {e}"))?;
            self.snapshot_replication = Some(SnapshotReplication {
                id,
                recording_id: NULL_VALUE,
                position: NULL_POSITION,
                synced: false,
                ended: false,
                progress_deadline: Instant::now() + self.config.progress_timeout,
            });
            self.progress();
            return Ok(1);
        };
        if r.ended {
            if r.synced {
                self.snapshots_retrieved.push(Snapshot {
                    recording_id: r.recording_id,
                    ..snapshot
                });
            }
            // Otherwise the same snapshot is copied again.
            self.snapshot_replication = None;
            self.progress();
            return Ok(1);
        }
        let counters = self.aeron.counters_reader();
        let position = recordings::find_counter(&counters, r.recording_id)
            .and_then(|id| counters.counter_value(id).ok());
        if position.is_some_and(|p| p > r.position) {
            r.position = position.unwrap_or(r.position);
            r.progress_deadline = Instant::now() + self.config.progress_timeout;
        } else if Instant::now() >= r.progress_deadline {
            return Err("snapshot replication has not progressed".into());
        }
        self.last_progress = Instant::now();
        Ok(0)
    }

    /// Starts recording the replay to come, at the end of the log copied before.
    fn live_log_record(&mut self) -> Result<usize, String> {
        if self.live_log_subscription_id.is_none() {
            // Random, so frames of an earlier replay are not taken for this one's.
            let session_id = (super::now_ns() as i32 & 0x3FFF_FFFF) | 1;
            let channel = format!(
                "aeron:udp?endpoint={}|session-id={session_id}",
                self.config.catchup_endpoint
            );
            let archive = &mut self.view.archive;
            let subscription = match self.view.recording_log.find_last_term() {
                None => {
                    archive.start_recording(&channel, LOG_STREAM_ID, SourceLocation::Remote, true)
                }
                Some(term) => archive.extend_recording(
                    term.recording_id,
                    &channel,
                    LOG_STREAM_ID,
                    SourceLocation::Remote,
                    true,
                ),
            };
            self.live_log_subscription_id =
                Some(subscription.map_err(|e| format!("record log: {e}"))?);
            self.catchup_channel = channel;
        }
        self.progress();
        self.enter(BackupState::LiveLogReplay);
        Ok(1)
    }

    /// Where the replay starts (`replayStartPosition`).
    fn replay_start_position(&mut self) -> Result<i64, String> {
        if let Some(term) = self.view.recording_log.find_last_term() {
            return match self.view.archive.get_stop_position(term.recording_id) {
                Ok(p) if p >= 0 => Ok(p),
                Ok(_) => Err("the log recording has not stopped yet".into()),
                Err(e) => Err(format!("stop position: {e}")),
            };
        }
        Ok(match self.config.initial_replay_start {
            ReplayStart::Beginning => NULL_POSITION,
            ReplayStart::LatestSnapshot => self
                .snapshots_retrieved
                .iter()
                .filter(|s| s.service_id == CONSENSUS_MODULE_SERVICE_ID)
                .map(|s| s.log_position)
                .max()
                .unwrap_or(NULL_POSITION),
        })
    }

    fn live_log_replay(&mut self) -> Result<usize, String> {
        if self.live_log_counter_id.is_some() {
            // Asked again while backing up: the log keeps coming.
            self.progress();
            self.enter(BackupState::UpdateRecordingLog);
            return Ok(1);
        }
        let Some(replay_session_id) = self.live_log_replay_session_id else {
            self.connect_cluster_archive()?;
            let position = self.replay_start_position()?;
            let archive = self.cluster_archive.as_mut().ok_or("not connected")?;
            let replay_session_id = archive
                .start_replay(
                    self.cluster_log_recording_id,
                    &self.catchup_channel,
                    LOG_STREAM_ID,
                    ReplayParams {
                        position,
                        bounding_limit_counter_id: Some(self.commit_position_counter_id),
                        ..ReplayParams::default()
                    },
                )
                .map_err(|e| format!("log replay: {e}"))?;
            self.live_log_replay_session_id = Some(replay_session_id);
            self.progress();
            return Ok(1);
        };
        let counters = self.aeron.counters_reader();
        // The low 32 bits are the session id of the replay's image.
        let Some((counter_id, recording_id)) =
            recordings::find_counter_by_session(&counters, replay_session_id as i32)
        else {
            return Ok(0);
        };
        self.live_log_counter_id = Some(counter_id);
        self.view.live_log_recording_id = recording_id;
        self.live_log_position
            .set_ordered(counters.counter_value(counter_id).unwrap_or(0));
        self.last_query = Some(Instant::now());
        self.progress();
        self.enter(BackupState::UpdateRecordingLog);
        Ok(1)
    }

    fn update_recording_log(&mut self) -> Result<usize, String> {
        let recording_id = self.view.live_log_recording_id;
        let log = &mut self.view.recording_log;
        let mut updated = false;
        let snapshot_term = self
            .snapshots_retrieved
            .first()
            .map_or(NULL_VALUE, |s| s.leadership_term_id);
        let result = (|| {
            if let Some(t) = self.log_term.filter(|t| {
                t.leadership_term_id <= snapshot_term && log.is_unknown(t.leadership_term_id)
            }) {
                log.append_term(
                    recording_id,
                    t.leadership_term_id,
                    t.term_base_log_position,
                    NULL_VALUE,
                )?;
                self.log_term = None;
                updated = true;
            }
            for s in self.snapshots_retrieved.iter().rev() {
                log.append_snapshot(
                    s.recording_id,
                    s.leadership_term_id,
                    s.term_base_log_position,
                    s.log_position,
                    s.timestamp,
                    s.service_id,
                )?;
                updated = true;
            }
            if let Some(t) = self
                .last_term
                .filter(|t| log.is_unknown(t.leadership_term_id))
            {
                log.append_term(
                    recording_id,
                    t.leadership_term_id,
                    t.term_base_log_position,
                    NULL_VALUE,
                )?;
                self.last_term = None;
                updated = true;
            }
            if updated {
                log.force(2)?;
            }
            Ok::<(), crate::RecordingLogError>(())
        })();
        result.map_err(|e| format!("failed to update recording log: {e}"))?;
        if updated {
            if let Some(l) = self.listener.as_mut() {
                l.on_updated_recording_log(&mut self.view, &self.snapshots_retrieved);
            }
        }
        self.snapshots_retrieved.clear();
        self.snapshots_to_retrieve.clear();
        self.progress();
        self.next_query = Instant::now() + self.config.backup_interval;
        self.next_query_deadline_ms.set_ordered(
            super::now_ns() / 1_000_000 + self.config.backup_interval.as_millis() as i64,
        );
        self.enter(BackupState::BackingUp);
        Ok(1)
    }

    fn backing_up(&mut self) -> usize {
        let mut work = 0;
        if Instant::now() > self.next_query {
            self.last_query = Some(Instant::now());
            self.progress();
            self.enter(BackupState::BackupQuery);
            work += 1;
        }
        let position = self
            .live_log_counter_id
            .and_then(|id| self.aeron.counters_reader().counter_value(id).ok());
        if let Some(position) = position.filter(|p| *p > self.live_log_position.get()) {
            self.live_log_position.set_ordered(position);
            work += 1;
        }
        // Also without progress: a listener may have to catch up with an earlier copy.
        if let Some(l) = self.listener.as_mut() {
            l.on_live_log_progress(&mut self.view, self.live_log_position.get());
        }
        work
    }

    fn reset_backup(&mut self) -> usize {
        self.progress();
        match self.cool_down_deadline {
            None => {
                self.cool_down_deadline = Some(Instant::now() + self.config.cool_down_interval);
                self.reset();
                1
            }
            Some(deadline) if Instant::now() > deadline => {
                self.cool_down_deadline = None;
                self.last_query = None;
                self.enter(BackupState::BackupQuery);
                1
            }
            Some(_) => 0,
        }
    }

    /// Stops the replay and the recording and forgets the source.
    fn reset(&mut self) {
        if let Some(r) = self.snapshot_replication.take().filter(|r| !r.ended) {
            let _ = self.view.archive.stop_replication(r.id);
        }
        if let Some(id) = self.live_log_subscription_id.take() {
            // Fails when the recording ended with its image.
            let _ = self.view.archive.stop_recording_subscription(id);
        }
        if let Some(mut archive) = self.cluster_archive.take() {
            if let Some(id) = self.live_log_replay_session_id {
                // Nobody waits for an answer: the member may be gone.
                let _ = archive.request_stop_replay(id);
            }
            archive.close();
        }
        self.live_log_replay_session_id = None;
        self.live_log_counter_id = None;
        self.log_source = None;
        self.log_term = None;
        self.last_term = None;
        self.snapshots_to_retrieve.clear();
        self.snapshots_retrieved.clear();
        self.members.close();
    }
}

fn archive_channel(member: &ClusterMember) -> String {
    format!("aeron:udp?endpoint={}", member.archive_endpoint)
}
