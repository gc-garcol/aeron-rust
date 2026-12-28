//! Consensus module core (`ConsensusModuleAgent` at 1.53.0, sans I/O): runs elections,
//! the leader and follower duty cycles between elections (heartbeats, timeouts, reacting to
//! newer terms) and tracks the commit position (Req 22.3-22.6, 23.4, 23.5).
//!
//! The member's log, recording log and node state are behind [`LogBackend`]; consensus
//! messages go through a [`ConsensusTransport`]. A node built on Aeron and the archive and the
//! deterministic simulation (`crate::simulation`) both drive this core.

use crate::cluster_member::{
    has_active_quorum, quorum_position_in_term, ClusterMember, NULL_POSITION, NULL_VALUE,
};
use crate::cluster_state::{
    encode_session_close_event, encode_session_open_event, encode_timer_event, ClusterState,
    CmSession,
};
use crate::consensus::{
    ConsensusMessage, ConsensusPublisher, ConsensusTransport, APPEND_POSITION_FLAG_NONE,
};
use crate::election::{
    is_leader_heartbeat_timeout, Election, ElectionConfig, ElectionError, ElectionHost, ElectionIo,
    ElectionState, FollowerJoin, ReplayedTermEvent, ReplicationStatus, Role, TermEntry,
};
use crate::recording_log::{Snapshot, CONSENSUS_MODULE_SERVICE_ID};
use crate::service::ServiceRequest;
use crate::snapshot::{
    decode_cm_snapshot, decode_service_snapshot, encode_cm_snapshot, latest_snapshot_set,
    ServiceSnapshot, ToggleState,
};
use aeron_sbe::cluster::{
    BooleanType, CloseReason, ClusterAction, ClusterActionRequest, NewLeadershipTerm,
};
use std::collections::BTreeMap;

mod sessions;
pub use sessions::{
    EgressMessage, CLIENT_PROTOCOL_SEMANTIC_VERSION, SESSION_INVALID_VERSION_MSG,
    SESSION_REJECTED_MSG, SESSION_TIMEOUT_DEFAULT_NS, SESSION_TIMEOUT_MSG,
};

/// The member's log and persistent state (archive recording, log publication and
/// subscription, recording log and node state file in production).
pub trait LogBackend {
    /// Recording id of the member's log, or -1 before the first term.
    fn log_recording_id(&self) -> i64;
    /// Position recorded locally.
    fn append_position(&self) -> i64;
    /// Committed position recovered at startup (`RecoveryPlan.committedLogPosition`): the
    /// last term's committed log position, else the latest snapshot position, else 0.
    fn recovered_commit_position(&self) -> i64;
    /// Leader: opens the log publication for `leadership_term_id` at `position`; returns its
    /// session id.
    fn add_log_publication(&mut self, leadership_term_id: i64, position: i64) -> i32;
    /// Closes the log publication and follower subscription of the previous term.
    fn disconnect_log(&mut self);
    /// Leader: appends one message to the log publication (recorded by the local archive);
    /// returns the position after it, or `None` when back pressured or not publishing.
    fn append_log(&mut self, message: &[u8]) -> Option<i64>;
    /// Messages recorded in `[from, to)` as `(position after the message, message)`.
    fn read_log(&self, from_position: i64, to_position: i64) -> Vec<(i64, Vec<u8>)>;
    fn start_log_replay(&mut self, from_position: i64, to_position: i64);
    fn poll_log_replay(&mut self) -> (usize, Option<i64>);
    fn stop_log_replay(&mut self);
    fn start_log_replication(
        &mut self,
        leader: &ClusterMember,
        leader_recording_id: i64,
        stop_position: i64,
    );
    fn poll_log_replication(&mut self) -> ReplicationStatus;
    fn stop_log_replication(&mut self);
    fn add_follower_log_subscription(
        &mut self,
        log_session_id: i32,
        catchup: bool,
        leader: &ClusterMember,
        leader_recording_id: i64,
    );
    fn has_follower_log_subscription(&self) -> bool;
    fn close_follower_log_subscription(&mut self);
    fn try_join_log_as_follower(&mut self, log_session_id: i32) -> FollowerJoin;
    /// Follower: records leader log data received since the last poll; returns the work.
    fn poll_follower_log(&mut self) -> usize;
    /// Follower: the joined log image went away (leader gone or unreachable).
    fn is_follower_image_closed(&self) -> bool;
    /// Follower: the log subscription still has its catch-up destination.
    fn has_catchup_destination(&self) -> bool;
    /// Follower: StopCatchup received; the catch-up destination is removed.
    fn remove_catchup_destination(&mut self);
    /// Follower: the live log destination was added to the log subscription.
    fn has_live_destination(&self) -> bool;
    fn add_live_destination(&mut self);
    /// Leader: replays the recorded log from `position` to `follower_member_id`'s catch-up
    /// endpoint (`archive.startReplay` on the follower catch-up channel); returns the replay
    /// session id.
    fn start_catchup_replay(
        &mut self,
        follower_member_id: i32,
        position: i64,
        endpoint: &str,
    ) -> i64;
    fn stop_catchup_replay(&mut self, follower_member_id: i32, replay_session_id: i64);
    fn truncate_log(&mut self, leadership_term_id: i64, position: i64);
    /// Recording log `ensureCoherent`.
    #[allow(clippy::too_many_arguments)]
    fn ensure_recording_log_coherent(
        &mut self,
        recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
    ) -> Result<(), String>;
    fn find_term_entry(&self, leadership_term_id: i64) -> Option<TermEntry>;
    /// Node state file candidate term id.
    fn candidate_term_id(&self) -> i64;
    fn set_candidate_term_id(&mut self, candidate_term_id: i64);
    /// Uniform in `[0, 1)`.
    fn random(&mut self) -> f64;
    /// Records a snapshot (its fragments) in the local archive; returns the recording id.
    fn record_snapshot(&mut self, fragments: &[Vec<u8>]) -> i64;
    /// Reads a snapshot recording back, `None` when it is missing or unreadable.
    fn read_snapshot(&self, recording_id: i64) -> Option<Vec<Vec<u8>>>;
    /// Appends snapshot entries to the Recording_Log (`appendSnapshot`), in order.
    fn append_snapshot_entries(&mut self, entries: &[Snapshot]) -> Result<(), String>;
    /// Valid snapshot entries of the Recording_Log, in log order.
    fn snapshot_entries(&self) -> Vec<Snapshot>;
    /// The cluster control toggle counter.
    fn control_toggle(&self) -> ToggleState;
    fn set_control_toggle(&mut self, state: ToggleState);
    /// What a cluster backup needs to copy this member's log, with the snapshots at or before
    /// `log_position`; `None` before the first term.
    fn backup_source(&self, log_position: i64, service_count: usize) -> Option<BackupSource>;
}

/// The log and snapshots a member offers to a cluster backup (part of a BackupResponse).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupSource {
    pub log_recording_id: i64,
    /// The last term of the Recording_Log.
    pub leadership_term_id: i64,
    pub term_base_log_position: i64,
    /// Bounds the backup's replay of the log to what is committed.
    pub commit_position_counter_id: i32,
    /// The services' snapshots, then the consensus module's; empty without a snapshot.
    pub snapshots: Vec<Snapshot>,
}

/// Consensus module configuration.
#[derive(Debug, Clone, Copy)]
pub struct ConsensusModuleConfig {
    pub member_id: i32,
    pub election: ElectionConfig,
    /// Number of clustered services on the member (service ids `0..service_count`).
    pub service_count: usize,
    /// A session without a keepalive or message for this long is closed (Req 26.5).
    pub session_timeout_ns: i64,
}

/// Client session bookkeeping outside the replicated state.
struct SessionState {
    authenticator: Box<dyn aeron_archive::Authenticator>,
    pending: Vec<sessions::PendingSession>,
    /// Cluster backups waiting for the authenticator (`pendingBackupSessions`).
    pending_backups: Vec<sessions::PendingBackup>,
    awaiting_open: Vec<sessions::AwaitingOpen>,
    egress: Vec<EgressMessage>,
    timeout_ns: i64,
}

/// A snapshot in progress at `log_position` (the end of its ClusterActionRequest).
#[derive(Debug, Clone)]
struct PendingSnapshot {
    log_position: i64,
    leadership_term_id: i64,
    timestamp: i64,
    /// Service id -> snapshot recording id.
    service_recordings: BTreeMap<i32, i64>,
}

/// State shared by the core and the election host view.
#[derive(Debug, Clone)]
struct CmState {
    member_id: i32,
    config: ElectionConfig,
    role: Role,
    leadership_term_id: i64,
    leader_member_id: Option<i32>,
    log_session_id: i32,
    commit_position: i64,
    notified_commit_position: i64,
    time_of_last_leader_update_ns: i64,
    time_of_last_log_update_ns: i64,
    initial_term_base_log_position: i64,
    replaying: bool,
    /// Last append position reported to the leader.
    last_appended_position: i64,
    time_of_last_catchup_progress_ns: i64,
    /// Log position up to which this member's log adapter has processed the log.
    log_cursor: i64,
    replayed_term_events: Vec<ReplayedTermEvent>,
}

/// The highest term with a NewLeadershipTermEvent recorded after `committed`, recorded in the
/// recording log; returns the member's log term and its base position.
fn recover_log_term<B: LogBackend>(
    backend: &mut B,
    committed: i64,
    append_position: i64,
    leadership_term_id: i64,
    term_base_log_position: i64,
) -> (i64, i64) {
    let mut term = (leadership_term_id, term_base_log_position);
    for (_, bytes) in backend.read_log(committed, append_position) {
        if let Ok(aeron_sbe::cluster::Message::NewLeadershipTermEvent(e)) =
            aeron_sbe::cluster::Message::decode(&bytes)
        {
            if e.leadership_term_id > term.0 {
                let recording_id = backend.log_recording_id();
                if backend
                    .ensure_recording_log_coherent(
                        recording_id,
                        leadership_term_id,
                        term_base_log_position,
                        e.leadership_term_id,
                        e.term_base_log_position,
                        NULL_VALUE,
                        e.timestamp,
                    )
                    .is_ok()
                {
                    term = (e.leadership_term_id, e.term_base_log_position);
                }
            }
        }
    }
    term
}

/// `ConsensusModuleAgent.APPEND_POSITION_FLAG_CATCHUP`.
pub const APPEND_POSITION_FLAG_CATCHUP: u8 = 1;

/// How close to the leader's position a catching-up follower adds the live destination
/// (`min(termLength / 4, LIVE_ADD_MAX_WINDOW)` for 64 KiB terms).
pub const CATCHUP_NEAR_LIVE_WINDOW: i64 = 16 * 1024;

/// Leader: once a catching-up follower reached the leader's log, stop its replay and send
/// StopCatchup (`trackCatchupCompletion`).
fn track_catchup_completion<B: LogBackend>(
    backend: &mut B,
    follower: &mut ClusterMember,
    transport: &mut dyn ConsensusTransport,
    leadership_term_id: i64,
    flags: u8,
) {
    if (follower.catchup_replay_session_id != NULL_VALUE
        || flags & APPEND_POSITION_FLAG_CATCHUP != 0)
        && follower.log_position >= backend.append_position()
    {
        if follower.catchup_replay_session_id != NULL_VALUE {
            backend.stop_catchup_replay(follower.id, follower.catchup_replay_session_id);
        }
        if ConsensusPublisher.stop_catchup(transport, follower.id, leadership_term_id, follower.id)
        {
            follower.catchup_replay_session_id = NULL_VALUE;
        }
    }
}

/// The consensus module state recovered from a snapshot.
type RecoveredCm = crate::snapshot::CmSnapshot;

/// Loads the latest snapshot set whose recordings all decode (Req 24.4).
fn load_latest_snapshot<B: LogBackend>(
    backend: &B,
    service_count: usize,
) -> Option<(RecoveredCm, Vec<ServiceSnapshot>)> {
    let mut loaded = None;
    latest_snapshot_set(&backend.snapshot_entries(), service_count, |set| {
        let cm = backend
            .read_snapshot(set[0].recording_id)
            .and_then(|f| decode_cm_snapshot(&f).ok());
        let services: Option<Vec<ServiceSnapshot>> = set[1..]
            .iter()
            .map(|e| {
                backend
                    .read_snapshot(e.recording_id)
                    .and_then(|f| decode_service_snapshot(&f).ok())
            })
            .collect();
        match (cm, services) {
            (Some(cm), Some(services)) => {
                loaded = Some((cm, services));
                true
            }
            _ => false,
        }
    })?;
    loaded
}

/// Why an ingress message was not appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IngressError {
    #[error("not the leader")]
    NotLeader,
    #[error("log back pressured")]
    BackPressured,
    #[error("unknown session")]
    UnknownSession,
}

/// Encodes a log message: SessionMessageHeader then the payload (`LogPublisher.appendMessage`).
pub fn encode_session_message(
    leadership_term_id: i64,
    cluster_session_id: i64,
    timestamp: i64,
    payload: &[u8],
) -> Vec<u8> {
    let header = aeron_sbe::cluster::SessionMessageHeader {
        leadership_term_id,
        cluster_session_id,
        timestamp,
    };
    let mut bytes = Vec::with_capacity(32 + payload.len());
    header
        .encode(&mut bytes)
        .expect("fixed length header encodes");
    bytes.extend_from_slice(payload);
    bytes
}

/// What happened in the cluster, for observers (tests, the simulation, counters).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterEvent {
    /// This member finished an election in `leadership_term_id` as `role`.
    ElectionComplete {
        leadership_term_id: i64,
        leader_member_id: i32,
        role: Role,
        log_position: i64,
    },
    /// An election started (`enterElection`).
    ElectionStarted {
        reason: String,
    },
    /// The commit position moved forward.
    CommitPosition {
        position: i64,
    },
    ElectionError(String),
    /// A snapshot set was recorded and entered in the Recording_Log (Req 24.1, 24.2).
    SnapshotTaken {
        leadership_term_id: i64,
        log_position: i64,
    },
}

/// The consensus module of one member.
pub struct ConsensusModuleCore<B: LogBackend> {
    members: Vec<ClusterMember>,
    election: Option<Election>,
    st: CmState,
    backend: B,
    /// Events since the last [`take_events`](Self::take_events).
    events: Vec<ClusterEvent>,
    /// State transitions of the last completed election.
    last_election_transitions: Vec<(ElectionState, ElectionState, String)>,
    /// Sessions and timers, derived from the log up to `applied_position`.
    state: ClusterState,
    applied_position: i64,
    service_count: usize,
    pending_snapshot: Option<PendingSnapshot>,
    /// Service snapshots loaded at startup, by service id (Req 24.4).
    recovered_services: BTreeMap<i32, ServiceSnapshot>,
    /// Position of the snapshot the member recovered from, if any.
    recovered_snapshot_position: Option<i64>,
    sessions: SessionState,
    /// Term whose sessions were sent a NewLeaderEvent by this member as leader.
    leader_term_notified: Option<i64>,
}

impl<B: LogBackend + std::fmt::Debug> std::fmt::Debug for ConsensusModuleCore<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsensusModuleCore")
            .field("member_id", &self.st.member_id)
            .field("role", &self.st.role)
            .field("leadership_term_id", &self.st.leadership_term_id)
            .field("election", &self.election.as_ref().map(|e| e.state()))
            .finish_non_exhaustive()
    }
}

/// The election's view of the consensus module.
struct HostView<'a, B: LogBackend> {
    st: &'a mut CmState,
    backend: &'a mut B,
    events: &'a mut Vec<ClusterEvent>,
}

impl<B: LogBackend> HostView<'_, B> {
    /// Log adapter: processes log messages in `[log_cursor, to)`, collecting
    /// NewLeadershipTermEvents (the module follows their term, as upstream).
    fn scan_log(&mut self, to: i64) {
        if to <= self.st.log_cursor {
            return;
        }
        for (end, bytes) in self.backend.read_log(self.st.log_cursor, to) {
            if let Ok(aeron_sbe::cluster::Message::NewLeadershipTermEvent(e)) =
                aeron_sbe::cluster::Message::decode(&bytes)
            {
                self.st.leadership_term_id = e.leadership_term_id;
                self.st.replayed_term_events.push(ReplayedTermEvent {
                    leadership_term_id: e.leadership_term_id,
                    log_position: e.log_position,
                    timestamp: e.timestamp,
                    term_base_log_position: e.term_base_log_position,
                });
            }
            self.st.log_cursor = end;
        }
        self.st.log_cursor = self.st.log_cursor.max(to);
    }
}

impl<B: LogBackend> ElectionHost for HostView<'_, B> {
    fn take_replayed_term_events(&mut self) -> Vec<ReplayedTermEvent> {
        std::mem::take(&mut self.st.replayed_term_events)
    }
    fn role(&self) -> Role {
        self.st.role
    }
    fn set_role(&mut self, role: Role) {
        self.st.role = role;
    }
    fn time_of_last_leader_update_ns(&self) -> i64 {
        self.st.time_of_last_leader_update_ns
    }
    fn commit_position(&self) -> i64 {
        self.st.commit_position
    }
    fn prepare_for_new_leadership(&mut self, _log_position: i64, _now_ns: i64) -> i64 {
        self.st.role = Role::Follower;
        self.backend.disconnect_log();
        let append_position = self.backend.append_position();
        // Learn the terms of everything recorded, committed or not (see
        // `Election::adopt_recorded_log_terms`).
        self.st.replayed_term_events.clear();
        self.st.log_cursor = self.st.log_cursor.min(self.st.commit_position);
        self.scan_log(append_position);
        append_position
    }
    fn add_log_publication(&mut self, append_position: i64) -> i32 {
        self.backend
            .add_log_publication(self.st.leadership_term_id, append_position)
    }
    fn log_recording_id(&self) -> i64 {
        self.backend.log_recording_id()
    }
    fn start_log_replay(&mut self, from: i64, to: i64) {
        self.st.replaying = true;
        self.st.log_cursor = from;
        self.backend.start_log_replay(from, to);
    }
    fn poll_log_replay(&mut self) -> (usize, Option<i64>) {
        let (work, done) = self.backend.poll_log_replay();
        if let Some(position) = done {
            self.scan_log(position);
        }
        (work, done)
    }
    fn stop_log_replay(&mut self) {
        self.st.replaying = false;
        self.backend.stop_log_replay();
    }
    fn join_log_as_leader(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
        log_session_id: i32,
        _is_startup: bool,
    ) {
        self.st.leadership_term_id = leadership_term_id;
        self.st.log_session_id = log_session_id;
        self.st.commit_position = self.st.commit_position.max(log_position);
    }
    fn update_leader_position(
        &mut self,
        members: &mut [ClusterMember],
        _transport: &mut dyn ConsensusTransport,
        _leadership_term_id: i64,
        now_ns: i64,
        append_position: i64,
        quorum_position: i64,
    ) -> usize {
        if let Some(m) = members.iter_mut().find(|m| m.id == self.st.member_id) {
            m.log_position = append_position;
            m.time_of_last_append_position_ns = now_ns;
        }
        if quorum_position > self.st.commit_position {
            self.st.commit_position = quorum_position;
            self.events.push(ClusterEvent::CommitPosition {
                position: quorum_position,
            });
            return 1;
        }
        0
    }
    fn append_new_leadership_term_event(&mut self, now_ns: i64) -> bool {
        // As upstream, the new leader's first log message records the term (Req 23.1).
        let term_base = self
            .backend
            .find_term_entry(self.st.leadership_term_id)
            .map(|e| e.term_base_log_position)
            .unwrap_or(0);
        let event = aeron_sbe::cluster::NewLeadershipTermEvent {
            leadership_term_id: self.st.leadership_term_id,
            log_position: self.backend.append_position(),
            timestamp: self.timestamp(now_ns),
            term_base_log_position: term_base,
            leader_member_id: self.st.member_id,
            log_session_id: self.st.log_session_id,
            time_unit: aeron_sbe::cluster::ClusterTimeUnit::Millis,
            app_version: self.st.config.app_version,
        };
        let mut bytes = Vec::with_capacity(64);
        event
            .encode(&mut bytes)
            .expect("fixed length message encodes");
        self.backend.append_log(&bytes).is_some()
    }
    fn election_complete(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
        leader_member_id: i32,
        log_session_id: i32,
        now_ns: i64,
    ) {
        self.st.leadership_term_id = leadership_term_id;
        self.st.leader_member_id = Some(leader_member_id);
        self.st.log_session_id = log_session_id;
        self.st.time_of_last_leader_update_ns = now_ns;
        self.st.time_of_last_log_update_ns = now_ns;
        self.st.notified_commit_position = self.st.notified_commit_position.max(log_position);
        self.events.push(ClusterEvent::ElectionComplete {
            leadership_term_id,
            leader_member_id,
            role: self.st.role,
            log_position,
        });
    }
    fn start_log_replication(
        &mut self,
        leader: &ClusterMember,
        leader_recording_id: i64,
        stop_position: i64,
        _now_ns: i64,
    ) {
        self.backend
            .start_log_replication(leader, leader_recording_id, stop_position);
    }
    fn poll_log_replication(&mut self, _now_ns: i64) -> ReplicationStatus {
        self.backend.poll_log_replication()
    }
    fn stop_log_replication(&mut self) {
        self.backend.stop_log_replication();
    }
    fn add_follower_log_subscription(
        &mut self,
        log_session_id: i32,
        catchup: bool,
        leader: &ClusterMember,
        leader_recording_id: i64,
    ) {
        self.backend.add_follower_log_subscription(
            log_session_id,
            catchup,
            leader,
            leader_recording_id,
        );
    }
    fn has_follower_log_subscription(&self) -> bool {
        self.backend.has_follower_log_subscription()
    }
    fn close_follower_log_subscription(&mut self) {
        self.backend.close_follower_log_subscription();
    }
    fn resolved_catchup_endpoint(&mut self, configured: &str) -> Option<String> {
        Some(configured.to_string())
    }
    fn catchup_initiated(&mut self, now_ns: i64) {
        self.st.time_of_last_catchup_progress_ns = now_ns;
        self.st.log_cursor = self.backend.append_position();
    }
    fn try_join_log_as_follower(
        &mut self,
        log_session_id: i32,
        _is_leader_startup: bool,
        _now_ns: i64,
    ) -> FollowerJoin {
        self.backend.try_join_log_as_follower(log_session_id)
    }
    fn catchup_poll(
        &mut self,
        transport: &mut dyn ConsensusTransport,
        leader_member_id: i32,
        leadership_term_id: i64,
        limit_position: i64,
        now_ns: i64,
    ) -> Result<usize, String> {
        let before = self.backend.append_position();
        let fragments = self.backend.poll_follower_log();
        let mut work = fragments;
        let after = self.backend.append_position();
        // updateFollowerPosition with APPEND_POSITION_FLAG_CATCHUP.
        let report_due = after > self.st.last_appended_position
            || now_ns
                >= self.st.time_of_last_log_update_ns + self.st.config.leader_heartbeat_interval_ns;
        if report_due
            && ConsensusPublisher.append_position(
                transport,
                leader_member_id,
                leadership_term_id,
                after,
                self.st.member_id,
                APPEND_POSITION_FLAG_CATCHUP,
            )
        {
            self.st.last_appended_position = after;
            self.st.time_of_last_log_update_ns = now_ns;
            work += 1;
        }
        if fragments == 0 && self.backend.is_follower_image_closed() {
            return Err(format!(
                "unexpected image close during catchup: position={after}"
            ));
        }
        if after > before {
            self.st.time_of_last_catchup_progress_ns = now_ns;
        }
        let position = after.min(limit_position);
        self.scan_log(position);
        if position > self.st.commit_position {
            self.st.commit_position = position;
        }
        if now_ns
            > self.st.time_of_last_catchup_progress_ns + self.st.config.leader_heartbeat_timeout_ns
        {
            return Err(format!(
                "no catchup progress: commitPosition={} limitPosition={limit_position} appendPosition={after}",
                self.st.commit_position
            ));
        }
        Ok(work)
    }
    fn is_catchup_near_live(&self, position: i64) -> bool {
        self.backend.append_position() >= position - CATCHUP_NEAR_LIVE_WINDOW
    }
    fn has_live_log_destination(&self) -> bool {
        self.backend.has_live_destination()
    }
    fn add_live_log_destination(&mut self) {
        self.backend.add_live_destination();
    }
    fn has_catchup_log_destination(&self) -> bool {
        self.backend.has_catchup_destination()
    }
    fn is_taking_snapshot(&self) -> bool {
        false
    }
    fn stop_all_catchups(&mut self) {}
    fn truncate_log_entry(&mut self, leadership_term_id: i64, log_position: i64) {
        self.backend.truncate_log(leadership_term_id, log_position);
    }
    fn track_catchup_completion(
        &mut self,
        member: &mut ClusterMember,
        transport: &mut dyn ConsensusTransport,
        leadership_term_id: i64,
        flags: u8,
    ) {
        track_catchup_completion(self.backend, member, transport, leadership_term_id, flags);
    }
    fn candidate_term_id(&self) -> i64 {
        self.backend.candidate_term_id()
    }
    fn propose_max_candidate_term_id(&mut self, candidate_term_id: i64, _log_position: i64) -> i64 {
        let max = self.backend.candidate_term_id().max(candidate_term_id);
        self.backend.set_candidate_term_id(max);
        max
    }
    fn update_candidate_term_id(&mut self, candidate_term_id: i64, _log_position: i64) {
        self.backend.set_candidate_term_id(candidate_term_id);
    }
    fn ensure_recording_log_coherent(
        &mut self,
        recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        now_ns: i64,
    ) -> Result<(), String> {
        let timestamp = self.timestamp(now_ns);
        self.backend.ensure_recording_log_coherent(
            recording_id,
            initial_log_leadership_term_id,
            initial_term_base_log_position,
            leadership_term_id,
            term_base_log_position,
            log_position,
            timestamp,
        )
    }
    fn find_term_entry(&self, leadership_term_id: i64) -> Option<TermEntry> {
        self.backend.find_term_entry(leadership_term_id)
    }
    fn random(&mut self) -> f64 {
        self.backend.random()
    }
}

impl<B: LogBackend> ConsensusModuleCore<B> {
    /// A member starting up: it begins with an election (`isNodeStartup`).
    pub fn new(
        config: ConsensusModuleConfig,
        members: Vec<ClusterMember>,
        backend: B,
        leadership_term_id: i64,
        term_base_log_position: i64,
        now_ns: i64,
    ) -> Self {
        let mut backend = backend;
        let append_position = backend.append_position();
        // Req 24.4: load the latest valid snapshot set, then replay the log from it.
        let recovered = load_latest_snapshot(&backend, config.service_count);
        let snapshot_position = recovered
            .as_ref()
            .map(|(cm, _)| cm.log_position.min(append_position));
        let committed = backend
            .recovered_commit_position()
            .max(snapshot_position.unwrap_or(0))
            .min(append_position);
        // Recovery: the log term is the term of the last recorded entry, which may lie beyond
        // the committed position (see `Election::adopt_recorded_log_terms`).
        let (leadership_term_id, term_base_log_position) = recover_log_term(
            &mut backend,
            committed,
            append_position,
            leadership_term_id,
            term_base_log_position,
        );
        let st = CmState {
            member_id: config.member_id,
            config: config.election,
            role: Role::Follower,
            leadership_term_id,
            leader_member_id: None,
            log_session_id: -1,
            commit_position: committed,
            notified_commit_position: 0,
            time_of_last_leader_update_ns: now_ns,
            time_of_last_log_update_ns: now_ns,
            initial_term_base_log_position: term_base_log_position,
            replaying: false,
            last_appended_position: NULL_POSITION,
            time_of_last_catchup_progress_ns: now_ns,
            log_cursor: committed,
            replayed_term_events: Vec::new(),
        };
        let election = Election::new(
            config.election,
            true,
            NULL_VALUE as i32,
            leadership_term_id,
            term_base_log_position,
            committed,
            append_position,
            config.member_id,
            now_ns,
        );
        Self {
            members,
            election: Some(election),
            st,
            backend,
            events: vec![ClusterEvent::ElectionStarted {
                reason: "node startup".into(),
            }],
            last_election_transitions: Vec::new(),
            state: ClusterState::new(),
            applied_position: 0,
            service_count: config.service_count,
            pending_snapshot: None,
            recovered_services: BTreeMap::new(),
            recovered_snapshot_position: snapshot_position,
            sessions: SessionState {
                authenticator: Box::new(aeron_archive::NullAuthenticator),
                pending: Vec::new(),
                pending_backups: Vec::new(),
                awaiting_open: Vec::new(),
                egress: Vec::new(),
                timeout_ns: config.session_timeout_ns,
            },
            leader_term_notified: None,
        }
        .with_recovered(recovered)
    }

    fn with_recovered(mut self, recovered: Option<(RecoveredCm, Vec<ServiceSnapshot>)>) -> Self {
        if let Some((cm, services)) = recovered {
            self.state = cm.state;
            self.applied_position = cm.log_position;
            self.recovered_services = services
                .into_iter()
                .enumerate()
                .map(|(id, s)| (id as i32, s))
                .collect();
        }
        self
    }

    /// The snapshot of `service_id` loaded at startup; the service starts from it and replays
    /// the log after its position (Req 24.4).
    pub fn recovered_service_snapshot(&self, service_id: i32) -> Option<&ServiceSnapshot> {
        self.recovered_services.get(&service_id)
    }

    /// Log position of the snapshot this member recovered from at startup.
    pub fn recovered_snapshot_position(&self) -> Option<i64> {
        self.recovered_snapshot_position
    }

    /// `true` while a snapshot is in progress (ingress and timers are suspended).
    pub fn is_snapshotting(&self) -> bool {
        self.pending_snapshot.is_some()
    }

    /// Sessions, timers and the session id sequence.
    pub fn cluster_state(&self) -> &ClusterState {
        &self.state
    }
    /// Log position up to which the committed log was applied to [`cluster_state`](Self::cluster_state).
    pub fn applied_position(&self) -> i64 {
        self.applied_position
    }

    fn is_active_leader(&self) -> bool {
        self.st.role == Role::Leader && self.election.is_none()
    }

    /// Leader appends are suspended while a snapshot is in progress, so the leader's state
    /// is the state at the snapshot position (upstream's SNAPSHOT module state).
    fn check_appendable(&self) -> Result<(), IngressError> {
        if !self.is_active_leader() {
            return Err(IngressError::NotLeader);
        }
        if self.pending_snapshot.is_some() {
            return Err(IngressError::BackPressured);
        }
        Ok(())
    }

    /// Leader: opens a client session by appending a SessionOpenEvent; returns its cluster
    /// session id.
    pub fn open_session(
        &mut self,
        correlation_id: i64,
        response_stream_id: i32,
        response_channel: &str,
        encoded_principal: &[u8],
        now_ns: i64,
    ) -> Result<i64, IngressError> {
        self.check_appendable()?;
        let now_ms = now_ns / 1_000_000;
        let mut session = CmSession {
            id: self.state.next_session_id,
            correlation_id,
            response_stream_id,
            response_channel: response_channel.to_string(),
            encoded_principal: encoded_principal.to_vec(),
            opened_log_position: 0,
            time_of_last_activity_ms: now_ms,
        };
        let bytes = encode_session_open_event(self.st.leadership_term_id, &session, now_ms);
        let position = self
            .backend
            .append_log(&bytes)
            .ok_or(IngressError::BackPressured)?;
        session.opened_log_position = position;
        self.state.next_session_id += 1;
        self.state.sessions.insert(session.id, session.clone());
        Ok(session.id)
    }

    /// Leader: closes a client session by appending a SessionCloseEvent.
    pub fn close_session(
        &mut self,
        cluster_session_id: i64,
        reason: CloseReason,
        now_ns: i64,
    ) -> Result<i64, IngressError> {
        self.check_appendable()?;
        if !self.state.sessions.contains_key(&cluster_session_id) {
            return Err(IngressError::UnknownSession);
        }
        if matches!(reason, CloseReason::Timeout | CloseReason::ServiceAction) {
            let detail = match reason {
                CloseReason::Timeout => "TIMEOUT",
                _ => "SERVICE_ACTION",
            };
            self.send_session_event(
                cluster_session_id,
                aeron_sbe::cluster::EventCode::Closed,
                detail,
            );
        }
        let bytes = encode_session_close_event(
            self.st.leadership_term_id,
            cluster_session_id,
            reason,
            now_ns / 1_000_000,
        );
        let position = self
            .backend
            .append_log(&bytes)
            .ok_or(IngressError::BackPressured)?;
        self.state.sessions.remove(&cluster_session_id);
        Ok(position)
    }

    /// A request from a service of this member (`ServiceAdapter`). Every member schedules
    /// timers (a new leader fires the ones still pending); only the leader closes sessions.
    pub fn on_service_request(&mut self, request: &ServiceRequest, now_ns: i64) {
        match request {
            ServiceRequest::ScheduleTimer {
                correlation_id,
                deadline,
            } => {
                self.state.timers.insert(*correlation_id, *deadline);
            }
            ServiceRequest::CancelTimer { correlation_id } => {
                self.state.timers.remove(correlation_id);
            }
            ServiceRequest::CloseSession { cluster_session_id } => {
                let _ = self.close_session(*cluster_session_id, CloseReason::ServiceAction, now_ns);
            }
            ServiceRequest::SnapshotTaken {
                service_id,
                log_position,
                fragments,
                ..
            } => {
                let matches = self
                    .pending_snapshot
                    .as_ref()
                    .is_some_and(|p| p.log_position == *log_position);
                if matches && (0..self.service_count as i32).contains(service_id) {
                    let recording_id = self.backend.record_snapshot(fragments);
                    if let Some(p) = self.pending_snapshot.as_mut() {
                        p.service_recordings.insert(*service_id, recording_id);
                    }
                    self.try_complete_snapshot();
                }
            }
        }
    }

    /// Leader: reacts to the cluster control toggle; SNAPSHOT appends a ClusterActionRequest
    /// that every member snapshots at (`checkClusterControlToggle`, Req 24.1).
    fn check_control_toggle(&mut self, now_ns: i64) -> usize {
        if self.backend.control_toggle() != ToggleState::Snapshot
            || self.check_appendable().is_err()
        {
            return 0;
        }
        let now_ms = now_ns / 1_000_000;
        let mut request = ClusterActionRequest {
            leadership_term_id: self.st.leadership_term_id,
            log_position: 0,
            timestamp: now_ms,
            action: ClusterAction::Snapshot,
            flags: 0,
        };
        let length = request.to_bytes().map(|b| b.len()).unwrap_or(0) as i64;
        // The position after the frame (32-byte header, 32-byte frame alignment).
        request.log_position = self.backend.append_position() + (32 + length + 31) / 32 * 32;
        let bytes = request.to_bytes().expect("fixed length message encodes");
        match self.backend.append_log(&bytes) {
            Some(position) => {
                self.pending_snapshot = Some(PendingSnapshot {
                    log_position: position,
                    leadership_term_id: self.st.leadership_term_id,
                    timestamp: now_ms,
                    service_recordings: BTreeMap::new(),
                });
                1
            }
            None => 0,
        }
    }

    /// Records the consensus module snapshot and the Recording_Log entries once the log was
    /// applied up to the snapshot position and every service acknowledged (Req 24.1, 24.2).
    fn try_complete_snapshot(&mut self) -> usize {
        let Some(p) = self.pending_snapshot.as_ref() else {
            return 0;
        };
        if self.applied_position < p.log_position || p.service_recordings.len() < self.service_count
        {
            return 0;
        }
        let p = self.pending_snapshot.take().expect("pending snapshot");
        let fragments = encode_cm_snapshot(
            &self.state,
            p.log_position,
            p.leadership_term_id,
            self.service_count,
            self.st.config.app_version,
        );
        let cm_recording_id = self.backend.record_snapshot(&fragments);
        let term_base_log_position = self
            .backend
            .find_term_entry(p.leadership_term_id)
            .map(|t| t.term_base_log_position)
            .unwrap_or(self.st.initial_term_base_log_position);
        let entry = |recording_id, service_id| Snapshot {
            recording_id,
            leadership_term_id: p.leadership_term_id,
            term_base_log_position,
            log_position: p.log_position,
            timestamp: p.timestamp,
            service_id,
        };
        // Upstream order: services from the highest id down, then the consensus module.
        let mut entries: Vec<Snapshot> = p
            .service_recordings
            .iter()
            .rev()
            .map(|(id, rid)| entry(*rid, *id))
            .collect();
        entries.push(entry(cm_recording_id, CONSENSUS_MODULE_SERVICE_ID));
        match self.backend.append_snapshot_entries(&entries) {
            Ok(()) => self.events.push(ClusterEvent::SnapshotTaken {
                leadership_term_id: p.leadership_term_id,
                log_position: p.log_position,
            }),
            Err(e) => self.events.push(ClusterEvent::ElectionError(format!(
                "snapshot not entered in the recording log: {e}"
            ))),
        }
        if self.backend.control_toggle() == ToggleState::Snapshot {
            self.backend.set_control_toggle(ToggleState::Neutral);
        }
        1
    }

    /// Applies newly committed log messages to the cluster state, stopping at a SNAPSHOT
    /// action until the snapshot is taken (followers learn of it here).
    fn apply_committed(&mut self) -> usize {
        self.apply_log_to(self.st.commit_position)
    }

    /// Applies log messages up to `limit` (see [`apply_committed`](Self::apply_committed)).
    fn apply_log_to(&mut self, limit: i64) -> usize {
        if limit <= self.applied_position
            || self
                .pending_snapshot
                .as_ref()
                .is_some_and(|p| self.applied_position >= p.log_position)
        {
            return 0;
        }
        let messages = self.backend.read_log(self.applied_position, limit);
        let mut n = 0;
        for (end, bytes) in messages {
            self.state.apply(end, &bytes);
            self.applied_position = end;
            n += 1;
            if let Ok(aeron_sbe::cluster::Message::ClusterActionRequest(a)) =
                aeron_sbe::cluster::Message::decode(&bytes)
            {
                if a.action == ClusterAction::Snapshot {
                    if self.pending_snapshot.is_none() {
                        self.pending_snapshot = Some(PendingSnapshot {
                            log_position: end,
                            leadership_term_id: a.leadership_term_id,
                            timestamp: a.timestamp,
                            service_recordings: BTreeMap::new(),
                        });
                    }
                    break;
                }
            }
        }
        n + self.try_complete_snapshot()
    }

    /// Leader: appends a TimerEvent for every expired timer (`TimerService.poll`).
    fn fire_timers(&mut self, now_ns: i64) -> usize {
        let now_ms = now_ns / 1_000_000;
        let mut work = 0;
        if self.pending_snapshot.is_some() {
            return 0;
        }
        for correlation_id in self.state.expired_timers(now_ms) {
            let bytes = encode_timer_event(self.st.leadership_term_id, correlation_id, now_ms);
            if self.backend.append_log(&bytes).is_none() {
                break;
            }
            self.state.timers.remove(&correlation_id);
            work += 1;
        }
        work
    }

    pub fn member_id(&self) -> i32 {
        self.st.member_id
    }
    pub fn role(&self) -> Role {
        self.st.role
    }
    pub fn leadership_term_id(&self) -> i64 {
        self.st.leadership_term_id
    }
    pub fn leader_member_id(&self) -> Option<i32> {
        self.st.leader_member_id
    }
    pub fn commit_position(&self) -> i64 {
        self.st.commit_position
    }
    pub fn log_session_id(&self) -> i32 {
        self.st.log_session_id
    }
    /// State transitions of the last completed election.
    pub fn last_election_transitions(&self) -> &[(ElectionState, ElectionState, String)] {
        &self.last_election_transitions
    }

    /// The running election, if any.
    pub fn election(&self) -> Option<&Election> {
        self.election.as_ref()
    }
    pub fn election_state(&self) -> Option<ElectionState> {
        self.election.as_ref().map(Election::state)
    }
    pub fn members(&self) -> &[ClusterMember] {
        &self.members
    }
    /// Sets a member's ingress endpoint (as given in the cluster members configuration);
    /// clients learn it from REDIRECT and NewLeaderEvent.
    pub fn set_member_ingress_endpoint(&mut self, member_id: i32, endpoint: &str) {
        if let Some(m) = self.members.iter_mut().find(|m| m.id == member_id) {
            m.ingress_endpoint = endpoint.to_string();
        }
    }
    pub fn backend(&self) -> &B {
        &self.backend
    }
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }
    /// Leader: sequences an ingress message into the log as a SessionMessageHeader with the
    /// leader's timestamp (Req 23.1); returns the log position after it.
    pub fn offer_ingress(
        &mut self,
        cluster_session_id: i64,
        payload: &[u8],
        now_ns: i64,
    ) -> Result<i64, IngressError> {
        self.check_appendable()?;
        let bytes = encode_session_message(
            self.st.leadership_term_id,
            cluster_session_id,
            now_ns / 1_000_000,
            payload,
        );
        self.backend
            .append_log(&bytes)
            .ok_or(IngressError::BackPressured)
    }

    /// Committed log messages after `from_position` (for services and tests).
    pub fn committed_messages(&self, from_position: i64) -> Vec<(i64, Vec<u8>)> {
        self.backend
            .read_log(from_position, self.st.commit_position)
    }

    /// Events since the last call.
    pub fn take_events(&mut self) -> Vec<ClusterEvent> {
        std::mem::take(&mut self.events)
    }

    fn with_election<T>(
        &mut self,
        transport: &mut dyn ConsensusTransport,
        f: impl FnOnce(&mut Election, &mut ElectionIo<'_>) -> T,
    ) -> Option<T> {
        let mut election = self.election.take()?;
        let result = {
            let mut host = HostView {
                st: &mut self.st,
                backend: &mut self.backend,
                events: &mut self.events,
            };
            let mut io = ElectionIo {
                members: &mut self.members,
                transport,
                host: &mut host,
            };
            f(&mut election, &mut io)
        };
        if election.state() == ElectionState::Closed {
            self.last_election_transitions = std::mem::take(&mut election.transitions);
            self.election = None;
        } else {
            self.election = Some(election);
        }
        Some(result)
    }

    /// Starts an election (`enterElection`).
    pub fn enter_election(&mut self, reason: &str, now_ns: i64) {
        if self.election.is_some() {
            return;
        }
        let append_position = self.backend.append_position();
        let term_base = self
            .backend
            .find_term_entry(self.st.leadership_term_id)
            .map(|e| e.term_base_log_position)
            .unwrap_or(self.st.initial_term_base_log_position);
        self.events.push(ClusterEvent::ElectionStarted {
            reason: reason.to_string(),
        });
        // A snapshot in progress is abandoned; the action is taken again if requested.
        self.pending_snapshot = None;
        self.reset_pending_sessions();
        self.st.role = Role::Follower;
        self.election = Some(Election::new(
            self.st.config,
            false,
            NULL_VALUE as i32,
            self.st.leadership_term_id,
            term_base,
            self.st.commit_position,
            append_position,
            self.st.member_id,
            now_ns,
        ));
    }

    fn record_election_error(&mut self, e: ElectionError) {
        self.events.push(ClusterEvent::ElectionError(e.0));
    }

    /// Once per term led: elections complete in `do_work` or `on_message`, and whatever comes
    /// next must find the state ready. The new leader's log becomes the cluster's log, so its
    /// state covers all of it (upstream replays it in LEADER_REPLAY).
    fn begin_leadership(&mut self, now_ns: i64) {
        if self.is_active_leader() && self.leader_term_notified != Some(self.st.leadership_term_id)
        {
            self.leader_term_notified = Some(self.st.leadership_term_id);
            self.apply_log_to(self.backend.append_position());
            self.on_became_leader(now_ns);
        }
    }

    /// One duty cycle.
    pub fn do_work(&mut self, transport: &mut dyn ConsensusTransport, now_ns: i64) -> usize {
        if self.election.is_some() {
            let work = match self.with_election(transport, |e, io| e.do_work(io, now_ns)) {
                Some(Ok(work)) => work,
                Some(Err(e)) => {
                    self.record_election_error(e);
                    1
                }
                None => 0,
            };
            return work;
        }
        self.begin_leadership(now_ns);
        let mut work = self.backend.poll_follower_log();
        if work == 0 && self.st.role != Role::Leader && self.backend.is_follower_image_closed() {
            // The leader's heartbeats still arrive on the consensus stream, so nothing else
            // would make this member join the log again (`consensusWork`).
            self.enter_election("log disconnected from leader", now_ns);
            return 1;
        }
        match self.st.role {
            Role::Leader => work += self.leader_duty(transport, now_ns),
            _ => work += self.follower_duty(transport, now_ns),
        }
        work += self.apply_committed();
        if self.election.is_none() {
            work += self.process_pending_backups(now_ns);
        }
        if self.is_active_leader() {
            work += self.fire_timers(now_ns);
            work += self.check_control_toggle(now_ns);
            work += self.process_pending_sessions(now_ns);
            work += self.check_session_timeouts(now_ns);
        }
        work
    }

    /// Leader between elections: track the quorum, advance the commit position, heartbeat
    /// followers, step down without an active quorum.
    fn leader_duty(&mut self, transport: &mut dyn ConsensusTransport, now_ns: i64) -> usize {
        let timeout = self.st.config.leader_heartbeat_timeout_ns;
        let append_position = self.backend.append_position();
        let me = self.st.member_id;
        if let Some(m) = self.members.iter_mut().find(|m| m.id == me) {
            m.leadership_term_id = self.st.leadership_term_id;
            m.log_position = append_position;
            m.time_of_last_append_position_ns = now_ns;
        }
        let mut work = 0;
        let quorum =
            quorum_position_in_term(&self.members, self.st.leadership_term_id, now_ns, timeout)
                .min(append_position);
        if quorum > self.st.commit_position {
            self.st.commit_position = quorum;
            self.events
                .push(ClusterEvent::CommitPosition { position: quorum });
            work += 1;
        }
        let heartbeat_due = now_ns
            >= self.st.time_of_last_log_update_ns + self.st.config.leader_heartbeat_interval_ns;
        if heartbeat_due || work > 0 {
            self.st.time_of_last_log_update_ns = now_ns;
            for m in self.members.iter().filter(|m| m.id != me) {
                ConsensusPublisher.commit_position(
                    transport,
                    m.id,
                    self.st.leadership_term_id,
                    self.st.commit_position,
                    me,
                );
            }
            work += 1;
        }
        if !has_active_quorum(&self.members, now_ns, timeout) {
            self.enter_election("inactive follower quorum", now_ns);
            work += 1;
        }
        work
    }

    /// Follower between elections: report the append position, track the notified commit
    /// position and start an election after the leader heartbeat timeout (Req 22.3).
    fn follower_duty(&mut self, transport: &mut dyn ConsensusTransport, now_ns: i64) -> usize {
        let mut work = 0;
        let append_position = self.backend.append_position();
        let commit = self.st.notified_commit_position.min(append_position);
        if commit > self.st.commit_position {
            self.st.commit_position = commit;
            self.events
                .push(ClusterEvent::CommitPosition { position: commit });
            work += 1;
        }
        if append_position != self.st.last_appended_position
            || now_ns
                >= self.st.time_of_last_log_update_ns + self.st.config.leader_heartbeat_interval_ns
        {
            if let Some(leader) = self.st.leader_member_id {
                if ConsensusPublisher.append_position(
                    transport,
                    leader,
                    self.st.leadership_term_id,
                    append_position,
                    self.st.member_id,
                    APPEND_POSITION_FLAG_NONE,
                ) {
                    self.st.time_of_last_log_update_ns = now_ns;
                    self.st.last_appended_position = append_position;
                    work += 1;
                }
            }
        }
        if is_leader_heartbeat_timeout(
            self.st.time_of_last_leader_update_ns,
            now_ns,
            self.st.config.leader_heartbeat_timeout_ns,
        ) {
            self.enter_election("leader heartbeat timeout", now_ns);
            work += 1;
        }
        work
    }

    /// Leader: replays the log to a follower's catch-up endpoint (`onCatchupPosition`).
    fn on_catchup_position(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
        follower_member_id: i32,
        catchup_endpoint: &str,
    ) {
        let term = self
            .election
            .as_ref()
            .map(|e| e.leadership_term_id())
            .unwrap_or(self.st.leadership_term_id);
        if leadership_term_id <= term && self.st.role == Role::Leader {
            if let Some(f) = self.members.iter_mut().find(|m| m.id == follower_member_id) {
                if f.catchup_replay_session_id == NULL_VALUE {
                    f.catchup_replay_session_id = self.backend.start_catchup_replay(
                        follower_member_id,
                        log_position,
                        catchup_endpoint,
                    );
                }
            }
        }
    }

    /// Handles a consensus message (`ConsensusAdapter` dispatch).
    pub fn on_message(
        &mut self,
        transport: &mut dyn ConsensusTransport,
        message: &ConsensusMessage,
        now_ns: i64,
    ) {
        // Leader liveness as upstream: a NewLeadershipTerm/CommitPosition for a term at least
        // ours refreshes the leader update time. During an election only a term at least the
        // candidate term voted in counts: an older term's leader cannot be followed (see
        // `Election::on_new_leadership_term`), so it must not delay a new election either.
        let live_term = self
            .election
            .as_ref()
            .map(|e| e.candidate_term_id().max(self.st.leadership_term_id))
            .unwrap_or(self.st.leadership_term_id);
        match message {
            ConsensusMessage::NewLeadershipTerm(m) if m.leadership_term_id >= live_term => {
                self.st.time_of_last_leader_update_ns = now_ns;
            }
            ConsensusMessage::CommitPosition(m) if m.leadership_term_id >= live_term => {
                self.st.time_of_last_leader_update_ns = now_ns;
            }
            _ => {}
        }
        match message {
            ConsensusMessage::CatchupPosition(m) => {
                self.on_catchup_position(
                    m.leadership_term_id,
                    m.log_position,
                    m.follower_member_id,
                    &m.catchup_endpoint,
                );
                return;
            }
            ConsensusMessage::StopCatchup(m) => {
                let current_term = m.leadership_term_id == self.st.leadership_term_id
                    || self
                        .election
                        .as_ref()
                        .is_some_and(|e| e.leadership_term_id() == m.leadership_term_id);
                if current_term && m.follower_member_id == self.st.member_id {
                    self.backend.remove_catchup_destination();
                }
                return;
            }
            ConsensusMessage::BackupQuery(_)
            | ConsensusMessage::ChallengeResponse(_)
            | ConsensusMessage::HeartbeatRequest(_) => {
                self.on_backup_message(message, now_ns);
                return;
            }
            _ => {}
        }
        if self.election.is_some() {
            if let Some(Err(e)) =
                self.with_election(transport, |e, io| e.on_message(io, message, now_ns))
            {
                self.record_election_error(e);
            }
            return;
        }
        let me = self.st.member_id;
        let timeout = self.st.config.leader_heartbeat_timeout_ns;
        match message {
            ConsensusMessage::CanvassPosition(m) => {
                if self.st.role == Role::Leader && m.leadership_term_id > self.st.leadership_term_id
                {
                    // A member voted in a newer term and will not follow this one: step down
                    // and run for that term (Raft's higher-term rule).
                    self.enter_election("canvass with a newer term", now_ns);
                } else if self.st.role == Role::Leader
                    && m.log_leadership_term_id <= self.st.leadership_term_id
                {
                    if let Some(f) = self
                        .members
                        .iter_mut()
                        .find(|x| x.id == m.follower_member_id)
                    {
                        f.leadership_term_id = m.log_leadership_term_id;
                        f.log_position = m.log_position;
                        f.time_of_last_append_position_ns = now_ns;
                        // stopExistingCatchupReplay: a canvassing follower restarted its
                        // election, so a catch-up replay to it is stale.
                        if f.catchup_replay_session_id != NULL_VALUE {
                            self.backend
                                .stop_catchup_replay(f.id, f.catchup_replay_session_id);
                            f.catchup_replay_session_id = NULL_VALUE;
                        }
                    }
                    let term_base = self
                        .backend
                        .find_term_entry(self.st.leadership_term_id)
                        .map(|e| e.term_base_log_position)
                        .unwrap_or(0);
                    let (next_term, next_base, next_position) =
                        if m.log_leadership_term_id < self.st.leadership_term_id {
                            match self.backend.find_term_entry(m.log_leadership_term_id + 1) {
                                Some(e) => (
                                    e.leadership_term_id,
                                    e.term_base_log_position,
                                    e.log_position,
                                ),
                                None => (self.st.leadership_term_id, term_base, NULL_POSITION),
                            }
                        } else {
                            (NULL_VALUE, NULL_POSITION, NULL_POSITION)
                        };
                    ConsensusPublisher.new_leadership_term(
                        transport,
                        m.follower_member_id,
                        NewLeadershipTerm {
                            log_leadership_term_id: m.log_leadership_term_id,
                            next_leadership_term_id: next_term,
                            next_term_base_log_position: next_base,
                            next_log_position: next_position,
                            leadership_term_id: self.st.leadership_term_id,
                            term_base_log_position: term_base,
                            log_position: self.backend.append_position(),
                            leader_recording_id: self.backend.log_recording_id(),
                            timestamp: now_ns / 1_000_000,
                            leader_member_id: me,
                            log_session_id: self.st.log_session_id,
                            app_version: self.st.config.app_version,
                            is_startup: BooleanType::False,
                            commit_position: self.st.commit_position,
                        },
                    );
                }
            }
            ConsensusMessage::RequestVote(m) => {
                if m.candidate_term_id > self.st.leadership_term_id {
                    self.enter_election("unexpected vote request", now_ns);
                    if let Some(Err(e)) =
                        self.with_election(transport, |e, io| e.on_message(io, message, now_ns))
                    {
                        self.record_election_error(e);
                    }
                }
            }
            ConsensusMessage::NewLeadershipTerm(m) => {
                if self.st.role == Role::Follower
                    && m.leadership_term_id == self.st.leadership_term_id
                    && Some(m.leader_member_id) == self.st.leader_member_id
                {
                    self.st.notified_commit_position =
                        self.st.notified_commit_position.max(m.commit_position);
                } else if m.leadership_term_id > self.st.leadership_term_id {
                    self.enter_election("unexpected new leadership term event", now_ns);
                }
            }
            ConsensusMessage::AppendPosition(m) => {
                if self.st.role == Role::Leader
                    && m.leadership_term_id <= self.st.leadership_term_id
                {
                    if let Some(f) = self
                        .members
                        .iter_mut()
                        .find(|x| x.id == m.follower_member_id)
                    {
                        f.leadership_term_id = m.leadership_term_id;
                        f.log_position = m.log_position;
                        f.time_of_last_append_position_ns = now_ns;
                        track_catchup_completion(
                            &mut self.backend,
                            f,
                            transport,
                            m.leadership_term_id,
                            m.flags,
                        );
                    }
                    let quorum = quorum_position_in_term(
                        &self.members,
                        self.st.leadership_term_id,
                        now_ns,
                        timeout,
                    )
                    .min(self.backend.append_position());
                    if quorum > self.st.commit_position {
                        self.st.commit_position = quorum;
                        self.events
                            .push(ClusterEvent::CommitPosition { position: quorum });
                    }
                }
            }
            ConsensusMessage::CommitPosition(m) => {
                if m.leadership_term_id == self.st.leadership_term_id {
                    if self.st.leader_member_id == Some(m.leader_member_id)
                        && self.st.role == Role::Follower
                    {
                        self.st.notified_commit_position =
                            self.st.notified_commit_position.max(m.log_position);
                    }
                } else if m.leadership_term_id > self.st.leadership_term_id {
                    self.enter_election("unexpected commit position from new leader", now_ns);
                }
            }
            _ => {}
        }
    }
}
