//! [`LogBackend`] over Aeron and the member's local Archive (Req 23.1, 23.2, 23.6, 24.2,
//! 24.4).
//!
//! - **Leader**: the log publication is a manual multi-destination-cast publication with one
//!   destination per follower log endpoint, positioned at the log position and using the
//!   session id of the member's log recording (so every term of the log is one session, as
//!   archive live merge requires). A further destination is the leader's own log endpoint,
//!   where its archive records the log (the Rust driver has no spy subscriptions yet).
//! - **Follower**: the archive replicates the leader's log recording into the member's log
//!   recording: up to a stop position for election log replication, and with the follower's
//!   log endpoint as live destination to join the log (replay from the follower's position,
//!   then merge onto the live log). This takes the place of upstream's catch-up replay into a
//!   tagged multi-destination log subscription, which needs channel tags the Rust driver does
//!   not support; the consensus messages are unchanged.
//! - The recorded log, and snapshots, are read back from the archive's segment files.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use aeron_agrona::counters::{AtomicCounter, RECORD_ALLOCATED};
use aeron_archive::segment::RecordingReader;
use aeron_archive_client::{AeronArchive, RecordingSignal, ReplicationParams, SourceLocation};
use aeron_client::{Aeron, ExclusivePublication, OfferResult};
use aeron_protocol::counter_types::{
    ARCHIVE_RECORDING_POSITION_TYPE_ID, CLUSTER_COMMIT_POSITION_TYPE_ID,
};

use crate::cluster_member::ClusterMember;
use crate::consensus_module::{BackupSource, LogBackend};
use crate::election::{FollowerJoin, ReplicationStatus, TermEntry};
use crate::node_state::NodeStateFile;
use crate::recording_log::{RecordingLog, Snapshot, ENTRY_TYPE_SNAPSHOT, NULL_VALUE};
use crate::snapshot::ToggleState;

/// Stream id of the cluster log (`LOG_STREAM_ID_DEFAULT`).
pub const LOG_STREAM_ID: i32 = 100;
/// Stream id of snapshot recordings (`SNAPSHOT_STREAM_ID_DEFAULT`).
pub const SNAPSHOT_STREAM_ID: i32 = 107;
/// `ClusteredServiceContainer.Configuration.CLUSTER_ID_DEFAULT`.
const CLUSTER_ID: i32 = 0;
/// Initial term id of a new log recording.
const LOG_INITIAL_TERM_ID: i32 = 0;
/// How long to wait for the archive to start or stop a recording.
const RECORDING_TIMEOUT: Duration = Duration::from_secs(10);
/// Delay before retrying a failed follower log replication.
const JOIN_RETRY_DELAY: Duration = Duration::from_millis(200);

const HEADER_LENGTH: usize = 32;
const FLAGS_OFFSET: usize = 5;
const TYPE_OFFSET: usize = 6;
const PAD_TYPE: u16 = 0;
const BEGIN_FLAG: u8 = 0x80;
const END_FLAG: u8 = 0x40;
const FRAME_ALIGNMENT: usize = 32;

/// Backend configuration.
#[derive(Debug, Clone)]
pub struct BackendConfig {
    pub member_id: i32,
    pub members: Vec<ClusterMember>,
    pub archive_dir: PathBuf,
    pub cluster_dir: PathBuf,
    pub log_term_length: usize,
    pub log_mtu: usize,
    /// Channel the archive receives replications on (`endpoint=host:0`).
    pub replication_channel: String,
    pub archive_control_stream_id: i32,
    pub file_sync_level: i32,
}

/// What is needed to read a recording back.
#[derive(Debug, Clone, Copy)]
struct Descriptor {
    start_position: i64,
    stop_position: i64,
    term_length: usize,
    segment_length: usize,
    initial_term_id: i32,
    mtu: usize,
    session_id: i32,
}

/// The follower's log replication with live merge.
#[derive(Debug)]
struct FollowerLog {
    leader: ClusterMember,
    leader_recording_id: i64,
    catchup_destination: bool,
    live_destination: bool,
    replication_id: Option<i64>,
    /// Where the recording joined the stream (`Image.joinPosition()`), once it has.
    join_position: Option<i64>,
    merged: bool,
    ended: bool,
    retry_at: Option<Instant>,
    subscription_id: Option<i64>,
}

/// An election log replication up to a stop position.
#[derive(Debug)]
struct Replication {
    id: Option<i64>,
    stop_position: i64,
    ended: bool,
}

/// The log, its archive recording and the member's persistent state.
pub struct AeronLogBackend<'a> {
    aeron: &'a Aeron,
    archive: RefCell<AeronArchive<'a>>,
    config: BackendConfig,
    this_member: ClusterMember,
    recording_log: RecordingLog,
    node_state: NodeStateFile,
    /// Shows the commit position; the archive bounds cluster backups' replays by it.
    commit_position: AtomicCounter<'static>,
    recording_id: i64,
    descriptor: Option<Descriptor>,
    /// Recorded position when the recording is not active.
    stopped_position: Cell<i64>,
    counter_id: Cell<Option<i32>>,
    last_polled_position: i64,
    publication: Option<ExclusivePublication>,
    leader_recording_subscription: Option<i64>,
    follower: Option<FollowerLog>,
    replication: Option<Replication>,
    replay_to: Option<i64>,
    rng: u64,
    toggle: ToggleState,
    /// Errors to report (the core has no error channel for backend failures).
    errors: RefCell<Vec<String>>,
}

impl std::fmt::Debug for AeronLogBackend<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronLogBackend")
            .field("member_id", &self.config.member_id)
            .field("recording_id", &self.recording_id)
            .field("follower", &self.follower)
            .finish_non_exhaustive()
    }
}

fn udp(endpoint: &str) -> String {
    format!("aeron:udp?endpoint={endpoint}")
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl<'a> AeronLogBackend<'a> {
    pub fn new(
        aeron: &'a Aeron,
        archive: AeronArchive<'a>,
        config: BackendConfig,
    ) -> Result<Self, String> {
        let this_member = config
            .members
            .iter()
            .find(|m| m.id == config.member_id)
            .cloned()
            .ok_or_else(|| format!("member {} is not in the cluster", config.member_id))?;
        let recording_log =
            RecordingLog::open(&config.cluster_dir, true).map_err(|e| e.to_string())?;
        let node_state = NodeStateFile::open(&config.cluster_dir).map_err(|e| e.to_string())?;
        // `ClusterCounters.allocate`: the key is the cluster id.
        let (_, counter_id) = aeron
            .add_counter(
                CLUSTER_COMMIT_POSITION_TYPE_ID,
                &CLUSTER_ID.to_le_bytes(),
                &format!("Cluster commit-pos: - clusterId={CLUSTER_ID}"),
            )
            .map_err(|e| e.to_string())?;
        let commit_position =
            AtomicCounter::new(aeron.counters_reader().values_buffer(), counter_id)
                .map_err(|e| e.to_string())?;
        let recording_id = recording_log.find_last_term_recording_id();
        let seed =
            (now_ms() as u64) ^ (config.member_id as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut backend = Self {
            aeron,
            archive: RefCell::new(archive),
            config,
            this_member,
            recording_log,
            node_state,
            commit_position,
            recording_id,
            descriptor: None,
            stopped_position: Cell::new(0),
            counter_id: Cell::new(None),
            last_polled_position: 0,
            publication: None,
            leader_recording_subscription: None,
            follower: None,
            replication: None,
            replay_to: None,
            rng: seed | 1,
            toggle: ToggleState::Neutral,
            errors: RefCell::new(Vec::new()),
        };
        if backend.recording_id != NULL_VALUE {
            backend.load_descriptor()?;
        }
        Ok(backend)
    }

    /// Errors since the last call.
    pub fn take_errors(&self) -> Vec<String> {
        std::mem::take(&mut self.errors.borrow_mut())
    }

    fn error(&self, message: impl Into<String>) {
        self.errors.borrow_mut().push(message.into());
    }

    fn load_descriptor(&mut self) -> Result<(), String> {
        let descriptor = self.describe(self.recording_id)?;
        self.stopped_position.set(if descriptor.stop_position >= 0 {
            descriptor.stop_position
        } else {
            descriptor.start_position
        });
        self.descriptor = Some(descriptor);
        Ok(())
    }

    fn describe(&self, recording_id: i64) -> Result<Descriptor, String> {
        let mut found = None;
        self.archive
            .borrow_mut()
            .list_recording(recording_id, |d| {
                found = Some(Descriptor {
                    start_position: d.start_position,
                    stop_position: d.stop_position,
                    term_length: d.term_buffer_length as usize,
                    segment_length: d.segment_file_length as usize,
                    initial_term_id: d.initial_term_id,
                    mtu: d.mtu_length as usize,
                    session_id: d.session_id,
                })
            })
            .map_err(|e| e.to_string())?;
        found.ok_or_else(|| format!("unknown recording {recording_id}"))
    }

    /// The archive's recording position counter of `recording_id`, if it is recording.
    fn find_counter(&self, recording_id: i64) -> Option<i32> {
        let counters = self.aeron.counters_reader();
        let mut found = None;
        let _ = counters.for_each(|id, type_id, key, _| {
            if found.is_none()
                && type_id == ARCHIVE_RECORDING_POSITION_TYPE_ID
                && i64::from_le_bytes(key[0..8].try_into().expect("8 bytes")) == recording_id
            {
                found = Some(id);
            }
        });
        found
    }

    /// A recording position counter for the session `session_id`: `(counter id, recording id)`.
    fn find_counter_by_session(&self, session_id: i32) -> Option<(i32, i64)> {
        let counters = self.aeron.counters_reader();
        let mut found = None;
        let _ = counters.for_each(|id, type_id, key, _| {
            if found.is_none()
                && type_id == ARCHIVE_RECORDING_POSITION_TYPE_ID
                && i32::from_le_bytes(key[8..12].try_into().expect("4 bytes")) == session_id
            {
                found = Some((
                    id,
                    i64::from_le_bytes(key[0..8].try_into().expect("8 bytes")),
                ));
            }
        });
        found
    }

    /// The active counter of the log recording, validated.
    fn active_counter(&self) -> Option<i32> {
        if self.recording_id == NULL_VALUE {
            return None;
        }
        let counters = self.aeron.counters_reader();
        if let Some(id) = self.counter_id.get() {
            let valid = counters.counter_state(id).ok() == Some(RECORD_ALLOCATED)
                && counters.counter_type_id(id).ok() == Some(ARCHIVE_RECORDING_POSITION_TYPE_ID)
                && counters.counter_key(id).ok().is_some_and(|k| {
                    i64::from_le_bytes(k[0..8].try_into().expect("8 bytes")) == self.recording_id
                });
            if valid {
                return Some(id);
            }
            self.counter_id.set(None);
        }
        let id = self.find_counter(self.recording_id)?;
        self.counter_id.set(Some(id));
        Some(id)
    }

    fn is_recording(&self) -> bool {
        self.active_counter().is_some()
    }

    /// Waits until the log recording stopped, then refreshes its stop position.
    fn await_recording_stopped(&mut self) {
        if self.recording_id == NULL_VALUE {
            return;
        }
        let deadline = Instant::now() + RECORDING_TIMEOUT;
        while self.is_recording() && Instant::now() < deadline {
            self.archive.borrow_mut().poll_for_recording_signals(|_| {});
            std::thread::sleep(Duration::from_millis(1));
        }
        let r = self
            .archive
            .borrow_mut()
            .get_stop_position(self.recording_id);
        match r {
            Ok(p) if p >= 0 => self.stopped_position.set(p),
            Ok(_) => {}
            Err(e) => self.error(format!("stop position: {e}")),
        }
    }

    /// Housekeeping each duty cycle: recording signals of replications, retries.
    pub fn poll(&mut self) -> usize {
        let mut signals = Vec::new();
        let work = self
            .archive
            .borrow_mut()
            .poll_for_recording_signals(|s| signals.push(s.clone()));
        for s in signals {
            self.on_signal(
                s.correlation_id,
                s.recording_id,
                s.subscription_id,
                s.position,
                s.signal,
            );
        }
        if let Some(f) = self.follower.as_mut() {
            if f.ended && !f.merged && f.retry_at.is_none() {
                f.retry_at = Some(Instant::now() + JOIN_RETRY_DELAY);
            }
        }
        if !self.is_recording() && self.recording_id != NULL_VALUE {
            // Keep the stop position current once the recording stopped.
            if let Some(d) = self.descriptor {
                let p = self.stopped_position.get();
                if p < d.start_position {
                    self.stopped_position.set(d.start_position);
                }
            }
        }
        work
    }

    fn adopt_recording(&mut self, recording_id: i64) {
        if recording_id != NULL_VALUE && self.recording_id != recording_id {
            self.recording_id = recording_id;
            self.counter_id.set(None);
            if let Err(e) = self.load_descriptor() {
                self.error(format!("recording {recording_id}: {e}"));
            }
        }
    }

    fn on_signal(
        &mut self,
        correlation_id: i64,
        recording_id: i64,
        subscription_id: i64,
        position: i64,
        signal: RecordingSignal,
    ) {
        let is_replication = self
            .replication
            .as_ref()
            .is_some_and(|r| r.id == Some(correlation_id));
        let is_follower = self
            .follower
            .as_ref()
            .is_some_and(|f| f.replication_id == Some(correlation_id));
        if !is_replication && !is_follower {
            return;
        }
        if matches!(signal, RecordingSignal::Replicate | RecordingSignal::Extend) {
            self.adopt_recording(recording_id);
        }
        if is_replication {
            let r = self.replication.as_mut().expect("replication");
            if signal == RecordingSignal::ReplicateEnd {
                r.ended = true;
            }
        } else {
            let f = self.follower.as_mut().expect("follower");
            match signal {
                // REPLICATE only creates the recording; EXTEND carries the position at which
                // the image joined it.
                RecordingSignal::Extend => {
                    f.join_position = Some(position);
                    f.subscription_id = Some(subscription_id);
                }
                RecordingSignal::Merge => f.merged = true,
                RecordingSignal::ReplicateEnd => f.ended = true,
                _ => {}
            }
        }
        if signal == RecordingSignal::ReplicateEnd || signal == RecordingSignal::Sync {
            self.refresh_stop_position();
        }
    }

    fn refresh_stop_position(&mut self) {
        if self.recording_id == NULL_VALUE {
            return;
        }
        let r = self
            .archive
            .borrow_mut()
            .get_max_recorded_position(self.recording_id);
        if let Ok(p) = r {
            if p >= 0 {
                self.stopped_position.set(p);
            }
        }
    }

    fn start_follower_replication(&mut self) {
        let Some(f) = self.follower.as_ref() else {
            return;
        };
        if f.leader_recording_id == NULL_VALUE {
            return;
        }
        let params = ReplicationParams {
            dst_recording_id: self.recording_id,
            live_destination: udp(&self.this_member.log_endpoint),
            replication_channel: self.config.replication_channel.clone(),
            ..ReplicationParams::default()
        };
        let src = udp(&f.leader.archive_endpoint);
        let leader_recording_id = f.leader_recording_id;
        let result = self.archive.borrow_mut().replicate(
            leader_recording_id,
            self.config.archive_control_stream_id,
            &src,
            params,
        );
        let f = self.follower.as_mut().expect("follower");
        match result {
            Ok(id) => {
                f.replication_id = Some(id);
                f.ended = false;
                f.join_position = None;
                f.merged = false;
                f.retry_at = None;
            }
            Err(e) => {
                f.retry_at = Some(Instant::now() + JOIN_RETRY_DELAY);
                let message = format!("log replication from member {}: {e}", f.leader.id);
                self.error(message);
            }
        }
    }

    fn stop_follower(&mut self) {
        if let Some(f) = self.follower.take() {
            if let Some(id) = f.replication_id.filter(|_| !f.ended) {
                let _ = self.archive.borrow_mut().stop_replication(id);
            }
            if let Some(sub) = f.subscription_id.filter(|_| f.merged) {
                let _ = self.archive.borrow_mut().stop_recording_subscription(sub);
            }
        }
    }

    fn stop_leader(&mut self) {
        if let Some(p) = self.publication.take() {
            p.close();
        }
        if let Some(sub) = self.leader_recording_subscription.take() {
            let _ = self.archive.borrow_mut().stop_recording_subscription(sub);
        }
    }

    /// Messages of `recording_id` in `[from, to)`: `(position after, message)`.
    fn read_recording(
        &self,
        recording_id: i64,
        d: &Descriptor,
        from: i64,
        to: i64,
    ) -> Vec<(i64, Vec<u8>)> {
        let mut out = Vec::new();
        if to <= from {
            return out;
        }
        let mut reader = RecordingReader::new(
            &self.config.archive_dir,
            recording_id,
            d.start_position,
            d.term_length,
            d.segment_length,
        );
        let mut buffer = Vec::new();
        let mut message: Vec<u8> = Vec::new();
        let mut position = from;
        while position < to {
            let covered = match reader.read(position, to, 64 * 1024, &mut buffer) {
                Ok(n) => n,
                Err(e) => {
                    self.error(format!("read recording {recording_id} at {position}: {e}"));
                    break;
                }
            };
            if covered == 0 {
                break;
            }
            let mut offset = 0usize;
            let mut at = position;
            while offset + HEADER_LENGTH <= buffer.len() {
                let frame_length =
                    i32::from_le_bytes(buffer[offset..offset + 4].try_into().expect("4 bytes"))
                        as usize;
                let frame_type = u16::from_le_bytes([
                    buffer[offset + TYPE_OFFSET],
                    buffer[offset + TYPE_OFFSET + 1],
                ]);
                if frame_type == PAD_TYPE {
                    // Padding is returned alone and covers the rest of the read.
                    at = position + covered as i64;
                    break;
                }
                let aligned = frame_length.div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
                let flags = buffer[offset + FLAGS_OFFSET];
                let payload = &buffer[offset + HEADER_LENGTH..offset + frame_length];
                if flags & BEGIN_FLAG != 0 {
                    message.clear();
                }
                message.extend_from_slice(payload);
                at += aligned as i64;
                if flags & END_FLAG != 0 {
                    out.push((at, std::mem::take(&mut message)));
                }
                offset += aligned;
            }
            position += covered as i64;
            debug_assert_eq!(at, position);
        }
        out
    }

    fn next_random(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    /// The control toggle (in-process: the node sets it through its handle).
    pub fn set_toggle(&mut self, state: ToggleState) {
        self.toggle = state;
    }

    /// Publishes the member's commit position in its counter.
    pub fn set_commit_position(&self, position: i64) {
        self.commit_position.set_ordered(position);
    }

    pub fn recording_log(&self) -> &RecordingLog {
        &self.recording_log
    }
}

impl LogBackend for AeronLogBackend<'_> {
    fn log_recording_id(&self) -> i64 {
        self.recording_id
    }

    fn append_position(&self) -> i64 {
        if let Some(id) = self.active_counter() {
            if let Ok(value) = self.aeron.counters_reader().counter_value(id) {
                // An extended recording's counter can read 0 until the archive sets it to the
                // join position; the recording never goes below its previous stop position
                // while active (truncation only happens when it is stopped).
                let value = value.max(self.stopped_position.get());
                self.stopped_position.set(value);
                return value;
            }
        }
        self.stopped_position.get()
    }

    fn recovered_commit_position(&self) -> i64 {
        if let Some(last) = self.recording_log.find_last_term() {
            if last.log_position != NULL_VALUE {
                return last.log_position;
            }
        }
        self.recording_log
            .entries()
            .iter()
            .rev()
            .find(|e| e.is_valid && e.entry_type == ENTRY_TYPE_SNAPSHOT)
            .map(|e| e.log_position)
            .unwrap_or(0)
    }

    fn add_log_publication(&mut self, _leadership_term_id: i64, position: i64) -> i32 {
        self.stop_follower();
        self.stop_leader();
        self.await_recording_stopped();
        let (session_id, term_length, mtu, initial_term_id) = match self.descriptor {
            Some(d) => (d.session_id, d.term_length, d.mtu, d.initial_term_id),
            None => (
                (self.next_random() as i32 & 0x3FFF_FFFF) | 1,
                self.config.log_term_length,
                self.config.log_mtu,
                LOG_INITIAL_TERM_ID,
            ),
        };
        let bits = term_length.trailing_zeros();
        let term_id = initial_term_id.wrapping_add((position >> bits) as i32);
        let term_offset = position & (term_length as i64 - 1);
        let channel = format!(
            "aeron:udp?control-mode=manual|term-length={term_length}|mtu={mtu}|init-term-id={initial_term_id}|term-id={term_id}|term-offset={term_offset}|session-id={session_id}|alias=log"
        );
        let publication = match self
            .aeron
            .add_exclusive_publication(&channel, LOG_STREAM_ID)
        {
            Ok(p) => p,
            Err(e) => {
                self.error(format!("log publication: {e}"));
                return session_id;
            }
        };
        let registration_id = publication.registration_id();
        let mut endpoints: Vec<String> = self
            .config
            .members
            .iter()
            .filter(|m| m.id != self.config.member_id)
            .map(|m| m.log_endpoint.clone())
            .collect();
        endpoints.push(self.this_member.log_endpoint.clone());
        for endpoint in endpoints {
            if let Err(e) = self.aeron.add_destination(registration_id, &udp(&endpoint)) {
                self.error(format!("log destination {endpoint}: {e}"));
            }
        }
        let record_channel = format!(
            "aeron:udp?endpoint={}|session-id={session_id}",
            self.this_member.log_endpoint
        );
        let result = if self.recording_id != NULL_VALUE {
            self.archive.borrow_mut().extend_recording(
                self.recording_id,
                &record_channel,
                LOG_STREAM_ID,
                SourceLocation::Remote,
                false,
            )
        } else {
            self.archive.borrow_mut().start_recording(
                &record_channel,
                LOG_STREAM_ID,
                SourceLocation::Remote,
                false,
            )
        };
        match result {
            Ok(subscription_id) => self.leader_recording_subscription = Some(subscription_id),
            Err(e) => self.error(format!("record log: {e}")),
        }
        // The recording must start before anything is appended, so it joins at `position`
        // and the NewLeadershipTerm carries the recording id.
        let deadline = Instant::now() + RECORDING_TIMEOUT;
        loop {
            if let Some((_, recording_id)) = self.find_counter_by_session(session_id) {
                self.adopt_recording(recording_id);
                break;
            }
            if Instant::now() >= deadline {
                self.error("log recording did not start");
                break;
            }
            self.archive.borrow_mut().poll_for_recording_signals(|_| {});
            std::thread::sleep(Duration::from_millis(1));
        }
        self.publication = Some(publication);
        session_id
    }

    fn disconnect_log(&mut self) {
        self.stop_follower();
        self.stop_leader();
        if let Some(r) = self.replication.take() {
            if let Some(id) = r.id.filter(|_| !r.ended) {
                let _ = self.archive.borrow_mut().stop_replication(id);
            }
        }
    }

    fn append_log(&mut self, message: &[u8]) -> Option<i64> {
        // Only append while the archive records the log, so nothing is appended unrecorded.
        if self.publication.is_none() || !self.is_recording() {
            return None;
        }
        let publication = self.publication.as_mut()?;
        match publication.offer(message) {
            Ok(OfferResult::Position(p)) => Some(p),
            _ => None,
        }
    }

    fn read_log(&self, from_position: i64, to_position: i64) -> Vec<(i64, Vec<u8>)> {
        match self.descriptor {
            Some(d) if self.recording_id != NULL_VALUE => {
                let to = to_position.min(self.append_position());
                self.read_recording(
                    self.recording_id,
                    &d,
                    from_position.max(d.start_position),
                    to,
                )
            }
            _ => Vec::new(),
        }
    }

    fn start_log_replay(&mut self, _from_position: i64, to_position: i64) {
        self.replay_to = Some(to_position);
    }

    fn poll_log_replay(&mut self) -> (usize, Option<i64>) {
        (0, self.replay_to)
    }

    fn stop_log_replay(&mut self) {
        self.replay_to = None;
    }

    fn start_log_replication(
        &mut self,
        leader: &ClusterMember,
        leader_recording_id: i64,
        stop_position: i64,
    ) {
        self.stop_follower();
        self.stop_leader();
        self.await_recording_stopped();
        let params = ReplicationParams {
            dst_recording_id: self.recording_id,
            stop_position,
            replication_channel: self.config.replication_channel.clone(),
            ..ReplicationParams::default()
        };
        let id = match self.archive.borrow_mut().replicate(
            leader_recording_id,
            self.config.archive_control_stream_id,
            &udp(&leader.archive_endpoint),
            params,
        ) {
            Ok(id) => Some(id),
            Err(e) => {
                self.error(format!("log replication from member {}: {e}", leader.id));
                None
            }
        };
        self.replication = Some(Replication {
            id,
            stop_position,
            ended: id.is_none(),
        });
    }

    fn poll_log_replication(&mut self) -> ReplicationStatus {
        let position = self.append_position();
        let Some(r) = self.replication.as_ref() else {
            return ReplicationStatus {
                work: 0,
                position,
                done: true,
            };
        };
        let done = (r.ended || position >= r.stop_position) && !self.is_recording();
        ReplicationStatus {
            work: 0,
            position,
            done,
        }
    }

    fn stop_log_replication(&mut self) {
        if let Some(r) = self.replication.take() {
            if let Some(id) = r.id.filter(|_| !r.ended) {
                let _ = self.archive.borrow_mut().stop_replication(id);
            }
        }
        self.await_recording_stopped();
    }

    fn add_follower_log_subscription(
        &mut self,
        _log_session_id: i32,
        catchup: bool,
        leader: &ClusterMember,
        leader_recording_id: i64,
    ) {
        self.stop_follower();
        self.stop_leader();
        self.follower = Some(FollowerLog {
            leader: leader.clone(),
            leader_recording_id,
            catchup_destination: catchup,
            live_destination: false,
            replication_id: None,
            join_position: None,
            merged: false,
            ended: false,
            retry_at: None,
            subscription_id: None,
        });
    }

    fn has_follower_log_subscription(&self) -> bool {
        self.follower.is_some()
    }

    fn close_follower_log_subscription(&mut self) {
        self.stop_follower();
    }

    fn try_join_log_as_follower(&mut self, _log_session_id: i32) -> FollowerJoin {
        let Some(f) = self.follower.as_ref() else {
            return FollowerJoin::NoImage;
        };
        let start = match f.replication_id {
            None => f.retry_at.is_none_or(|at| Instant::now() >= at),
            Some(_) => f.ended && !f.merged && f.retry_at.is_some_and(|at| Instant::now() >= at),
        };
        if start {
            // A previous attempt ended (e.g. the leader's recording was not active yet).
            if f.replication_id.is_some() {
                self.await_recording_stopped();
            }
            self.start_follower_replication();
        }
        let f = self.follower.as_ref().expect("follower");
        match f.join_position {
            Some(join_position) if !f.ended => FollowerJoin::Joined { join_position },
            _ => FollowerJoin::NoImage,
        }
    }

    fn poll_follower_log(&mut self) -> usize {
        let position = self.append_position();
        if position > self.last_polled_position {
            self.last_polled_position = position;
            1
        } else {
            0
        }
    }

    fn is_follower_image_closed(&self) -> bool {
        self.follower
            .as_ref()
            .is_some_and(|f| (f.ended && !f.merged) || (f.merged && !self.is_recording()))
    }

    fn has_catchup_destination(&self) -> bool {
        self.follower
            .as_ref()
            .is_some_and(|f| f.catchup_destination)
    }

    fn remove_catchup_destination(&mut self) {
        if let Some(f) = self.follower.as_mut() {
            f.catchup_destination = false;
        }
    }

    fn has_live_destination(&self) -> bool {
        self.follower.as_ref().is_some_and(|f| f.live_destination)
    }

    fn add_live_destination(&mut self) {
        if let Some(f) = self.follower.as_mut() {
            f.live_destination = true;
        }
    }

    fn start_catchup_replay(
        &mut self,
        _follower_member_id: i32,
        _position: i64,
        _endpoint: &str,
    ) -> i64 {
        // Followers catch up by replicating this member's log recording; the id only marks
        // the follower as catching up so StopCatchup is sent once it reaches the log.
        1
    }

    fn stop_catchup_replay(&mut self, _follower_member_id: i32, _replay_session_id: i64) {}

    fn truncate_log(&mut self, _leadership_term_id: i64, position: i64) {
        self.disconnect_log();
        self.await_recording_stopped();
        if self.recording_id == NULL_VALUE {
            return;
        }
        match self
            .archive
            .borrow_mut()
            .truncate_recording(self.recording_id, position)
        {
            Ok(()) => self.stopped_position.set(position),
            Err(e) => self.error(format!("truncate log to {position}: {e}")),
        }
    }

    fn ensure_recording_log_coherent(
        &mut self,
        recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
    ) -> Result<(), String> {
        let recording_id = if recording_id == NULL_VALUE {
            self.recording_id
        } else {
            recording_id
        };
        self.recording_log
            .ensure_coherent(
                recording_id,
                initial_log_leadership_term_id,
                initial_term_base_log_position,
                leadership_term_id,
                term_base_log_position,
                log_position,
                timestamp,
                self.config.file_sync_level,
            )
            .map_err(|e| e.to_string())
    }

    fn find_term_entry(&self, leadership_term_id: i64) -> Option<TermEntry> {
        self.recording_log
            .find_term_entry(leadership_term_id)
            .map(|e| TermEntry {
                leadership_term_id: e.leadership_term_id,
                term_base_log_position: e.term_base_log_position,
                log_position: e.log_position,
            })
    }

    fn candidate_term_id(&self) -> i64 {
        self.node_state.candidate_term().candidate_term_id
    }

    fn set_candidate_term_id(&mut self, candidate_term_id: i64) {
        let position = self.append_position();
        if let Err(e) = self
            .node_state
            .update_candidate_term(candidate_term_id, position, now_ms())
        {
            self.error(format!("node state: {e}"));
        }
    }

    fn random(&mut self) -> f64 {
        (self.next_random() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn record_snapshot(&mut self, fragments: &[Vec<u8>]) -> i64 {
        let session_id = (self.next_random() as i32 & 0x3FFF_FFFF) | 1;
        let channel = format!("aeron:ipc?term-length=1m|alias=snapshot|session-id={session_id}");
        let mut publication = match self
            .aeron
            .add_exclusive_publication(&channel, SNAPSHOT_STREAM_ID)
        {
            Ok(p) => p,
            Err(e) => {
                self.error(format!("snapshot publication: {e}"));
                return NULL_VALUE;
            }
        };
        let subscription_id = match self.archive.borrow_mut().start_recording(
            &channel,
            SNAPSHOT_STREAM_ID,
            SourceLocation::Local,
            true,
        ) {
            Ok(id) => id,
            Err(e) => {
                self.error(format!("record snapshot: {e}"));
                return NULL_VALUE;
            }
        };
        let deadline = Instant::now() + RECORDING_TIMEOUT;
        let (counter_id, recording_id) = loop {
            if let Some(found) = self.find_counter_by_session(session_id) {
                break found;
            }
            if Instant::now() >= deadline {
                self.error("snapshot recording did not start");
                let _ = self
                    .archive
                    .borrow_mut()
                    .stop_recording_subscription(subscription_id);
                return NULL_VALUE;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        let mut position = 0;
        for fragment in fragments {
            loop {
                match publication.offer(fragment) {
                    Ok(OfferResult::Position(p)) => {
                        position = p;
                        break;
                    }
                    Ok(OfferResult::Closed) | Err(_) => {
                        self.error("snapshot publication closed");
                        return NULL_VALUE;
                    }
                    Ok(_) if Instant::now() < deadline => std::thread::yield_now(),
                    Ok(_) => {
                        self.error("snapshot publication back pressured");
                        return NULL_VALUE;
                    }
                }
            }
        }
        let counters = self.aeron.counters_reader();
        while counters.counter_value(counter_id).unwrap_or(0) < position {
            if Instant::now() >= deadline {
                self.error("snapshot not recorded in time");
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let _ = self
            .archive
            .borrow_mut()
            .stop_recording_subscription(subscription_id);
        publication.close();
        recording_id
    }

    fn read_snapshot(&self, recording_id: i64) -> Option<Vec<Vec<u8>>> {
        let d = self.describe(recording_id).ok()?;
        let stop = if d.stop_position >= 0 {
            d.stop_position
        } else {
            return None;
        };
        let messages = self.read_recording(recording_id, &d, d.start_position, stop);
        Some(messages.into_iter().map(|(_, m)| m).collect())
    }

    fn append_snapshot_entries(&mut self, entries: &[Snapshot]) -> Result<(), String> {
        for e in entries {
            self.recording_log
                .append_snapshot(
                    e.recording_id,
                    e.leadership_term_id,
                    e.term_base_log_position,
                    e.log_position,
                    e.timestamp,
                    e.service_id,
                )
                .map_err(|e| e.to_string())?;
        }
        self.recording_log
            .force(self.config.file_sync_level)
            .map_err(|e| e.to_string())
    }

    fn snapshot_entries(&self) -> Vec<Snapshot> {
        self.recording_log
            .entries()
            .iter()
            .filter(|e| e.is_valid && e.entry_type == ENTRY_TYPE_SNAPSHOT)
            .map(Snapshot::from)
            .collect()
    }

    fn backup_source(&self, log_position: i64, service_count: usize) -> Option<BackupSource> {
        let last = self.recording_log.find_last_term()?;
        Some(BackupSource {
            log_recording_id: last.recording_id,
            leadership_term_id: last.leadership_term_id,
            term_base_log_position: last.term_base_log_position,
            commit_position_counter_id: self.commit_position.id(),
            snapshots: self
                .recording_log
                .find_snapshot_at_or_before_or_lowest(log_position, service_count)
                .unwrap_or_default(),
        })
    }

    fn control_toggle(&self) -> ToggleState {
        self.toggle
    }

    fn set_control_toggle(&mut self, state: ToggleState) {
        self.toggle = state;
    }
}
