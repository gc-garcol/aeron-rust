//! Recording log (`io.aeron.cluster.RecordingLog` at 1.53.0): the history of leadership terms
//! and snapshots of a cluster member, in `recording.log` (Req 24.3).
//!
//! File layout (little-endian), one record per entry aligned to 64 bytes:
//!
//! | offset | field |
//! |-------:|-------|
//! | 0  | recording id (i64) |
//! | 8  | leadership term id (i64) |
//! | 16 | log position at the beginning of the term (i64) |
//! | 24 | log position when the entry was created or committed (i64) |
//! | 32 | timestamp (i64) |
//! | 40 | service id (i32) |
//! | 44 | entry type (i32), top bit set when the entry was invalidated |
//! | 48 | archive endpoint (i32 length + ASCII), standby snapshots only |
//!
//! An entry type of -1 marks a removed entry, which is skipped on load.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

/// File name of the recording log.
pub const RECORDING_LOG_FILE_NAME: &str = "recording.log";
/// A log of messages within a leadership term.
pub const ENTRY_TYPE_TERM: i32 = 0;
/// A snapshot of a service or the consensus module.
pub const ENTRY_TYPE_SNAPSHOT: i32 = 1;
/// A snapshot held by a remote (standby) archive.
pub const ENTRY_TYPE_STANDBY_SNAPSHOT: i32 = 2;
/// Set in the entry type of an invalidated entry.
pub const ENTRY_TYPE_INVALID_FLAG: i32 = i32::MIN;

pub const RECORDING_ID_OFFSET: usize = 0;
pub const LEADERSHIP_TERM_ID_OFFSET: usize = 8;
pub const TERM_BASE_LOG_POSITION_OFFSET: usize = 16;
pub const LOG_POSITION_OFFSET: usize = 24;
pub const TIMESTAMP_OFFSET: usize = 32;
pub const SERVICE_ID_OFFSET: usize = 40;
pub const ENTRY_TYPE_OFFSET: usize = 44;
pub const ENDPOINT_OFFSET: usize = 48;
/// Maximum serialised length of an entry.
pub const MAX_ENTRY_LENGTH: usize = 4096;
/// Maximum archive endpoint length.
pub const MAX_ENDPOINT_LENGTH: usize = MAX_ENTRY_LENGTH - ENDPOINT_OFFSET - 4;
const RECORD_ALIGNMENT: u64 = 64;

/// `Aeron.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;
/// Service id of the consensus module (`ConsensusModule.Configuration.SERVICE_ID`).
pub const CONSENSUS_MODULE_SERVICE_ID: i32 = -1;

/// Errors of the recording log.
#[derive(Debug, thiserror::Error)]
pub enum RecordingLogError {
    #[error("recording log I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Invalid(String),
}

pub type Result<T> = std::result::Result<T, RecordingLogError>;

fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(RecordingLogError::Invalid(message.into()))
}

/// An entry of the recording log (`RecordingLog.Entry`).
#[derive(Debug, Clone)]
pub struct Entry {
    pub recording_id: i64,
    pub leadership_term_id: i64,
    pub term_base_log_position: i64,
    pub log_position: i64,
    pub timestamp: i64,
    pub service_id: i32,
    pub entry_type: i32,
    /// Index of the entry in the file.
    pub entry_index: i32,
    pub is_valid: bool,
    /// Archive holding a standby snapshot.
    pub archive_endpoint: Option<String>,
    /// File offset of the entry.
    position: u64,
}

impl PartialEq for Entry {
    /// As upstream: equality ignores the file position and the endpoint.
    fn eq(&self, o: &Self) -> bool {
        self.recording_id == o.recording_id
            && self.leadership_term_id == o.leadership_term_id
            && self.term_base_log_position == o.term_base_log_position
            && self.log_position == o.log_position
            && self.timestamp == o.timestamp
            && self.service_id == o.service_id
            && self.entry_type == o.entry_type
            && self.entry_index == o.entry_index
            && self.is_valid == o.is_valid
    }
}

impl Eq for Entry {}

impl Entry {
    /// Serialised length including alignment.
    pub fn length(&self) -> usize {
        let unaligned = match (&self.archive_endpoint, self.entry_type) {
            (Some(endpoint), ENTRY_TYPE_STANDBY_SNAPSHOT) => ENDPOINT_OFFSET + 4 + endpoint.len(),
            _ => ENDPOINT_OFFSET,
        };
        unaligned.div_ceil(RECORD_ALIGNMENT as usize) * RECORD_ALIGNMENT as usize
    }

    /// File offset of the entry.
    pub fn file_position(&self) -> u64 {
        self.position
    }

    fn encode(&self) -> Vec<u8> {
        let mut b = vec![0u8; self.length()];
        b[RECORDING_ID_OFFSET..8].copy_from_slice(&self.recording_id.to_le_bytes());
        b[LEADERSHIP_TERM_ID_OFFSET..16].copy_from_slice(&self.leadership_term_id.to_le_bytes());
        b[TERM_BASE_LOG_POSITION_OFFSET..24]
            .copy_from_slice(&self.term_base_log_position.to_le_bytes());
        b[LOG_POSITION_OFFSET..32].copy_from_slice(&self.log_position.to_le_bytes());
        b[TIMESTAMP_OFFSET..40].copy_from_slice(&self.timestamp.to_le_bytes());
        b[SERVICE_ID_OFFSET..44].copy_from_slice(&self.service_id.to_le_bytes());
        let entry_type = if self.is_valid {
            self.entry_type
        } else {
            self.entry_type | ENTRY_TYPE_INVALID_FLAG
        };
        b[ENTRY_TYPE_OFFSET..48].copy_from_slice(&entry_type.to_le_bytes());
        if let Some(endpoint) = &self.archive_endpoint {
            if self.entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT {
                b[ENDPOINT_OFFSET..ENDPOINT_OFFSET + 4]
                    .copy_from_slice(&(endpoint.len() as i32).to_le_bytes());
                b[ENDPOINT_OFFSET + 4..ENDPOINT_OFFSET + 4 + endpoint.len()]
                    .copy_from_slice(endpoint.as_bytes());
            }
        }
        b
    }

    fn is_valid_term(&self) -> bool {
        self.is_valid && self.entry_type == ENTRY_TYPE_TERM
    }

    fn is_valid_snapshot(&self) -> bool {
        self.is_valid && self.entry_type == ENTRY_TYPE_SNAPSHOT
    }

    fn is_valid_any_snapshot(&self) -> bool {
        self.is_valid
            && (self.entry_type == ENTRY_TYPE_SNAPSHOT
                || self.entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT)
    }
}

/// Upstream `ENTRY_COMPARATOR`: by term, term base position, then terms before snapshots,
/// terms by entry index, snapshots by log position then descending service id.
fn compare(e1: &Entry, e2: &Entry) -> Ordering {
    e1.leadership_term_id
        .cmp(&e2.leadership_term_id)
        .then(e1.term_base_log_position.cmp(&e2.term_base_log_position))
        .then_with(|| {
            if e1.entry_type != e2.entry_type {
                if e1.entry_type == ENTRY_TYPE_SNAPSHOT {
                    return Ordering::Greater;
                }
                if e2.entry_type == ENTRY_TYPE_SNAPSHOT {
                    return Ordering::Less;
                }
                return e1.entry_type.cmp(&e2.entry_type);
            }
            if e1.entry_type == ENTRY_TYPE_TERM {
                e1.entry_index.cmp(&e2.entry_index)
            } else {
                e1.log_position
                    .cmp(&e2.log_position)
                    .then(e2.service_id.cmp(&e1.service_id))
            }
        })
}

/// A snapshot step of a recovery plan (`RecordingLog.Snapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    pub recording_id: i64,
    pub leadership_term_id: i64,
    pub term_base_log_position: i64,
    pub log_position: i64,
    pub timestamp: i64,
    pub service_id: i32,
}

impl From<&Entry> for Snapshot {
    fn from(e: &Entry) -> Self {
        Self {
            recording_id: e.recording_id,
            leadership_term_id: e.leadership_term_id,
            term_base_log_position: e.term_base_log_position,
            log_position: e.log_position,
            timestamp: e.timestamp,
            service_id: e.service_id,
        }
    }
}

/// Extent of an archive recording as needed by recovery (`RecordingExtent`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordingExtent {
    pub start_position: i64,
    pub stop_position: i64,
    pub initial_term_id: i32,
    pub term_buffer_length: i32,
    pub mtu_length: i32,
    pub session_id: i32,
}

/// Looks up recordings in the local archive (an `AeronArchive` in production, a map in
/// simulation).
pub trait RecordingExtents {
    fn recording_extent(&mut self, recording_id: i64) -> Option<RecordingExtent>;
}

/// The local log of a recovery plan (`RecordingLog.Log`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Log {
    pub recording_id: i64,
    pub leadership_term_id: i64,
    pub term_base_log_position: i64,
    pub log_position: i64,
    pub start_position: i64,
    pub stop_position: i64,
    pub initial_term_id: i32,
    pub term_buffer_length: i32,
    pub mtu_length: i32,
    pub session_id: i32,
}

/// How to recover a member: snapshots to load, then the log to replay (`RecoveryPlan`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryPlan {
    pub last_leadership_term_id: i64,
    pub last_term_base_log_position: i64,
    pub appended_log_position: i64,
    pub committed_log_position: i64,
    /// Consensus module snapshot first, then services by id.
    pub snapshots: Vec<Snapshot>,
    pub log: Option<Log>,
}

/// The recording log of a cluster member.
#[derive(Debug)]
pub struct RecordingLog {
    path: PathBuf,
    file: File,
    entries: Vec<Entry>,
    term_index: HashMap<i64, usize>,
    invalid_snapshots: Vec<usize>,
    next_entry_index: i32,
    term_recording_id: i64,
}

impl RecordingLog {
    /// Opens `recording.log` in `dir`, creating it when `create_new` is set.
    pub fn open(dir: &Path, create_new: bool) -> Result<Self> {
        let path = dir.join(RECORDING_LOG_FILE_NAME);
        let is_new = !path.exists();
        if create_new {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create_new)
            .truncate(false)
            .open(&path)?;
        let mut log = Self {
            path,
            file,
            entries: Vec::new(),
            term_index: HashMap::new(),
            invalid_snapshots: Vec::new(),
            next_entry_index: 0,
            term_recording_id: NULL_VALUE,
        };
        if is_new {
            if let Ok(d) = File::open(dir) {
                let _ = d.sync_all();
            }
        } else {
            log.reload()?;
        }
        Ok(log)
    }

    /// Path of the file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Entries in recovery order.
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// Index the next appended entry will get.
    pub fn next_entry_index(&self) -> i32 {
        self.next_entry_index
    }

    /// Flushes to storage: 1 = data, 2 = data and metadata.
    pub fn force(&self, file_sync_level: i32) -> Result<()> {
        match file_sync_level {
            l if l > 1 => self.file.sync_all()?,
            l if l > 0 => self.file.sync_data()?,
            _ => {}
        }
        Ok(())
    }

    /// Reloads the entries from disk.
    pub fn reload(&mut self) -> Result<()> {
        self.entries.clear();
        self.next_entry_index = 0;
        self.term_recording_id = NULL_VALUE;
        let bytes = std::fs::read(&self.path)?;
        let mut offset = 0usize;
        while offset + ENDPOINT_OFFSET < bytes.len() {
            let i64_at = |o: usize| i64::from_le_bytes(bytes[o..o + 8].try_into().expect("8"));
            let i32_at = |o: usize| i32::from_le_bytes(bytes[o..o + 4].try_into().expect("4"));
            let raw_type = i32_at(offset + ENTRY_TYPE_OFFSET);
            let entry_type = raw_type & !ENTRY_TYPE_INVALID_FLAG;
            let is_valid = raw_type & ENTRY_TYPE_INVALID_FLAG == 0;
            let endpoint_offset = offset + ENDPOINT_OFFSET;
            let archive_endpoint = if entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT {
                if endpoint_offset + 4 > bytes.len() {
                    break;
                }
                let length = i32_at(endpoint_offset).max(0) as usize;
                if endpoint_offset + 4 + length > bytes.len() {
                    break;
                }
                Some(
                    String::from_utf8_lossy(
                        &bytes[endpoint_offset + 4..endpoint_offset + 4 + length],
                    )
                    .into_owned(),
                )
            } else {
                None
            };
            let entry = Entry {
                recording_id: i64_at(offset + RECORDING_ID_OFFSET),
                leadership_term_id: i64_at(offset + LEADERSHIP_TERM_ID_OFFSET),
                term_base_log_position: i64_at(offset + TERM_BASE_LOG_POSITION_OFFSET),
                log_position: i64_at(offset + LOG_POSITION_OFFSET),
                timestamp: i64_at(offset + TIMESTAMP_OFFSET),
                service_id: i32_at(offset + SERVICE_ID_OFFSET),
                entry_type,
                entry_index: self.next_entry_index,
                is_valid,
                archive_endpoint,
                position: offset as u64,
            };
            offset += entry.length();
            self.next_entry_index += 1;
            if raw_type != NULL_VALUE as i32 {
                if entry_type == ENTRY_TYPE_TERM {
                    self.validate_term_recording_id(entry.recording_id)?;
                }
                self.entries.push(entry);
            }
        }
        self.entries.sort_by(compare);
        self.rebuild_index();
        Ok(())
    }

    fn rebuild_index(&mut self) {
        self.term_index.clear();
        self.invalid_snapshots.clear();
        for (i, e) in self.entries.iter().enumerate() {
            if e.is_valid_term() {
                self.term_index.insert(e.leadership_term_id, i);
            }
            if !e.is_valid
                && (e.entry_type == ENTRY_TYPE_SNAPSHOT
                    || e.entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT)
            {
                self.invalid_snapshots.push(i);
            }
        }
    }

    fn validate_term_recording_id(&mut self, recording_id: i64) -> Result<()> {
        if recording_id == NULL_VALUE {
            return invalid(format!("invalid recordingId={recording_id}"));
        }
        if recording_id != self.term_recording_id {
            if self.term_recording_id == NULL_VALUE {
                self.term_recording_id = recording_id;
            } else {
                return invalid(format!(
                    "invalid TERM recordingId={recording_id}, expected recordingId={}",
                    self.term_recording_id
                ));
            }
        }
        Ok(())
    }

    /// Recording id of the last term, or -1.
    pub fn find_last_term_recording_id(&self) -> i64 {
        self.find_last_term()
            .map(|e| e.recording_id)
            .unwrap_or(NULL_VALUE)
    }

    /// The last valid term entry.
    pub fn find_last_term(&self) -> Option<&Entry> {
        self.entries.iter().rev().find(|e| e.is_valid_term())
    }

    /// The term entry for `leadership_term_id`.
    pub fn find_term_entry(&self, leadership_term_id: i64) -> Option<&Entry> {
        self.term_index
            .get(&leadership_term_id)
            .map(|&i| &self.entries[i])
    }

    /// The term entry for `leadership_term_id`, or an error if unknown.
    pub fn get_term_entry(&self, leadership_term_id: i64) -> Result<&Entry> {
        match self.find_term_entry(leadership_term_id) {
            Some(e) => Ok(e),
            None => invalid(format!("unknown leadershipTermId={leadership_term_id}")),
        }
    }

    /// `true` when no term entry exists for `leadership_term_id`.
    pub fn is_unknown(&self, leadership_term_id: i64) -> bool {
        !self.term_index.contains_key(&leadership_term_id)
    }

    /// Timestamp of a term, or -1.
    pub fn get_term_timestamp(&self, leadership_term_id: i64) -> i64 {
        self.find_term_entry(leadership_term_id)
            .map(|e| e.timestamp)
            .unwrap_or(NULL_VALUE)
    }

    /// The latest valid snapshot for `service_id` ([`CONSENSUS_MODULE_SERVICE_ID`] for the
    /// consensus module), belonging to the latest consensus module snapshot.
    pub fn get_latest_snapshot(&self, service_id: i32) -> Option<&Entry> {
        for i in (0..self.entries.len()).rev() {
            let e = &self.entries[i];
            if e.is_valid_snapshot() && e.service_id == CONSENSUS_MODULE_SERVICE_ID {
                if service_id == CONSENSUS_MODULE_SERVICE_ID {
                    return Some(e);
                }
                let index = i as i64 - (service_id as i64 + 1);
                if index >= 0 {
                    let s = &self.entries[index as usize];
                    if s.is_valid_snapshot() && s.service_id == service_id {
                        return Some(s);
                    }
                }
            }
        }
        None
    }

    /// The snapshots of the consensus module and its `service_count` services at the newest
    /// position not after `log_position`, else those at the lowest position
    /// (`findSnapshotAtOrBeforeOrLowest`); in log order, the consensus module last.
    pub fn find_snapshot_at_or_before_or_lowest(
        &self,
        log_position: i64,
        service_count: usize,
    ) -> Option<Vec<Snapshot>> {
        let set = |i: usize| {
            let cm = &self.entries[i];
            if !cm.is_valid_snapshot() || cm.service_id != CONSENSUS_MODULE_SERVICE_ID {
                return None;
            }
            let entries = &self.entries[i.checked_sub(service_count)?..=i];
            entries
                .iter()
                .all(|e| {
                    e.entry_type == ENTRY_TYPE_SNAPSHOT
                        && e.leadership_term_id == cm.leadership_term_id
                        && e.log_position == cm.log_position
                })
                .then(|| entries.iter().map(Snapshot::from).collect())
        };
        let count = self.entries.len();
        (0..count)
            .rev()
            .filter(|&i| self.entries[i].log_position <= log_position)
            .find_map(set)
            .or_else(|| (0..count).find_map(set))
    }

    fn write_at(&self, position: u64, bytes: &[u8]) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.write_all_at(bytes, position)?;
        }
        #[cfg(not(unix))]
        {
            use std::os::windows::fs::FileExt;
            let mut written = 0;
            while written < bytes.len() {
                written += self
                    .file
                    .seek_write(&bytes[written..], position + written as u64)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn append(
        &mut self,
        entry_type: i32,
        recording_id: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
        archive_endpoint: Option<String>,
    ) -> Result<usize> {
        let length = self.file.metadata()?.len();
        let position = length.div_ceil(RECORD_ALIGNMENT) * RECORD_ALIGNMENT;
        let entry = Entry {
            recording_id,
            leadership_term_id,
            term_base_log_position,
            log_position,
            timestamp,
            service_id,
            entry_type,
            entry_index: self.next_entry_index,
            is_valid: true,
            archive_endpoint,
            position,
        };
        self.write_at(position, &entry.encode())?;
        self.next_entry_index += 1;
        let index = self
            .entries
            .partition_point(|e| compare(&entry, e) != Ordering::Less);
        self.entries.insert(index, entry);
        self.rebuild_index();
        Ok(index)
    }

    /// Appends a term entry (`appendTerm`): commits the previous term at this term's base
    /// position; terms of one member always use the same log recording.
    pub fn append_term(
        &mut self,
        recording_id: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        timestamp: i64,
    ) -> Result<()> {
        self.validate_term_recording_id(recording_id)?;
        let mut log_position = NULL_VALUE;
        if !self.entries.is_empty() {
            if self.term_index.contains_key(&leadership_term_id) {
                return invalid(format!(
                    "duplicate TERM entry for leadershipTermId={leadership_term_id}"
                ));
            }
            if self.term_index.contains_key(&(leadership_term_id - 1)) {
                self.commit_log_position(leadership_term_id - 1, term_base_log_position)?;
            }
            if let Some(next) = self.find_term_entry(leadership_term_id + 1) {
                log_position = next.term_base_log_position;
            }
        }
        self.append(
            ENTRY_TYPE_TERM,
            recording_id,
            leadership_term_id,
            term_base_log_position,
            log_position,
            timestamp,
            CONSENSUS_MODULE_SERVICE_ID,
            None,
        )?;
        Ok(())
    }

    /// Appends a snapshot entry (`appendSnapshot`); re-validates a matching invalidated one.
    pub fn append_snapshot(
        &mut self,
        recording_id: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
    ) -> Result<()> {
        if recording_id == NULL_VALUE {
            return invalid(format!("invalid recordingId={recording_id}"));
        }
        if !self.restore_invalid_snapshot(
            ENTRY_TYPE_SNAPSHOT,
            recording_id,
            leadership_term_id,
            term_base_log_position,
            log_position,
            timestamp,
            service_id,
        )? {
            self.append(
                ENTRY_TYPE_SNAPSHOT,
                recording_id,
                leadership_term_id,
                term_base_log_position,
                log_position,
                timestamp,
                service_id,
                None,
            )?;
        }
        Ok(())
    }

    /// Appends a standby snapshot entry held by the archive at `archive_endpoint`.
    #[allow(clippy::too_many_arguments)]
    pub fn append_standby_snapshot(
        &mut self,
        recording_id: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
        archive_endpoint: &str,
    ) -> Result<()> {
        if recording_id == NULL_VALUE {
            return invalid(format!("invalid recordingId={recording_id}"));
        }
        if archive_endpoint.is_empty() {
            return invalid("Remote snapshots must have a valid endpoint");
        }
        if archive_endpoint.len() > MAX_ENDPOINT_LENGTH || !archive_endpoint.is_ascii() {
            return invalid(format!(
                "Endpoint is too long or not ASCII: {} vs {MAX_ENDPOINT_LENGTH}",
                archive_endpoint.len()
            ));
        }
        if !self.restore_invalid_snapshot(
            ENTRY_TYPE_STANDBY_SNAPSHOT,
            recording_id,
            leadership_term_id,
            term_base_log_position,
            log_position,
            timestamp,
            service_id,
        )? {
            self.append(
                ENTRY_TYPE_STANDBY_SNAPSHOT,
                recording_id,
                leadership_term_id,
                term_base_log_position,
                log_position,
                timestamp,
                service_id,
                Some(archive_endpoint.to_string()),
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn restore_invalid_snapshot(
        &mut self,
        entry_type: i32,
        recording_id: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
        service_id: i32,
    ) -> Result<bool> {
        for k in (0..self.invalid_snapshots.len()).rev() {
            let index = self.invalid_snapshots[k];
            let e = &self.entries[index];
            if e.entry_type == entry_type
                && e.leadership_term_id == leadership_term_id
                && e.term_base_log_position == term_base_log_position
                && e.log_position == log_position
                && e.service_id == service_id
            {
                let mut restored = e.clone();
                restored.recording_id = recording_id;
                restored.timestamp = timestamp;
                restored.is_valid = true;
                if entry_type != ENTRY_TYPE_STANDBY_SNAPSHOT {
                    restored.archive_endpoint = None;
                }
                self.write_at(restored.position, &restored.encode())?;
                self.entries[index] = restored;
                self.invalid_snapshots.remove(k);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Records the log position reached by a term (`commitLogPosition`).
    pub fn commit_log_position(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
    ) -> Result<()> {
        let Some(&index) = self.term_index.get(&leadership_term_id) else {
            return invalid(format!("unknown leadershipTermId={leadership_term_id}"));
        };
        if self.entries[index].log_position != log_position {
            let position = self.entries[index].position;
            self.write_at(
                position + LOG_POSITION_OFFSET as u64,
                &log_position.to_le_bytes(),
            )?;
            self.entries[index].log_position = log_position;
        }
        Ok(())
    }

    /// Marks the entry at `index` (in [`entries`](Self::entries) order) invalid.
    pub fn invalidate_entry(&mut self, index: usize) -> Result<()> {
        let Some(e) = self.entries.get_mut(index) else {
            return invalid(format!("invalid entry index {index}"));
        };
        e.is_valid = false;
        let raw_type = e.entry_type | ENTRY_TYPE_INVALID_FLAG;
        let position = e.position;
        self.write_at(position + ENTRY_TYPE_OFFSET as u64, &raw_type.to_le_bytes())?;
        self.rebuild_index();
        Ok(())
    }

    /// Invalidates the latest consensus module snapshot and its service snapshots so a
    /// restart uses the previous one (`invalidateLatestSnapshot`).
    pub fn invalidate_latest_snapshot(&mut self) -> Result<bool> {
        let mut indices = Vec::new();
        let mut high_log_position = NULL_VALUE;
        for i in (0..self.entries.len()).rev() {
            let e = &self.entries[i];
            if e.is_valid_any_snapshot() && e.service_id == CONSENSUS_MODULE_SERVICE_ID {
                if e.log_position >= high_log_position {
                    if !self.term_index.contains_key(&e.leadership_term_id) {
                        return invalid(format!(
                            "no matching term for snapshot: leadershipTermId={}",
                            e.leadership_term_id
                        ));
                    }
                    if e.log_position > high_log_position {
                        indices.clear();
                        high_log_position = e.log_position;
                    }
                    indices.push(i);
                } else {
                    break;
                }
            }
        }
        let found = !indices.is_empty();
        while let Some(start) = indices.pop() {
            let mut service_id = CONSENSUS_MODULE_SERVICE_ID;
            let mut i = start as i64;
            while i >= 0 {
                let e = &self.entries[i as usize];
                if e.is_valid_any_snapshot() && e.service_id == service_id {
                    self.invalidate_entry(i as usize)?;
                    service_id += 1;
                    i -= 1;
                } else {
                    break;
                }
            }
        }
        Ok(found)
    }

    /// Marks the entry with `entry_index` of `leadership_term_id` removed and reloads
    /// (`removeEntry`).
    pub fn remove_entry(&mut self, leadership_term_id: i64, entry_index: i32) -> Result<()> {
        let Some(e) =
            self.entries.iter().rev().find(|e| {
                e.leadership_term_id == leadership_term_id && e.entry_index == entry_index
            })
        else {
            return invalid(format!("unknown entry index: {entry_index}"));
        };
        let position = e.position;
        self.write_at(
            position + ENTRY_TYPE_OFFSET as u64,
            &(NULL_VALUE as i32).to_le_bytes(),
        )?;
        self.reload()
    }

    /// Latest complete set of standby snapshots per archive endpoint.
    pub fn latest_standby_snapshots(&self, service_count: usize) -> HashMap<String, Vec<Entry>> {
        let mut by_endpoint: HashMap<String, std::collections::BTreeMap<i64, Vec<Entry>>> =
            HashMap::new();
        for e in self.entries.iter().rev() {
            if e.entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT && e.is_valid {
                if let Some(endpoint) = &e.archive_endpoint {
                    by_endpoint
                        .entry(endpoint.clone())
                        .or_default()
                        .entry(e.log_position)
                        .or_default()
                        .push(e.clone());
                }
            }
        }
        let mut out = HashMap::new();
        for (endpoint, by_position) in by_endpoint {
            if let Some((_, entries)) = by_position
                .into_iter()
                .rev()
                .find(|(_, v)| v.len() == service_count + 1)
            {
                out.insert(endpoint, entries);
            }
        }
        out
    }

    /// Snapshots of the latest consensus module snapshot with its `service_count` services.
    fn add_snapshots(&self, snapshot_index: usize, service_count: usize) -> Result<Vec<Snapshot>> {
        let cm = &self.entries[snapshot_index];
        let mut snapshots = vec![Snapshot::from(cm)];
        let mut services = Vec::new();
        for i in 1..=service_count {
            if snapshot_index < i {
                return invalid(format!("snapshot missing for service at index {i}"));
            }
            let e = &self.entries[snapshot_index - i];
            if e.entry_type == ENTRY_TYPE_SNAPSHOT
                && e.leadership_term_id == cm.leadership_term_id
                && e.log_position == cm.log_position
            {
                services.push(Snapshot::from(e));
            }
        }
        services.sort_by_key(|s| s.service_id);
        snapshots.extend(services);
        Ok(snapshots)
    }

    /// Plans recovery from the latest snapshot and the last term's log recording
    /// (`createRecoveryPlan`, Req 24.4).
    pub fn create_recovery_plan(
        &self,
        archive: &mut dyn RecordingExtents,
        service_count: usize,
        replicated_recording_id: i64,
    ) -> Result<RecoveryPlan> {
        let mut snapshots = Vec::new();
        let mut log = None;
        if self.entries.is_empty() {
            if replicated_recording_id != NULL_VALUE {
                let Some(extent) = archive.recording_extent(replicated_recording_id) else {
                    return invalid(format!("unknown recording id: {replicated_recording_id}"));
                };
                log = Some(Log {
                    recording_id: replicated_recording_id,
                    leadership_term_id: NULL_VALUE,
                    term_base_log_position: 0,
                    log_position: 0,
                    start_position: extent.start_position,
                    stop_position: extent.stop_position,
                    initial_term_id: extent.initial_term_id,
                    term_buffer_length: extent.term_buffer_length,
                    mtu_length: extent.mtu_length,
                    session_id: extent.session_id,
                });
            }
        } else {
            let mut log_index = None;
            let mut snapshot_index = None;
            for i in (0..self.entries.len()).rev() {
                let e = &self.entries[i];
                if snapshot_index.is_none()
                    && e.is_valid_snapshot()
                    && e.service_id == CONSENSUS_MODULE_SERVICE_ID
                {
                    snapshot_index = Some(i);
                } else if log_index.is_none() && e.is_valid_term() && e.recording_id != NULL_VALUE {
                    log_index = Some(i);
                } else if snapshot_index.is_some() && log_index.is_some() {
                    break;
                }
            }
            if let Some(i) = snapshot_index {
                snapshots = self.add_snapshots(i, service_count)?;
            }
            if let Some(i) = log_index {
                let e = &self.entries[i];
                let Some(extent) = archive.recording_extent(e.recording_id) else {
                    return invalid(format!("unknown recording id: {}", e.recording_id));
                };
                let start_position = snapshots
                    .first()
                    .map(|s| s.log_position)
                    .unwrap_or(extent.start_position);
                log = Some(Log {
                    recording_id: e.recording_id,
                    leadership_term_id: e.leadership_term_id,
                    term_base_log_position: e.term_base_log_position,
                    log_position: e.log_position,
                    start_position,
                    stop_position: extent.stop_position,
                    initial_term_id: extent.initial_term_id,
                    term_buffer_length: extent.term_buffer_length,
                    mtu_length: extent.mtu_length,
                    session_id: extent.session_id,
                });
            }
        }
        let mut plan = RecoveryPlan {
            last_leadership_term_id: NULL_VALUE,
            last_term_base_log_position: 0,
            appended_log_position: 0,
            committed_log_position: 0,
            snapshots,
            log,
        };
        if let Some(s) = plan.snapshots.first() {
            plan.last_leadership_term_id = s.leadership_term_id;
            plan.last_term_base_log_position = s.term_base_log_position;
            plan.appended_log_position = s.log_position;
            plan.committed_log_position = s.log_position;
        }
        if let Some(l) = plan.log {
            plan.last_leadership_term_id = l.leadership_term_id;
            plan.last_term_base_log_position = l.term_base_log_position;
            plan.appended_log_position = l.stop_position;
            if l.log_position != NULL_VALUE {
                plan.committed_log_position = l.log_position;
            }
        }
        Ok(plan)
    }

    /// Makes the log coherent with the current term (`ensureCoherent`): appends missing terms
    /// and commits positions.
    #[allow(clippy::too_many_arguments)]
    pub fn ensure_coherent(
        &mut self,
        recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        timestamp: i64,
        file_sync_level: i32,
    ) -> Result<()> {
        match self.find_last_term().cloned() {
            None => {
                for term in initial_log_leadership_term_id.max(0)..leadership_term_id {
                    self.append_term(
                        recording_id,
                        term,
                        initial_term_base_log_position,
                        timestamp,
                    )?;
                }
                self.append_term(
                    recording_id,
                    leadership_term_id,
                    term_base_log_position,
                    timestamp,
                )?;
                if log_position != NULL_VALUE {
                    self.commit_log_position(leadership_term_id, log_position)?;
                }
            }
            Some(mut last) if last.leadership_term_id < leadership_term_id => {
                if last.log_position == NULL_VALUE {
                    if term_base_log_position == NULL_VALUE {
                        return invalid(format!(
                            "Prior term was not committed: leadershipTermId={} and logTermBasePosition was not specified: leadershipTermId={leadership_term_id}",
                            last.leadership_term_id
                        ));
                    }
                    self.commit_log_position(last.leadership_term_id, term_base_log_position)?;
                    last = self.find_last_term().cloned().expect("term present");
                }
                for term in last.leadership_term_id + 1..leadership_term_id {
                    self.append_term(recording_id, term, last.log_position, timestamp)?;
                }
                self.append_term(
                    recording_id,
                    leadership_term_id,
                    last.log_position,
                    timestamp,
                )?;
                if log_position != NULL_VALUE {
                    self.commit_log_position(leadership_term_id, log_position)?;
                }
            }
            Some(_) => {
                if log_position != NULL_VALUE {
                    self.commit_log_position(leadership_term_id, log_position)?;
                }
            }
        }
        self.force(file_sync_level)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("aeron-rlog-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    struct Extents;
    impl RecordingExtents for Extents {
        fn recording_extent(&mut self, _: i64) -> Option<RecordingExtent> {
            Some(RecordingExtent {
                start_position: 0,
                stop_position: 5000,
                initial_term_id: 1,
                term_buffer_length: 65536,
                mtu_length: 1408,
                session_id: 9,
            })
        }
    }

    #[test]
    fn snapshot_at_or_before_or_lowest() {
        let d = dir("at-or-before");
        let mut log = RecordingLog::open(&d, true).unwrap();
        log.append_term(10, 0, 0, 100).unwrap();
        assert_eq!(log.find_snapshot_at_or_before_or_lowest(i64::MAX, 1), None);
        for (i, position) in [640, 1280].into_iter().enumerate() {
            let id = 20 + 2 * i as i64;
            log.append_snapshot(id, 0, 0, position, 200, 0).unwrap();
            log.append_snapshot(id + 1, 0, 0, position, 200, CONSENSUS_MODULE_SERVICE_ID)
                .unwrap();
        }
        let ids = |position| -> Vec<i64> {
            log.find_snapshot_at_or_before_or_lowest(position, 1)
                .unwrap()
                .iter()
                .map(|s| s.recording_id)
                .collect()
        };
        assert_eq!(ids(i64::MAX), [22, 23]);
        assert_eq!(ids(1279), [20, 21]);
        assert_eq!(ids(0), [20, 21], "the lowest when all are later");
        // A set without the snapshot of the second service does not count.
        assert_eq!(log.find_snapshot_at_or_before_or_lowest(i64::MAX, 2), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn terms_snapshots_commit_and_reload() {
        let d = dir("basic");
        let mut log = RecordingLog::open(&d, true).unwrap();
        log.append_term(10, 0, 0, 100).unwrap();
        log.append_snapshot(20, 0, 0, 640, 200, 0).unwrap();
        log.append_snapshot(21, 0, 0, 640, 200, CONSENSUS_MODULE_SERVICE_ID)
            .unwrap();
        log.append_term(10, 1, 1024, 300).unwrap();
        assert!(
            log.append_term(11, 2, 2048, 400).is_err(),
            "other log recording"
        );
        assert!(log.append_term(10, 1, 1024, 400).is_err(), "duplicate term");
        assert_eq!(log.get_term_entry(0).unwrap().log_position, 1024);
        assert_eq!(log.get_latest_snapshot(0).unwrap().recording_id, 20);
        assert_eq!(
            log.get_latest_snapshot(CONSENSUS_MODULE_SERVICE_ID)
                .unwrap()
                .recording_id,
            21
        );
        log.commit_log_position(1, 4096).unwrap();

        // 64-byte records on disk.
        assert_eq!(std::fs::metadata(log.path()).unwrap().len(), 4 * 64);
        let before = log.entries().to_vec();
        let reopened = RecordingLog::open(&d, false).unwrap();
        assert_eq!(reopened.entries(), &before[..]);
        let order: Vec<(i32, i32)> = reopened
            .entries()
            .iter()
            .map(|e| (e.entry_type, e.service_id))
            .collect();
        assert_eq!(order, vec![(0, -1), (1, 0), (1, -1), (0, -1)]);

        let plan = reopened
            .create_recovery_plan(&mut Extents, 1, NULL_VALUE)
            .unwrap();
        assert_eq!(plan.snapshots.len(), 2);
        assert_eq!(plan.snapshots[0].service_id, CONSENSUS_MODULE_SERVICE_ID);
        assert_eq!(plan.last_leadership_term_id, 1);
        assert_eq!(plan.appended_log_position, 5000);
        assert_eq!(plan.committed_log_position, 4096);
        assert_eq!(plan.log.unwrap().start_position, 640);
    }

    #[test]
    fn invalidate_and_restore_latest_snapshot() {
        let d = dir("invalidate");
        let mut log = RecordingLog::open(&d, true).unwrap();
        log.append_term(1, 0, 0, 0).unwrap();
        log.append_snapshot(2, 0, 0, 100, 0, 0).unwrap();
        log.append_snapshot(3, 0, 0, 100, 0, -1).unwrap();
        log.append_snapshot(4, 0, 0, 200, 0, 0).unwrap();
        log.append_snapshot(5, 0, 0, 200, 0, -1).unwrap();
        assert!(log.invalidate_latest_snapshot().unwrap());
        assert_eq!(log.get_latest_snapshot(-1).unwrap().recording_id, 3);
        let reopened = RecordingLog::open(&d, false).unwrap();
        assert_eq!(reopened.get_latest_snapshot(-1).unwrap().recording_id, 3);
        drop(reopened);
        // Appending the same snapshot again re-validates the invalidated entries in place.
        log.append_snapshot(14, 0, 0, 200, 9, 0).unwrap();
        log.append_snapshot(15, 0, 0, 200, 9, -1).unwrap();
        assert_eq!(log.get_latest_snapshot(-1).unwrap().recording_id, 15);
        assert_eq!(log.entries().len(), 5);
        log.remove_entry(0, 4).unwrap();
        assert_eq!(log.entries().len(), 4);
        assert_eq!(log.get_latest_snapshot(-1).unwrap().recording_id, 3);
    }

    #[test]
    fn standby_snapshots_and_ensure_coherent() {
        let d = dir("standby");
        let mut log = RecordingLog::open(&d, true).unwrap();
        log.ensure_coherent(7, 0, 0, 2, 0, NULL_VALUE, 50, 0)
            .unwrap();
        assert_eq!(log.entries().len(), 3);
        log.ensure_coherent(7, 0, 0, 3, 512, 900, 60, 1).unwrap();
        assert_eq!(log.get_term_entry(2).unwrap().log_position, 512);
        assert_eq!(log.get_term_entry(3).unwrap().log_position, 900);
        let endpoint = "remote-archive:8010";
        log.append_standby_snapshot(30, 3, 512, 800, 70, 0, endpoint)
            .unwrap();
        log.append_standby_snapshot(31, 3, 512, 800, 70, -1, endpoint)
            .unwrap();
        assert!(log
            .append_standby_snapshot(32, 3, 512, 800, 70, -1, "")
            .is_err());
        let reopened = RecordingLog::open(&d, false).unwrap();
        let standby = reopened.latest_standby_snapshots(1);
        assert_eq!(standby[endpoint].len(), 2);
        assert_eq!(
            standby[endpoint][0].archive_endpoint.as_deref(),
            Some(endpoint)
        );
        assert_eq!(
            reopened
                .entries()
                .iter()
                .filter(|e| e.length() == 64)
                .count(),
            4
        );
    }
}
