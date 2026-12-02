//! Archive catalog (`io.aeron.archive.Catalog` at 1.53.0), Req 18.1, 18.2, 18.5, 18.6.
//!
//! `archive.catalog` layout, little-endian, no SBE message headers:
//! - offset 0: `CatalogHeader` root block (32 bytes): `version` (archive semantic version),
//!   `length` (32), `nextRecordingId`, `alignment` (64);
//! - from offset 32: one frame per recording, aligned to `alignment`:
//!   `RecordingDescriptorHeader` (32 bytes: `length` of the rest of the frame, `state`,
//!   `checksum`) followed by the `RecordingDescriptor` root block and its three var-length
//!   channel strings. A zero `length` ends the catalog.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use aeron_sbe::archive::{RecordingDescriptor, RecordingDescriptorHeader, RecordingState};

/// Catalog file name.
pub const CATALOG_FILE_NAME: &str = "archive.catalog";
/// `CatalogHeader` length.
pub const CATALOG_HEADER_LENGTH: usize = 32;
/// `RecordingDescriptorHeader` length.
pub const DESCRIPTOR_HEADER_LENGTH: usize = 32;
/// Alignment of new catalogs (`CACHE_LINE_LENGTH`).
pub const DEFAULT_ALIGNMENT: usize = 64;
/// Default catalog capacity (`Catalog.DEFAULT_CAPACITY`).
pub const DEFAULT_CAPACITY: u64 = 1024 * 1024;
/// Max catalog length (`Catalog.MAX_CATALOG_LENGTH`).
pub const MAX_CATALOG_LENGTH: u64 = i32::MAX as u64;
/// Archive major version (`ArchiveMarkFile.MAJOR_VERSION`).
pub const MAJOR_VERSION: i32 = 3;
/// Archive semantic version 3.1.0 (`ArchiveMarkFile.SEMANTIC_VERSION`).
pub const SEMANTIC_VERSION: i32 = (3 << 16) | (1 << 8);
/// Null position / timestamp (`Aeron.NULL_VALUE`).
pub const NULL_VALUE: i64 = -1;

const RECORDING_ID_OFFSET: usize = 16;
const START_TIMESTAMP_OFFSET: usize = 24;
const STOP_TIMESTAMP_OFFSET: usize = 32;
const START_POSITION_OFFSET: usize = 40;
const STOP_POSITION_OFFSET: usize = 48;
const HEADER_STATE_OFFSET: usize = 4;
const HEADER_CHECKSUM_OFFSET: usize = 8;

/// Catalog errors.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The catalog header is invalid (Req 18.5).
    #[error("invalid catalog header in {path}: {reason}")]
    InvalidHeader { path: PathBuf, reason: String },
    /// A descriptor failed validation (Req 18.5).
    #[error("invalid catalog entry at offset {offset} in {path}: {reason}")]
    InvalidEntry {
        path: PathBuf,
        offset: usize,
        reason: String,
    },
    /// The catalog cannot grow further.
    #[error("catalog full: cannot grow beyond {0} bytes")]
    Full(u64),
    /// Unknown recording.
    #[error("unknown recording id {0}")]
    UnknownRecording(i64),
    /// File system failure.
    #[error("catalog I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The stop position of a recording left unstopped could not be recovered from its
    /// segment files; the reason names the file.
    #[error("cannot recover stop position of recording {recording_id}: {reason}")]
    Recovery { recording_id: i64, reason: String },
}

/// Checksum over a descriptor (`io.aeron.archive.checksum.Checksum`).
pub trait Checksum: Send + Sync {
    fn compute(&self, bytes: &[u8]) -> i32;
}

/// CRC-32 (`io.aeron.archive.checksum.Crc32`, `java.util.zip.CRC32`).
#[derive(Debug, Default, Clone, Copy)]
pub struct Crc32;

impl Checksum for Crc32 {
    fn compute(&self, bytes: &[u8]) -> i32 {
        crc32(bytes) as i32
    }
}

/// CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320).
pub fn crc32(bytes: &[u8]) -> u32 {
    const fn table() -> [u32; 256] {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    }
    const TABLE: [u32; 256] = table();
    let mut crc = !0u32;
    for b in bytes {
        crc = TABLE[((crc ^ *b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

/// A recording's descriptor as stored in the catalog.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordingDescriptorEntry {
    pub recording_id: i64,
    pub start_timestamp: i64,
    pub stop_timestamp: i64,
    pub start_position: i64,
    pub stop_position: i64,
    pub initial_term_id: i32,
    pub segment_file_length: i32,
    pub term_buffer_length: i32,
    pub mtu_length: i32,
    pub session_id: i32,
    pub stream_id: i32,
    pub stripped_channel: String,
    pub original_channel: String,
    pub source_identity: String,
}

impl RecordingDescriptorEntry {
    fn to_sbe(&self) -> RecordingDescriptor {
        RecordingDescriptor {
            control_session_id: 0,
            correlation_id: 0,
            recording_id: self.recording_id,
            start_timestamp: self.start_timestamp,
            stop_timestamp: self.stop_timestamp,
            start_position: self.start_position,
            stop_position: self.stop_position,
            initial_term_id: self.initial_term_id,
            segment_file_length: self.segment_file_length,
            term_buffer_length: self.term_buffer_length,
            mtu_length: self.mtu_length,
            session_id: self.session_id,
            stream_id: self.stream_id,
            stripped_channel: self.stripped_channel.clone(),
            original_channel: self.original_channel.clone(),
            source_identity: self.source_identity.clone(),
        }
    }

    fn from_sbe(d: RecordingDescriptor) -> Self {
        Self {
            recording_id: d.recording_id,
            start_timestamp: d.start_timestamp,
            stop_timestamp: d.stop_timestamp,
            start_position: d.start_position,
            stop_position: d.stop_position,
            initial_term_id: d.initial_term_id,
            segment_file_length: d.segment_file_length,
            term_buffer_length: d.term_buffer_length,
            mtu_length: d.mtu_length,
            session_id: d.session_id,
            stream_id: d.stream_id,
            stripped_channel: d.stripped_channel,
            original_channel: d.original_channel,
            source_identity: d.source_identity,
        }
    }

    /// Encoded descriptor body (root block + var data), without the descriptor header.
    fn encode_body(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let d = self.to_sbe();
        d.encode(&mut out).expect("descriptor strings fit");
        out.drain(..aeron_sbe::MessageHeader::ENCODED_LENGTH);
        out
    }
}

#[derive(Debug, Clone, Copy)]
struct IndexEntry {
    recording_id: i64,
    offset: usize,
}

/// The catalog of recordings.
pub struct Catalog {
    path: PathBuf,
    file: File,
    buffer: Vec<u8>,
    alignment: usize,
    next_recording_id: i64,
    next_offset: usize,
    index: Vec<IndexEntry>,
    checksum: Option<Box<dyn Checksum>>,
    sync: bool,
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Catalog")
            .field("path", &self.path)
            .field("recordings", &self.index.len())
            .field("next_recording_id", &self.next_recording_id)
            .finish_non_exhaustive()
    }
}

fn align(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

fn get_i32(b: &[u8], o: usize) -> i32 {
    i32::from_le_bytes(b[o..o + 4].try_into().expect("4 bytes"))
}

fn get_i64(b: &[u8], o: usize) -> i64 {
    i64::from_le_bytes(b[o..o + 8].try_into().expect("8 bytes"))
}

impl Catalog {
    /// Opens `archive.catalog` in `archive_dir`, creating it with `capacity` bytes if absent.
    /// An existing catalog is validated: header version, length and alignment, every
    /// descriptor frame, and checksums when a checksum is configured (Req 18.5).
    pub fn open(
        archive_dir: &Path,
        capacity: u64,
        checksum: Option<Box<dyn Checksum>>,
        file_sync_level: i32,
    ) -> Result<Self, CatalogError> {
        let path = archive_dir.join(CATALOG_FILE_NAME);
        let invalid_header = |reason: String| CatalogError::InvalidHeader {
            path: path.clone(),
            reason,
        };
        if !(CATALOG_HEADER_LENGTH as u64..=MAX_CATALOG_LENGTH).contains(&capacity) {
            return Err(invalid_header(format!("invalid capacity {capacity}")));
        }
        std::fs::create_dir_all(archive_dir)?;
        let exists = path.is_file();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let mut catalog = Self {
            path: path.clone(),
            file,
            buffer: Vec::new(),
            alignment: DEFAULT_ALIGNMENT,
            next_recording_id: 0,
            next_offset: CATALOG_HEADER_LENGTH,
            index: Vec::new(),
            checksum,
            sync: file_sync_level > 0,
        };
        if exists {
            let bytes = std::fs::read(&path)?;
            if bytes.len() < CATALOG_HEADER_LENGTH {
                return Err(invalid_header(format!(
                    "file length {} < header",
                    bytes.len()
                )));
            }
            let version = get_i32(&bytes, 0);
            let length = get_i32(&bytes, 4);
            let next_recording_id = get_i64(&bytes, 8);
            let alignment = get_i32(&bytes, 16);
            if version >> 16 != MAJOR_VERSION {
                return Err(invalid_header(format!(
                    "incompatible catalog file version {}.{}.{}, archive software is 3.1.0",
                    version >> 16,
                    (version >> 8) & 0xFF,
                    version & 0xFF
                )));
            }
            if length as usize != CATALOG_HEADER_LENGTH {
                return Err(invalid_header(format!("header length {length} != 32")));
            }
            if alignment <= 0 || (alignment & (alignment - 1)) != 0 {
                return Err(invalid_header(format!(
                    "alignment {alignment} not a power of two"
                )));
            }
            if next_recording_id < 0 {
                return Err(invalid_header(format!(
                    "negative nextRecordingId {next_recording_id}"
                )));
            }
            catalog.alignment = alignment as usize;
            catalog.next_recording_id = next_recording_id;
            let size = (bytes.len() as u64).max(capacity) as usize;
            catalog.buffer = bytes;
            catalog.buffer.resize(size, 0);
            if catalog.file.metadata()?.len() < size as u64 {
                catalog.file.set_len(size as u64)?;
            }
            catalog.build_index()?;
        } else {
            catalog.buffer = vec![0u8; capacity as usize];
            catalog.file.set_len(capacity)?;
            catalog.buffer[0..4].copy_from_slice(&SEMANTIC_VERSION.to_le_bytes());
            catalog.buffer[4..8].copy_from_slice(&(CATALOG_HEADER_LENGTH as i32).to_le_bytes());
            catalog.buffer[8..16].copy_from_slice(&0i64.to_le_bytes());
            catalog.buffer[16..20].copy_from_slice(&(DEFAULT_ALIGNMENT as i32).to_le_bytes());
            catalog.flush_range(0, CATALOG_HEADER_LENGTH)?;
        }
        Ok(catalog)
    }

    fn build_index(&mut self) -> Result<(), CatalogError> {
        let mut offset = CATALOG_HEADER_LENGTH;
        let mut last_recording_id = -1i64;
        while offset + DESCRIPTOR_HEADER_LENGTH <= self.buffer.len() {
            let length = get_i32(&self.buffer, offset);
            if length <= 0 {
                break;
            }
            let frame_length = align(length as usize + DESCRIPTOR_HEADER_LENGTH, self.alignment);
            if offset + frame_length > self.buffer.len() {
                return Err(self.invalid_entry(
                    offset,
                    format!("frame length {frame_length} overruns the file"),
                ));
            }
            let state =
                RecordingState::from_raw(get_i32(&self.buffer, offset + HEADER_STATE_OFFSET));
            let body = &self.buffer[offset + DESCRIPTOR_HEADER_LENGTH..offset + frame_length];
            let descriptor = RecordingDescriptor::decode_body(
                body,
                RecordingDescriptor::BLOCK_LENGTH,
                aeron_sbe::archive::SCHEMA_VERSION,
            )
            .map_err(|e| self.invalid_entry(offset, e.to_string()))?;
            if descriptor.recording_id <= last_recording_id {
                return Err(self.invalid_entry(
                    offset,
                    format!(
                        "recording id {} not ascending after {last_recording_id}",
                        descriptor.recording_id
                    ),
                ));
            }
            if state == RecordingState::Valid {
                if let Some(checksum) = &self.checksum {
                    let stored = get_i32(&self.buffer, offset + HEADER_CHECKSUM_OFFSET);
                    let computed = checksum.compute(
                        &self.buffer[offset + DESCRIPTOR_HEADER_LENGTH
                            ..offset + DESCRIPTOR_HEADER_LENGTH + length as usize],
                    );
                    if stored != computed {
                        return Err(self.invalid_entry(
                            offset,
                            format!(
                                "invalid checksum for recordingId={}: stored={stored} computed={computed}",
                                descriptor.recording_id
                            ),
                        ));
                    }
                }
                self.index.push(IndexEntry {
                    recording_id: descriptor.recording_id,
                    offset,
                });
            }
            last_recording_id = descriptor.recording_id;
            offset += frame_length;
        }
        self.next_offset = offset;
        if self.next_recording_id == 0 {
            self.next_recording_id = last_recording_id + 1;
        } else if self.next_recording_id < last_recording_id + 1 {
            return Err(CatalogError::InvalidHeader {
                path: self.path.clone(),
                reason: format!(
                    "invalid nextRecordingId: expected value greater or equal to {}, was {}",
                    last_recording_id + 1,
                    self.next_recording_id
                ),
            });
        }
        Ok(())
    }

    fn invalid_entry(&self, offset: usize, reason: String) -> CatalogError {
        CatalogError::InvalidEntry {
            path: self.path.clone(),
            offset,
            reason,
        }
    }

    fn flush_range(&mut self, offset: usize, length: usize) -> Result<(), CatalogError> {
        use std::io::{Seek, SeekFrom, Write};
        self.file.seek(SeekFrom::Start(offset as u64))?;
        self.file.write_all(&self.buffer[offset..offset + length])?;
        if self.sync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    /// Path of the catalog file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Id the next new recording will get.
    pub fn next_recording_id(&self) -> i64 {
        self.next_recording_id
    }

    /// Alignment of descriptor frames.
    pub fn alignment(&self) -> usize {
        self.alignment
    }

    /// Number of valid recordings.
    pub fn count(&self) -> usize {
        self.index.len()
    }

    fn grow(&mut self, needed: usize) -> Result<(), CatalogError> {
        let mut capacity = self.buffer.len() as u64;
        while (capacity as usize) < needed {
            capacity = (capacity * 2).max(CATALOG_HEADER_LENGTH as u64);
            if capacity > MAX_CATALOG_LENGTH {
                if (needed as u64) <= MAX_CATALOG_LENGTH {
                    capacity = MAX_CATALOG_LENGTH;
                } else {
                    return Err(CatalogError::Full(MAX_CATALOG_LENGTH));
                }
            }
        }
        self.buffer.resize(capacity as usize, 0);
        self.file.set_len(capacity)?;
        Ok(())
    }

    /// Adds a new VALID recording and returns its id (`addNewRecording`).
    pub fn add_new_recording(
        &mut self,
        mut descriptor: RecordingDescriptorEntry,
    ) -> Result<i64, CatalogError> {
        let recording_id = self.next_recording_id;
        descriptor.recording_id = recording_id;
        let body = descriptor.encode_body();
        let frame_length = align(DESCRIPTOR_HEADER_LENGTH + body.len(), self.alignment);
        let offset = self.next_offset;
        if offset + frame_length > self.buffer.len() {
            self.grow(offset + frame_length)?;
        }
        let recording_length = frame_length - DESCRIPTOR_HEADER_LENGTH;
        let start = offset + DESCRIPTOR_HEADER_LENGTH;
        self.buffer[start..start + body.len()].copy_from_slice(&body);
        let checksum = self
            .checksum
            .as_ref()
            .map(|c| c.compute(&self.buffer[start..start + recording_length]))
            .unwrap_or(0);
        let header = RecordingDescriptorHeader {
            length: recording_length as i32,
            state: RecordingState::Valid,
            checksum,
            reserved: 0,
        };
        let mut header_bytes = Vec::new();
        header.encode(&mut header_bytes).expect("fixed block");
        self.buffer[offset..offset + DESCRIPTOR_HEADER_LENGTH]
            .copy_from_slice(&header_bytes[aeron_sbe::MessageHeader::ENCODED_LENGTH..]);
        self.flush_range(offset, frame_length)?;
        self.next_recording_id = recording_id + 1;
        self.buffer[8..16].copy_from_slice(&self.next_recording_id.to_le_bytes());
        self.flush_range(8, 8)?;
        self.next_offset = offset + frame_length;
        self.index.push(IndexEntry {
            recording_id,
            offset,
        });
        Ok(recording_id)
    }

    fn offset_of(&self, recording_id: i64) -> Result<usize, CatalogError> {
        self.index
            .binary_search_by_key(&recording_id, |e| e.recording_id)
            .map(|i| self.index[i].offset)
            .map_err(|_| CatalogError::UnknownRecording(recording_id))
    }

    /// `true` if `recording_id` is a valid recording.
    pub fn has_recording(&self, recording_id: i64) -> bool {
        self.offset_of(recording_id).is_ok()
    }

    fn decode_at(&self, offset: usize) -> RecordingDescriptorEntry {
        let length = get_i32(&self.buffer, offset) as usize;
        let body = &self.buffer
            [offset + DESCRIPTOR_HEADER_LENGTH..offset + DESCRIPTOR_HEADER_LENGTH + length];
        RecordingDescriptorEntry::from_sbe(
            RecordingDescriptor::decode_body(
                body,
                RecordingDescriptor::BLOCK_LENGTH,
                aeron_sbe::archive::SCHEMA_VERSION,
            )
            .expect("validated descriptor"),
        )
    }

    /// The descriptor of a valid recording.
    pub fn descriptor(&self, recording_id: i64) -> Result<RecordingDescriptorEntry, CatalogError> {
        Ok(self.decode_at(self.offset_of(recording_id)?))
    }

    /// Valid recordings in ascending id order starting at `from_recording_id` (Req 18.3).
    pub fn recordings_from(
        &self,
        from_recording_id: i64,
    ) -> impl Iterator<Item = RecordingDescriptorEntry> + '_ {
        let start = self
            .index
            .partition_point(|e| e.recording_id < from_recording_id);
        self.index[start..].iter().map(|e| self.decode_at(e.offset))
    }

    fn update_i64(
        &mut self,
        recording_id: i64,
        field_offset: usize,
        value: i64,
    ) -> Result<(), CatalogError> {
        let offset = self.offset_of(recording_id)?;
        let at = offset + DESCRIPTOR_HEADER_LENGTH + field_offset;
        self.buffer[at..at + 8].copy_from_slice(&value.to_le_bytes());
        self.update_checksum(offset)?;
        self.flush_range(at, 8)
    }

    fn update_checksum(&mut self, offset: usize) -> Result<(), CatalogError> {
        if let Some(checksum) = &self.checksum {
            let length = get_i32(&self.buffer, offset) as usize;
            let start = offset + DESCRIPTOR_HEADER_LENGTH;
            let value = checksum.compute(&self.buffer[start..start + length]);
            self.buffer[offset + HEADER_CHECKSUM_OFFSET..offset + HEADER_CHECKSUM_OFFSET + 4]
                .copy_from_slice(&value.to_le_bytes());
            self.flush_range(offset + HEADER_CHECKSUM_OFFSET, 4)?;
        }
        Ok(())
    }

    /// Records the stop position and timestamp (Req 17.3).
    pub fn record_stop(
        &mut self,
        recording_id: i64,
        stop_position: i64,
        stop_timestamp: i64,
    ) -> Result<(), CatalogError> {
        self.update_i64(recording_id, STOP_POSITION_OFFSET, stop_position)?;
        self.update_i64(recording_id, STOP_TIMESTAMP_OFFSET, stop_timestamp)
    }

    /// Sets the stop position (e.g. truncation).
    pub fn update_stop_position(
        &mut self,
        recording_id: i64,
        position: i64,
    ) -> Result<(), CatalogError> {
        self.update_i64(recording_id, STOP_POSITION_OFFSET, position)
    }

    /// Sets the start position (segment detach/purge).
    pub fn update_start_position(
        &mut self,
        recording_id: i64,
        position: i64,
    ) -> Result<(), CatalogError> {
        self.update_i64(recording_id, START_POSITION_OFFSET, position)
    }

    /// Sets the start timestamp.
    pub fn update_start_timestamp(
        &mut self,
        recording_id: i64,
        timestamp: i64,
    ) -> Result<(), CatalogError> {
        self.update_i64(recording_id, START_TIMESTAMP_OFFSET, timestamp)
    }

    /// Repairs recordings left without a stop position by an unclean shutdown
    /// (`Catalog.refreshCatalog(fixOnRefresh = true)` at 1.53.0): each VALID descriptor whose
    /// stop position is `NULL_VALUE` gets the stop position recovered from its segment files
    /// in `archive_dir` and the stop timestamp `now_ms`. Without this such a recording stays
    /// "active" forever and can be neither extended nor replicated into. Returns the ids
    /// repaired.
    pub fn refresh_catalog(
        &mut self,
        archive_dir: &Path,
        now_ms: i64,
    ) -> Result<Vec<i64>, CatalogError> {
        let unstopped: Vec<RecordingDescriptorEntry> = self
            .recordings_from(0)
            .filter(|d| d.stop_position == NULL_VALUE)
            .collect();
        let mut repaired = Vec::with_capacity(unstopped.len());
        for d in unstopped {
            let stop_position = crate::segment::recover_stop_position(
                archive_dir,
                d.recording_id,
                d.start_position,
                d.term_buffer_length as usize,
                d.segment_file_length as usize,
            )
            .map_err(|e| CatalogError::Recovery {
                recording_id: d.recording_id,
                reason: e.to_string(),
            })?;
            self.record_stop(d.recording_id, stop_position, now_ms)?;
            repaired.push(d.recording_id);
        }
        Ok(repaired)
    }

    /// Marks a recording as extending again (stop position/timestamp cleared, Req 17.4).
    pub fn extend(&mut self, recording_id: i64) -> Result<(), CatalogError> {
        self.update_i64(recording_id, STOP_TIMESTAMP_OFFSET, NULL_VALUE)?;
        self.update_i64(recording_id, STOP_POSITION_OFFSET, NULL_VALUE)
    }

    /// Changes a recording's state; a non-VALID recording leaves the index (`changeState`).
    pub fn change_state(
        &mut self,
        recording_id: i64,
        state: RecordingState,
    ) -> Result<(), CatalogError> {
        let index = self
            .index
            .binary_search_by_key(&recording_id, |e| e.recording_id)
            .map_err(|_| CatalogError::UnknownRecording(recording_id))?;
        let offset = self.index[index].offset;
        self.buffer[offset + HEADER_STATE_OFFSET..offset + HEADER_STATE_OFFSET + 4]
            .copy_from_slice(&state.raw().to_le_bytes());
        self.flush_range(offset + HEADER_STATE_OFFSET, 4)?;
        if state != RecordingState::Valid {
            self.index.remove(index);
        }
        Ok(())
    }

    /// Recording id field offset inside a descriptor (for tools).
    pub const RECORDING_ID_OFFSET: usize = RECORDING_ID_OFFSET;

    /// Forces catalog contents to storage.
    pub fn sync(&self) -> Result<(), CatalogError> {
        self.file.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("aeron-catalog-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn sample(i: i32) -> RecordingDescriptorEntry {
        RecordingDescriptorEntry {
            start_timestamp: 1000 + i as i64,
            stop_timestamp: NULL_VALUE,
            start_position: 0,
            stop_position: NULL_VALUE,
            initial_term_id: i,
            segment_file_length: 128 * 1024 * 1024,
            term_buffer_length: 64 * 1024,
            mtu_length: 1408,
            session_id: i,
            stream_id: 1001,
            stripped_channel: "aeron:ipc".into(),
            original_channel: format!("aeron:ipc?alias=r{i}"),
            source_identity: "aeron:ipc".into(),
            ..Default::default()
        }
    }

    #[test]
    fn crc32_matches_known_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn layout_reload_ids_and_state() {
        let d = dir("layout");
        {
            let mut c = Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
            assert_eq!(c.add_new_recording(sample(0)).unwrap(), 0);
            assert_eq!(c.add_new_recording(sample(1)).unwrap(), 1);
            assert_eq!(c.add_new_recording(sample(2)).unwrap(), 2);
            c.record_stop(1, 4096, 99).unwrap();
            c.change_state(2, RecordingState::Deleted).unwrap();
        }
        let bytes = std::fs::read(d.join(CATALOG_FILE_NAME)).unwrap();
        assert_eq!(bytes.len() as u64, DEFAULT_CAPACITY);
        assert_eq!(get_i32(&bytes, 0), SEMANTIC_VERSION);
        assert_eq!(get_i32(&bytes, 4), 32);
        assert_eq!(get_i64(&bytes, 8), 3);
        assert_eq!(get_i32(&bytes, 16), 64);
        // First frame: header length = frame - 32, VALID, recording id 0 after the header.
        let frame = align(32 + 80 + 12 + 9 + 19 + 9, 64);
        assert_eq!(get_i32(&bytes, 32) as usize, frame - 32);
        assert_eq!(get_i32(&bytes, 36), 1);
        assert_eq!(get_i64(&bytes, 64 + RECORDING_ID_OFFSET), 0);

        let mut c = Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        assert_eq!(c.next_recording_id(), 3);
        assert_eq!(c.count(), 2);
        assert_eq!(c.descriptor(1).unwrap().stop_position, 4096);
        assert!(!c.has_recording(2));
        assert_eq!(c.add_new_recording(sample(3)).unwrap(), 3);
        let ids: Vec<i64> = c.recordings_from(0).map(|r| r.recording_id).collect();
        assert_eq!(ids, vec![0, 1, 3]);
        let _ = std::fs::remove_dir_all(d);
    }

    /// A recording cut off by a crash after one 64-byte frame (64 KiB segment).
    fn crashed_recording(d: &Path, recording_id: i64) -> RecordingDescriptorEntry {
        let mut segment = vec![0u8; 64 * 1024];
        segment[0..4].copy_from_slice(&60i32.to_le_bytes());
        segment[6..8].copy_from_slice(&1u16.to_le_bytes());
        let name = crate::segment::segment_file_name(recording_id, 0);
        std::fs::write(d.join(name), segment).unwrap();
        RecordingDescriptorEntry {
            segment_file_length: 64 * 1024,
            ..sample(recording_id as i32)
        }
    }

    #[test]
    fn refresh_catalog_repairs_only_unstopped_valid_recordings() {
        let d = dir("refresh");
        let mut c = Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        c.add_new_recording(crashed_recording(&d, 0)).unwrap();
        c.add_new_recording(sample(1)).unwrap();
        c.record_stop(1, 4096, 99).unwrap();
        c.add_new_recording(crashed_recording(&d, 2)).unwrap();
        c.change_state(2, RecordingState::Deleted).unwrap();
        let offset = c.offset_of(0).unwrap();
        let end = offset + DESCRIPTOR_HEADER_LENGTH + get_i32(&c.buffer, offset) as usize;
        drop(c);
        let before = std::fs::read(d.join(CATALOG_FILE_NAME)).unwrap();

        let mut c = Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        assert_eq!(c.refresh_catalog(&d, 1234).unwrap(), vec![0]);
        let r0 = c.descriptor(0).unwrap();
        assert_eq!((r0.stop_position, r0.stop_timestamp), (64, 1234));
        let r1 = c.descriptor(1).unwrap();
        assert_eq!((r1.stop_position, r1.stop_timestamp), (4096, 99));
        drop(c);
        // Only recording 0's descriptor changed: stopped and DELETED ones are untouched.
        let after = std::fs::read(d.join(CATALOG_FILE_NAME)).unwrap();
        assert_eq!(before[..offset], after[..offset]);
        assert_eq!(before[end..], after[end..]);

        // Persisted, checksum still valid on reopen, and nothing left to repair.
        let mut c = Catalog::open(&d, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        let r0 = c.descriptor(0).unwrap();
        assert_eq!((r0.stop_position, r0.stop_timestamp), (64, 1234));
        assert!(c.refresh_catalog(&d, 5678).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn refresh_catalog_error_names_recording_and_file() {
        let d = dir("refresh-error");
        let mut c = Catalog::open(&d, DEFAULT_CAPACITY, None, 0).unwrap();
        c.add_new_recording(sample(0)).unwrap();
        c.add_new_recording(sample(1)).unwrap();
        // The highest segment of recording 1 cannot be read: it is a directory.
        let path = d.join(crate::segment::segment_file_name(1, 0));
        std::fs::create_dir_all(&path).unwrap();
        let err = c.refresh_catalog(&d, 1).unwrap_err();
        assert!(
            matches!(
                err,
                CatalogError::Recovery {
                    recording_id: 1,
                    ..
                }
            ),
            "{err:?}"
        );
        let message = err.to_string();
        assert!(message.contains("recording 1"), "{message}");
        assert!(message.contains(&path.display().to_string()), "{message}");
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn grows_beyond_initial_capacity() {
        let d = dir("grow");
        let mut c = Catalog::open(&d, 4096, None, 0).unwrap();
        for i in 0..100 {
            c.add_new_recording(sample(i)).unwrap();
        }
        assert!(std::fs::metadata(d.join(CATALOG_FILE_NAME)).unwrap().len() > 4096);
        drop(c);
        let c = Catalog::open(&d, 4096, None, 0).unwrap();
        assert_eq!(c.count(), 100);
        let _ = std::fs::remove_dir_all(d);
    }
}
