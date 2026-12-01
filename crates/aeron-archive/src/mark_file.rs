//! Archive mark file `archive-mark.dat` (`io.aeron.archive.ArchiveMarkFile` at 1.53.0).
//!
//! Layout: SBE message header (8 bytes) + `MarkFileHeader` block (128 bytes) + four
//! var-length strings within the first 8 KiB, followed by the error buffer. The `version`
//! field is written last to signal readiness; the activity timestamp is refreshed while
//! the archive runs.

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use aeron_sbe::archive_mark::MarkFileHeader;
use aeron_sbe::MessageHeader;

use crate::catalog::SEMANTIC_VERSION;
use crate::context::ArchiveContext;

/// Mark file name.
pub const FILENAME: &str = "archive-mark.dat";
/// Header region length (`ArchiveMarkFile.HEADER_LENGTH`).
pub const HEADER_LENGTH: usize = 8 * 1024;
/// Offset of the `MarkFileHeader` block (after the SBE message header).
pub const HEADER_OFFSET: usize = MessageHeader::ENCODED_LENGTH;
const VERSION_OFFSET: usize = HEADER_OFFSET;
const ACTIVITY_TIMESTAMP_OFFSET: usize = HEADER_OFFSET + 8;
const PAGE_SIZE: usize = 4096;

/// The archive mark file.
#[derive(Debug)]
pub struct ArchiveMarkFile {
    path: PathBuf,
    file: std::fs::File,
}

impl ArchiveMarkFile {
    /// Creates (or replaces) the mark file for `ctx` with version 0 (not yet ready).
    pub fn create(ctx: &ArchiveContext, archive_id: i64, now_ms: i64) -> std::io::Result<Self> {
        let path = ctx.archive_dir.join(FILENAME);
        let length = (HEADER_LENGTH + ctx.error_buffer_length).div_ceil(PAGE_SIZE) * PAGE_SIZE;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        file.set_len(length as u64)?;
        let header = MarkFileHeader {
            version: 0,
            activity_timestamp: now_ms,
            start_timestamp: now_ms,
            pid: std::process::id() as i64,
            control_stream_id: ctx.control_stream_id,
            local_control_stream_id: ctx.local_control_stream_id,
            events_stream_id: ctx.recording_events_stream_id,
            header_length: HEADER_LENGTH as i32,
            error_buffer_length: ctx.error_buffer_length as i32,
            archive_id,
            control_channel: ctx.control_channel.clone().unwrap_or_default(),
            local_control_channel: ctx.local_control_channel.clone(),
            events_channel: ctx.recording_events_channel.clone().unwrap_or_default(),
            aeron_directory: ctx.aeron_dir.display().to_string(),
        };
        let bytes = header
            .to_bytes()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        if bytes.len() > HEADER_LENGTH {
            return Err(std::io::Error::other(format!(
                "ArchiveMarkFile headerLength={} > headerLengthCapacity={HEADER_LENGTH}",
                bytes.len()
            )));
        }
        file.write_all(&bytes)?;
        file.sync_data()?;
        Ok(Self { path, file })
    }

    fn write_at(&mut self, offset: usize, bytes: &[u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(offset as u64))?;
        self.file.write_all(bytes)
    }

    /// Publishes the archive version, marking the archive ready.
    pub fn signal_ready(&mut self, now_ms: i64) -> std::io::Result<()> {
        self.update_activity_timestamp(now_ms)?;
        self.write_at(VERSION_OFFSET, &SEMANTIC_VERSION.to_le_bytes())?;
        self.file.sync_data()
    }

    /// Refreshes the activity timestamp.
    pub fn update_activity_timestamp(&mut self, now_ms: i64) -> std::io::Result<()> {
        self.write_at(ACTIVITY_TIMESTAMP_OFFSET, &now_ms.to_le_bytes())
    }

    /// Marks the archive as no longer running (activity timestamp cleared).
    pub fn signal_terminated(&mut self) -> std::io::Result<()> {
        self.write_at(ACTIVITY_TIMESTAMP_OFFSET, &(-1i64).to_le_bytes())?;
        self.file.sync_data()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}
