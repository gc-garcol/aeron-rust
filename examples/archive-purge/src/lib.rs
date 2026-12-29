//! The two ways to delete data of an Aeron Archive recording, after [Purging] in the Aeron
//! documentation:
//!
//! - purging deletes whole segment files from the start: [`purge_to_length`] keeps the latest
//!   part of a recording that is still being written;
//! - truncation deletes everything after a position: [`truncate_after`].
//!
//! [Purging]: https://aeron.io/docs/aeron-archive/purging-and-truncation/

use std::path::Path;
use std::time::{Duration, Instant};

use aeron_archive::segment::segment_file_base_position;
use aeron_archive::{Archive, ArchiveContext};
use aeron_archive_client::{
    AeronArchive, ArchiveClientContext, RecordingSignal, ReplayParams, SourceLocation,
    REPLAY_ALL_AND_STOP,
};
use aeron_client::{Aeron, Context, ExclusivePublication, OfferResult};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

pub const CHANNEL: &str = "aeron:ipc";
pub const STREAM_ID: i32 = 100;
const REPLAY_STREAM_ID: i32 = 200;
pub const MIB: i64 = 1024 * 1024;
/// A recording can only be purged in steps of this. It is a multiple of the term length.
pub const SEGMENT_LENGTH: i64 = MIB;
/// A message: its number, then zeros.
pub const MESSAGE_LENGTH: usize = 1000;
const TIMEOUT: Duration = Duration::from_secs(10);

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// A media driver with an archive, and a client of it. Fields drop in this order.
#[derive(Debug)]
pub struct ArchivingDriver {
    pub aeron: Aeron,
    _archive: Archive,
    _driver: MediaDriver,
}

impl ArchivingDriver {
    /// Starts with an empty archive in `dir/archive`.
    pub fn launch(dir: &Path) -> Result<Self> {
        let (aeron_dir, archive_dir) = (dir.join("aeron"), dir.join("archive"));
        if archive_dir.exists() {
            std::fs::remove_dir_all(&archive_dir)?;
        }
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, aeron_dir.to_str().ok_or("directory name")?)
            .set(prop::DIR_DELETE_ON_START, "true")
            .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "1m");
        let driver = MediaDriver::launch(DriverConfig::from_properties(&props)?)?;
        let mut ctx = ArchiveContext::new(&archive_dir, &aeron_dir);
        ctx.segment_file_length = SEGMENT_LENGTH as usize;
        let archive = Archive::launch(ctx)?;
        Ok(Self {
            aeron: Aeron::connect(Context::new(&aeron_dir))?,
            _archive: archive,
            _driver: driver,
        })
    }

    pub fn client(&self) -> Result<AeronArchive<'_>> {
        let ctx = ArchiveClientContext::default();
        Ok(AeronArchive::connect(&self.aeron, ctx)?)
    }
}

/// A stream of numbered messages, 1, 2, 3..., that is being recorded.
#[derive(Debug)]
pub struct Writer {
    pub recording_id: i64,
    /// Number of the last message.
    pub last: i64,
    /// Position after the last message.
    pub position: i64,
    publication: ExclusivePublication,
}

impl Writer {
    pub fn start(archive: &mut AeronArchive<'_>) -> Result<Self> {
        archive.start_recording(CHANNEL, STREAM_ID, SourceLocation::Local, true)?;
        let publication = archive
            .aeron()
            .add_exclusive_publication(CHANNEL, STREAM_ID)?;
        let started = archive.wait_for_signal(|s| s.signal == RecordingSignal::Start)?;
        Ok(Self {
            recording_id: started.recording_id,
            last: 0,
            position: 0,
            publication,
        })
    }

    pub fn write(&mut self) -> Result<()> {
        let mut message = [0; MESSAGE_LENGTH];
        message[..8].copy_from_slice(&(self.last + 1).to_le_bytes());
        let deadline = Instant::now() + TIMEOUT;
        loop {
            // Back pressured when the archive is behind.
            if let OfferResult::Position(position) = self.publication.offer(&message)? {
                self.last += 1;
                self.position = position;
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("the archive does not record".into());
            }
            std::thread::yield_now();
        }
    }

    /// Ends the stream, and with it the recording.
    pub fn finish(self, archive: &mut AeronArchive<'_>) -> Result<()> {
        let recording_id = self.recording_id;
        drop(self.publication);
        archive.wait_for_signal(|s| {
            s.recording_id == recording_id && s.signal == RecordingSignal::Stop
        })?;
        Ok(())
    }
}

/// A purge that deleted something.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Purged {
    /// Where the recording starts now.
    pub start_position: i64,
    /// Segment files deleted.
    pub segments: i64,
}

/// Deletes the start of a recording that is longer than `max_length`, which may be in progress.
/// At least the last `max_length` bytes stay, and less than a segment more.
pub fn purge_to_length(
    archive: &mut AeronArchive<'_>,
    recording_id: i64,
    max_length: i64,
) -> Result<Option<Purged>> {
    let mut found = None;
    archive.list_recording(recording_id, |d| {
        found = Some((
            d.start_position,
            d.term_buffer_length as usize,
            d.segment_file_length as usize,
        ));
    })?;
    let (start, term_length, segment_length) = found.ok_or("no such recording")?;
    let recorded = archive.get_max_recorded_position(recording_id)?;
    if recorded - start <= max_length {
        return Ok(None);
    }
    // The archive only accepts the start of a segment.
    let start_position =
        segment_file_base_position(start, recorded - max_length, term_length, segment_length);
    if start_position <= start {
        return Ok(None);
    }
    let segments = archive.purge_segments(recording_id, start_position)?;
    Ok(Some(Purged {
        start_position,
        segments,
    }))
}

/// Deletes everything after `position`, the end of a message, from a stopped recording.
pub fn truncate_after(
    archive: &mut AeronArchive<'_>,
    recording_id: i64,
    position: i64,
) -> Result<()> {
    Ok(archive.truncate_recording(recording_id, position)?)
}

/// First and last number in the recording, which must have no gap between them.
pub fn numbers(archive: &mut AeronArchive<'_>, recording_id: i64) -> Result<(i64, i64)> {
    let end = archive.get_max_recorded_position(recording_id)?;
    let params = ReplayParams {
        // From the start, wherever that is.
        length: REPLAY_ALL_AND_STOP,
        ..Default::default()
    };
    let replay = archive.replay(recording_id, CHANNEL, REPLAY_STREAM_ID, params)?;
    let (mut first, mut last, mut position, mut gap) = (None, 0, 0, false);
    let deadline = Instant::now() + TIMEOUT;
    while position < end {
        let polled = replay.poll(
            |message, header| {
                let number = message
                    .first_chunk()
                    .map_or(0, |bytes| i64::from_le_bytes(*bytes));
                gap |= first.is_some() && number != last + 1;
                first.get_or_insert(number);
                last = number;
                position = header.position();
            },
            10,
        );
        if polled == 0 {
            if Instant::now() >= deadline {
                return Err(format!("the replay stopped at {position} of {end}").into());
            }
            std::thread::yield_now();
        }
    }
    match first {
        Some(first) if !gap => Ok((first, last)),
        _ => Err("the recording has gaps".into()),
    }
}
