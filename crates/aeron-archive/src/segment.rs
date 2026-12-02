//! Segment files `<recordingId>-<segmentBasePosition>.rec` (`Archive.segmentFileName`,
//! `RecordingWriter`, `RecordingReader` at 1.53.0), Req 17.2, 17.6.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use aeron_protocol::frame::{data, frame_type, FRAME_ALIGNMENT};

/// Segment file suffix.
pub const RECORDING_SEGMENT_SUFFIX: &str = ".rec";

/// `Archive.segmentFileName`.
pub fn segment_file_name(recording_id: i64, segment_base_position: i64) -> String {
    format!("{recording_id}-{segment_base_position}{RECORDING_SEGMENT_SUFFIX}")
}

/// Base position of the segment holding `position` (`AeronArchive.segmentFileBasePosition`).
pub fn segment_file_base_position(
    start_position: i64,
    position: i64,
    term_buffer_length: usize,
    segment_file_length: usize,
) -> i64 {
    let start_term_base_position =
        start_position - (start_position & (term_buffer_length as i64 - 1));
    let length_from_base_position = position - start_term_base_position;
    let segments =
        length_from_base_position - (length_from_base_position & (segment_file_length as i64 - 1));
    start_term_base_position + segments
}

/// Segment file length for a recording: at least the term length (and a power of two).
pub fn segment_length_for(configured: usize, term_buffer_length: usize) -> usize {
    configured.max(term_buffer_length)
}

/// Parses `<recordingId>-<base>.rec`.
pub fn parse_segment_file_name(name: &str) -> Option<(i64, i64)> {
    let stem = name.strip_suffix(RECORDING_SEGMENT_SUFFIX)?;
    let (id, base) = stem.split_once('-')?;
    Some((id.parse().ok()?, base.parse().ok()?))
}

/// Segment files of `recording_id` in `archive_dir`, sorted by base position.
pub fn list_segments(archive_dir: &Path, recording_id: i64) -> io::Result<Vec<(i64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(archive_dir)? {
        let entry = entry?;
        if let Some((id, base)) = entry.file_name().to_str().and_then(parse_segment_file_name) {
            if id == recording_id {
                out.push((base, entry.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Wraps an I/O error so its message names `path`.
fn with_path(path: &Path, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{}: {err}", path.display()))
}

/// Recovers the stop position of a recording left without one by an unclean shutdown
/// (`Catalog.computeStopPosition` / `recoverStopOffset` at 1.53.0).
///
/// Only the segment file with the highest base position is read. Its frames are walked from
/// the recording's start offset (when that file holds the start term) or from 0, until a
/// frame length `<= 0` or a frame running past the segment or file end. Returns
/// `start_position` when there is no segment file; the result is never below it.
///
/// A last fragment torn by the crash (not padding, straddling a page, with an all-zero page
/// after its first page) is excluded and its bytes are zeroed on disk, so a later walk after
/// an extension cannot read them as frame headers. Upstream refuses to start the Archive
/// here and leaves the fix to `ArchiveTool verify`; this recovers automatically instead.
pub fn recover_stop_position(
    archive_dir: &Path,
    recording_id: i64,
    start_position: i64,
    term_buffer_length: usize,
    segment_length: usize,
) -> io::Result<i64> {
    let segments =
        list_segments(archive_dir, recording_id).map_err(|e| with_path(archive_dir, e))?;
    let Some((base, path)) = segments.into_iter().next_back() else {
        return Ok(start_position);
    };
    let bytes = std::fs::read(&path).map_err(|e| with_path(&path, e))?;
    let limit = bytes.len().min(segment_length);
    let start_term_base = start_position - (start_position & (term_buffer_length as i64 - 1));
    let mut offset = if base == start_term_base {
        (start_position - base).max(0) as usize
    } else {
        0
    };
    let mut last_fragment = None;
    while offset + data::HEADER_LENGTH <= limit {
        let frame_length = i32::from_le_bytes(
            bytes[offset..offset + 4]
                .try_into()
                .expect("slice of length 4"),
        );
        if frame_length <= 0 {
            break;
        }
        let aligned = (frame_length as usize).div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
        if offset + aligned > limit {
            break;
        }
        last_fragment = Some((offset, aligned));
        offset += aligned;
    }
    if let Some((fragment_offset, aligned)) = last_fragment {
        if is_torn(&bytes, fragment_offset, aligned) {
            zero_range(&path, fragment_offset, aligned).map_err(|e| with_path(&path, e))?;
            offset = fragment_offset;
        }
    }
    Ok((base + offset as i64).max(start_position))
}

/// Page size used to detect a torn fragment (`Catalog.PAGE_SIZE` at 1.53.0).
const RECOVERY_PAGE_SIZE: usize = 4096;

/// Whether the fragment at `offset` (`aligned` bytes) was torn by a crash: it is not padding,
/// it straddles a page boundary and some page after its first one is all zero. Padding is
/// never torn: only its header is written, so the pages after it are zero by design.
fn is_torn(bytes: &[u8], offset: usize, aligned: usize) -> bool {
    let frame_type = u16::from_le_bytes([bytes[offset + 6], bytes[offset + 7]]);
    let first_page_end = (offset / RECOVERY_PAGE_SIZE + 1) * RECOVERY_PAGE_SIZE;
    let end = offset + aligned;
    frame_type != frame_type::PAD
        && end > first_page_end
        && (first_page_end..end)
            .step_by(RECOVERY_PAGE_SIZE)
            .any(|page| {
                bytes[page..(page + RECOVERY_PAGE_SIZE).min(end)]
                    .iter()
                    .all(|b| *b == 0)
            })
}

/// Zeroes `length` bytes at `offset` in the file at `path`, keeping its length.
fn zero_range(path: &Path, offset: usize, length: usize) -> io::Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    write_all_at(&file, &vec![0u8; length], offset as u64)?;
    file.sync_data()
}

/// Writes recorded blocks into segment files.
#[derive(Debug)]
pub struct RecordingWriter {
    archive_dir: PathBuf,
    recording_id: i64,
    start_position: i64,
    term_buffer_length: usize,
    segment_length: usize,
    file_sync_level: i32,
    segment_base_position: i64,
    segment_offset: usize,
    file: Option<File>,
}

impl RecordingWriter {
    /// Writer continuing at `position` (the start, or the stop position when extending).
    pub fn new(
        archive_dir: &Path,
        recording_id: i64,
        start_position: i64,
        position: i64,
        term_buffer_length: usize,
        segment_length: usize,
        file_sync_level: i32,
    ) -> Self {
        let segment_base_position = segment_file_base_position(
            start_position,
            position,
            term_buffer_length,
            segment_length,
        );
        Self {
            archive_dir: archive_dir.to_path_buf(),
            recording_id,
            start_position,
            term_buffer_length,
            segment_length,
            file_sync_level,
            segment_base_position,
            segment_offset: (position - segment_base_position) as usize,
            file: None,
        }
    }

    fn open_segment(&mut self) -> io::Result<()> {
        let path = self.archive_dir.join(segment_file_name(
            self.recording_id,
            self.segment_base_position,
        ));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        if file.metadata()?.len() < self.segment_length as u64 {
            file.set_len(self.segment_length as u64)?;
        }
        self.file = Some(file);
        Ok(())
    }

    /// Writes a block of frames (`RecordingWriter.onBlock`): a padding frame contributes
    /// only its header, but the position advances over the whole padded region.
    pub fn on_block(&mut self, block: &[u8]) -> io::Result<()> {
        if self.segment_offset >= self.segment_length {
            self.close_segment()?;
            self.segment_base_position += self.segment_length as i64;
            self.segment_offset = 0;
        }
        if self.file.is_none() {
            self.open_segment()?;
        }
        let is_padding = block.len() >= data::HEADER_LENGTH
            && u16::from_le_bytes([block[6], block[7]]) == frame_type::PAD;
        let data_length = if is_padding {
            data::HEADER_LENGTH
        } else {
            block.len()
        };
        write_all_at(
            self.file.as_ref().expect("segment open"),
            &block[..data_length],
            self.segment_offset as u64,
        )?;
        if self.file_sync_level > 0 {
            self.sync()?;
        }
        self.segment_offset += block.len();
        Ok(())
    }

    /// Recorded position.
    pub fn position(&self) -> i64 {
        self.segment_base_position + self.segment_offset as i64
    }

    fn sync(&self) -> io::Result<()> {
        if let Some(file) = &self.file {
            if self.file_sync_level > 1 {
                file.sync_all()?;
            } else {
                file.sync_data()?;
            }
        }
        Ok(())
    }

    fn close_segment(&mut self) -> io::Result<()> {
        if let Some(file) = self.file.take() {
            if self.file_sync_level > 0 {
                file.sync_all()?;
            }
        }
        Ok(())
    }

    /// Closes the current segment.
    pub fn close(&mut self) -> io::Result<()> {
        self.close_segment()
    }

    pub fn start_position(&self) -> i64 {
        self.start_position
    }

    pub fn term_buffer_length(&self) -> usize {
        self.term_buffer_length
    }
}

#[cfg(unix)]
fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(bytes, offset)
}

#[cfg(unix)]
fn read_exact_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(bytes, offset)
}

#[cfg(not(unix))]
fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut written = 0;
    while written < bytes.len() {
        written += file.seek_write(&bytes[written..], offset + written as u64)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut read = 0;
    while read < bytes.len() {
        let n = file.seek_read(&mut bytes[read..], offset + read as u64)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        read += n;
    }
    Ok(())
}

/// Reads recorded frames back from segment files.
#[derive(Debug)]
pub struct RecordingReader {
    archive_dir: PathBuf,
    recording_id: i64,
    start_position: i64,
    term_buffer_length: usize,
    segment_length: usize,
    segment_base_position: i64,
    file: Option<File>,
}

impl RecordingReader {
    pub fn new(
        archive_dir: &Path,
        recording_id: i64,
        start_position: i64,
        term_buffer_length: usize,
        segment_length: usize,
    ) -> Self {
        Self {
            archive_dir: archive_dir.to_path_buf(),
            recording_id,
            start_position,
            term_buffer_length,
            segment_length,
            segment_base_position: i64::MIN,
            file: None,
        }
    }

    fn file_for(&mut self, position: i64) -> io::Result<&File> {
        let base = segment_file_base_position(
            self.start_position,
            position,
            self.term_buffer_length,
            self.segment_length,
        );
        if base != self.segment_base_position || self.file.is_none() {
            let path = self
                .archive_dir
                .join(segment_file_name(self.recording_id, base));
            self.file = Some(File::open(path)?);
            self.segment_base_position = base;
        }
        Ok(self.file.as_ref().expect("segment open"))
    }

    /// Reads up to `max` bytes of whole frames starting at `position` and ending at or
    /// before `limit_position` and the end of the term. Padding frames are returned as
    /// their header only (with the frame length covering the padded region). Returns the
    /// number of position bytes covered (0 when no complete frame is available).
    pub fn read(
        &mut self,
        position: i64,
        limit_position: i64,
        max: usize,
        out: &mut Vec<u8>,
    ) -> io::Result<usize> {
        out.clear();
        let term_offset = (position & (self.term_buffer_length as i64 - 1)) as usize;
        let to_term_end = self.term_buffer_length - term_offset;
        let available = ((limit_position - position).max(0) as usize).min(to_term_end);
        let length = available.min(max.max(FRAME_ALIGNMENT * 2));
        if length < data::HEADER_LENGTH {
            return Ok(0);
        }
        let segment_offset = (position
            - segment_file_base_position(
                self.start_position,
                position,
                self.term_buffer_length,
                self.segment_length,
            )) as u64;
        let file = self.file_for(position)?;
        let mut buffer = vec![0u8; length];
        read_exact_at(file, &mut buffer, segment_offset)?;
        let mut offset = 0usize;
        let mut covered = 0usize;
        while offset + data::HEADER_LENGTH <= buffer.len() {
            let frame_length =
                i32::from_le_bytes(buffer[offset..offset + 4].try_into().expect("4 bytes"));
            if frame_length <= 0 {
                break;
            }
            let aligned = (frame_length as usize).div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
            let is_padding =
                u16::from_le_bytes([buffer[offset + 6], buffer[offset + 7]]) == frame_type::PAD;
            if is_padding {
                // A padding frame is returned on its own so replay can append padding.
                if !out.is_empty() || covered + aligned > available {
                    break;
                }
                out.extend_from_slice(&buffer[offset..offset + data::HEADER_LENGTH]);
                covered += aligned;
                break;
            }
            if offset + aligned > buffer.len() {
                break;
            }
            out.extend_from_slice(&buffer[offset..offset + aligned]);
            offset += aligned;
            covered += aligned;
        }
        Ok(covered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_base_positions_and_names() {
        let term = 64 * 1024;
        let segment = 256 * 1024;
        assert_eq!(segment_file_base_position(0, 0, term, segment), 0);
        assert_eq!(
            segment_file_base_position(0, segment as i64 + 5, term, segment),
            segment as i64
        );
        // Start mid-term: segments align to the start's term base.
        let start = 3 * term as i64 + 640;
        assert_eq!(
            segment_file_base_position(start, start, term, segment),
            3 * term as i64
        );
        assert_eq!(
            segment_file_base_position(start, 3 * term as i64 + segment as i64, term, segment),
            3 * term as i64 + segment as i64
        );
        assert_eq!(segment_file_name(7, 196608), "7-196608.rec");
        assert_eq!(parse_segment_file_name("7-196608.rec"), Some((7, 196608)));
        assert_eq!(parse_segment_file_name("archive.catalog"), None);
    }

    const TERM: usize = 64 * 1024;

    fn recovery_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("aeron-recover-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// A data frame of `length` bytes (header included), aligned, every byte non-zero.
    fn frame(length: usize) -> Vec<u8> {
        let mut f = vec![0xAB; length.div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT];
        f[0..4].copy_from_slice(&(length as i32).to_le_bytes());
        f[6..8].copy_from_slice(&frame_type::DATA.to_le_bytes());
        f
    }

    /// A padding frame covering `length` bytes: only the header is written, the rest is zero.
    fn padding(length: usize) -> Vec<u8> {
        let mut f = vec![0; length];
        f[0..4].copy_from_slice(&(length as i32).to_le_bytes());
        f[6..8].copy_from_slice(&frame_type::PAD.to_le_bytes());
        f
    }

    /// Writes `frames` from `offset` into a zeroed file of `file_length` bytes.
    fn write_segment(path: &Path, offset: usize, frames: &[Vec<u8>], file_length: usize) {
        let mut bytes = vec![0u8; file_length];
        let mut at = offset;
        for f in frames {
            let n = f.len().min(file_length - at);
            bytes[at..at + n].copy_from_slice(&f[..n]);
            at += n;
        }
        std::fs::write(path, bytes).unwrap();
    }

    #[test]
    fn recover_without_segment_file_is_start_position() {
        let d = recovery_dir("none");
        assert_eq!(
            recover_stop_position(&d, 0, 4096, TERM, TERM).unwrap(),
            4096
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_walks_only_highest_segment() {
        let segment = 2 * TERM;
        let d = recovery_dir("highest");
        write_segment(
            &d.join(segment_file_name(3, 0)),
            0,
            &vec![frame(100); 8],
            segment,
        );
        let frames = [frame(96), frame(100), frame(40)];
        let p = d.join(segment_file_name(3, segment as i64));
        write_segment(&p, 0, &frames, segment);
        assert_eq!(
            recover_stop_position(&d, 3, 0, TERM, segment).unwrap(),
            segment as i64 + 96 + 128 + 64
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_starts_at_offset_zero_or_mid_term() {
        let d = recovery_dir("start");
        let frames = [frame(96), frame(100)];
        write_segment(&d.join(segment_file_name(1, 0)), 0, &frames, TERM);
        assert_eq!(recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(), 224);
        // Recording starting mid-term: the walk starts at the start offset.
        let start = 3 * TERM as i64 + 640;
        let p = d.join(segment_file_name(2, 3 * TERM as i64));
        write_segment(&p, 640, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 2, start, TERM, TERM).unwrap(),
            start + 224
        );
        // A later segment of that recording is walked from 0.
        let p = d.join(segment_file_name(2, 4 * TERM as i64));
        write_segment(&p, 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 2, start, TERM, TERM).unwrap(),
            4 * TERM as i64 + 224
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_skips_padding_in_middle_and_at_segment_end() {
        let d = recovery_dir("padding");
        let frames = [frame(64), padding(1024), frame(64)];
        write_segment(&d.join(segment_file_name(1, 0)), 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(),
            64 + 1024 + 64
        );
        let frames = [frame(64), padding(TERM - 64)];
        write_segment(&d.join(segment_file_name(2, 0)), 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 2, 0, TERM, TERM).unwrap(),
            TERM as i64
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_stops_at_frame_past_segment_or_file_end() {
        let d = recovery_dir("past");
        // Frame claims to run past the segment length.
        let frames = [frame(TERM - 64), frame(128)];
        write_segment(&d.join(segment_file_name(1, 0)), 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(),
            TERM as i64 - 64
        );
        // File shorter than the segment length: the second frame is cut off by the file end.
        let frames = [frame(1024), frame(1024)];
        write_segment(&d.join(segment_file_name(2, 0)), 0, &frames, 1536);
        assert_eq!(recover_stop_position(&d, 2, 0, TERM, TERM).unwrap(), 1024);
        let _ = std::fs::remove_dir_all(d);
    }

    /// A data fragment of `length` bytes whose bytes after the first `written` are zero.
    fn torn(length: usize, written: usize) -> Vec<u8> {
        let mut f = frame(length);
        f[written..].fill(0);
        f
    }

    #[test]
    fn recover_excludes_and_zeroes_torn_fragment() {
        let d = recovery_dir("torn");
        let p = d.join(segment_file_name(1, 0));
        // 4064 bytes, then a fragment crossing into the next page, which is all zero.
        write_segment(&p, 0, &[frame(4064), torn(4128, 32)], TERM);
        assert_eq!(recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(), 4064);
        let bytes = std::fs::read(&p).unwrap();
        assert_eq!(bytes.len(), TERM);
        assert!(bytes[4064..4064 + 4128].iter().all(|b| *b == 0));
        assert_eq!(bytes[..4064], frame(4064)[..]);
        // Running the recovery again finds the same stop position.
        assert_eq!(recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(), 4064);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_keeps_complete_straddling_fragment() {
        let d = recovery_dir("complete");
        let p = d.join(segment_file_name(1, 0));
        let frames = [frame(4064), frame(4128)];
        write_segment(&p, 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(),
            4064 + 4128
        );
        assert_eq!(
            std::fs::read(&p).unwrap()[4064..4064 + 4128],
            frame(4128)[..]
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_never_treats_padding_as_torn() {
        let d = recovery_dir("pad-torn");
        let p = d.join(segment_file_name(1, 0));
        let frames = [frame(4064), padding(TERM - 4064)];
        write_segment(&p, 0, &frames, TERM);
        assert_eq!(
            recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(),
            TERM as i64
        );
        let bytes = std::fs::read(&p).unwrap();
        assert_eq!(bytes[4064..4064 + 32], padding(TERM - 4064)[..32]);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_keeps_last_fragment_within_one_page() {
        let d = recovery_dir("one-page");
        let p = d.join(segment_file_name(1, 0));
        // The last fragment ends exactly at the page end: it does not straddle.
        let frames = [frame(64), torn(4032, 32)];
        write_segment(&p, 0, &frames, TERM);
        assert_eq!(recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(), 4096);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn recover_stops_at_zero_or_negative_frame_length() {
        let d = recovery_dir("length");
        let mut bad = frame(64);
        bad[0..4].copy_from_slice(&(-5i32).to_le_bytes());
        let frames = [frame(64), bad, frame(64)];
        write_segment(&d.join(segment_file_name(1, 0)), 0, &frames, TERM);
        assert_eq!(recover_stop_position(&d, 1, 0, TERM, TERM).unwrap(), 64);
        let frames = [frame(64), frame(64)];
        write_segment(&d.join(segment_file_name(2, 0)), 0, &frames, TERM);
        assert_eq!(recover_stop_position(&d, 2, 0, TERM, TERM).unwrap(), 128);
        let _ = std::fs::remove_dir_all(d);
    }
}
