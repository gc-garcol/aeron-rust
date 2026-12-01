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
}
