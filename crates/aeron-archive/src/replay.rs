//! Replay sessions (`io.aeron.archive.ReplaySession` at 1.53.0): read recorded frames from
//! the segment files and publish them as blocks on an exclusive publication whose initial
//! position matches the recording (Req 19.1-19.5).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use aeron_client::{AppendError, ExclusivePublication, OfferResult};
use aeron_protocol::frame::{data, frame_type, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::TERM_MAX_LENGTH;

use crate::control::{GENERIC_ERROR, INVALID_POSITION};
use crate::segment::{segment_file_base_position, segment_file_name};

/// Where the replay's moving stop position comes from (`replayLimitPosition` counter).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayLimit {
    /// The recording was stopped when the replay started: replay up to its stop position.
    Stopped,
    /// Follow the recording position of an active recording.
    Recording(i64),
    /// A client supplied bounding counter (BoundedReplay).
    Counter {
        counter_id: i32,
        registration_id: i64,
    },
}

/// The current value of a replay's limit counter and whether it can still move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitValue {
    pub position: i64,
    /// `true` once the counter is closed (recording stopped / counter freed).
    pub is_final: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Init,
    Replay,
    Inactive,
    Done,
}

/// Parameters of a replay validated by the conductor.
#[derive(Debug, Clone)]
pub struct ReplayParams {
    pub replay_session_id: i64,
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub replay_position: i64,
    pub replay_length: i64,
    pub start_position: i64,
    pub stop_position: i64,
    pub segment_length: usize,
    pub term_length: usize,
    /// Stream id of the recording (frames in the segment files carry it).
    pub stream_id: i32,
    pub buffer_length: usize,
    pub limit: ReplayLimit,
    pub connect_deadline_ms: i64,
}

/// One replay of a recording to a publication.
pub struct ReplaySession {
    pub replay_session_id: i64,
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub limit: ReplayLimit,
    publication: ExclusivePublication,
    archive_dir: PathBuf,
    replay_position: i64,
    replay_limit: i64,
    start_position: i64,
    stop_position: i64,
    segment_length: usize,
    term_length: usize,
    stream_id: i32,
    segment_file_base_position: i64,
    term_offset: usize,
    term_base_segment_offset: usize,
    file: Option<File>,
    buffer: Vec<u8>,
    state: State,
    connect_deadline_ms: i64,
    aborted: bool,
    ok_sent: bool,
    /// Error to report to the control session once done: `(relevant code, message)`.
    pub error: Option<(i64, String)>,
}

impl std::fmt::Debug for ReplaySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplaySession")
            .field("replay_session_id", &self.replay_session_id)
            .field("recording_id", &self.recording_id)
            .field("replay_position", &self.replay_position)
            .field("replay_limit", &self.replay_limit)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// What a duty cycle wants the conductor to tell the control session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayEvent {
    /// The segment is open: answer the request with OK and the replay session id.
    Started,
}

impl ReplaySession {
    pub fn new(
        params: ReplayParams,
        publication: ExclusivePublication,
        archive_dir: &Path,
    ) -> Self {
        let segment_file_base_position = segment_file_base_position(
            params.start_position,
            params.replay_position,
            params.term_length,
            params.segment_length,
        );
        Self {
            replay_session_id: params.replay_session_id,
            control_session_id: params.control_session_id,
            correlation_id: params.correlation_id,
            recording_id: params.recording_id,
            limit: params.limit,
            publication,
            archive_dir: archive_dir.to_path_buf(),
            replay_position: params.replay_position,
            replay_limit: params.replay_position.saturating_add(params.replay_length),
            start_position: params.start_position,
            stop_position: params.stop_position,
            segment_length: params.segment_length,
            term_length: params.term_length,
            stream_id: params.stream_id,
            segment_file_base_position,
            term_offset: 0,
            term_base_segment_offset: 0,
            file: None,
            buffer: vec![0; params.buffer_length],
            state: State::Init,
            connect_deadline_ms: params.connect_deadline_ms,
            aborted: false,
            ok_sent: false,
            error: None,
        }
    }

    /// Requests the session to stop on its next duty cycle (`abort`).
    pub fn abort(&mut self) {
        self.aborted = true;
    }

    pub fn is_done(&self) -> bool {
        self.state == State::Done
    }

    /// Current replay position.
    pub fn replay_position(&self) -> i64 {
        self.replay_position
    }

    /// Session id of the replay publication.
    pub fn publication_session_id(&self) -> i32 {
        self.publication.session_id()
    }

    /// Closes the publication; it lingers so subscribers can drain it.
    pub fn close(&mut self) {
        self.publication.close();
        self.file = None;
    }

    /// One duty cycle (`ReplaySession.doWork`); `limit` is the current value of the limit
    /// counter (`None` for [`ReplayLimit::Stopped`]).
    pub fn do_work(
        &mut self,
        now_ms: i64,
        limit: Option<LimitValue>,
    ) -> (usize, Option<ReplayEvent>) {
        let mut work = 0;
        let mut event = None;
        if self.aborted && self.state != State::Done {
            self.state = State::Inactive;
        }
        let result = (|| -> Result<(), (i64, String)> {
            if self.state == State::Init {
                let (w, e) = self.init(now_ms)?;
                work += w;
                event = e;
            }
            if self.state == State::Replay {
                work += self.replay(limit)?;
            }
            Ok(())
        })();
        if let Err((code, message)) = result {
            self.error = Some((
                code,
                format!(
                    "{message}, recordingId={}, replaySessionId={}, segmentFile={}",
                    self.recording_id,
                    self.replay_session_id,
                    segment_file_name(self.recording_id, self.segment_file_base_position)
                ),
            ));
            self.state = State::Inactive;
        }
        if self.state == State::Inactive {
            self.file = None;
            self.state = State::Done;
        }
        (work, event)
    }

    fn io_error(e: io::Error) -> (i64, String) {
        (GENERIC_ERROR, e.to_string())
    }

    fn init(&mut self, now_ms: i64) -> Result<(usize, Option<ReplayEvent>), (i64, String)> {
        let mut event = None;
        if self.file.is_none() {
            let path = self.segment_path();
            if !path.exists() {
                if now_ms > self.connect_deadline_ms {
                    return Err((GENERIC_ERROR, "recording segment file not created".into()));
                }
                return Ok((0, None));
            }
            let term_mask = self.term_length as i64 - 1;
            let start_term_base_position = self.start_position - (self.start_position & term_mask);
            let segment_offset = ((self.replay_position - start_term_base_position)
                & (self.segment_length as i64 - 1)) as usize;
            let term_id = ((self.replay_position >> self.publication.position_bits_to_shift())
                as i32)
                .wrapping_add(self.publication.initial_term_id());
            self.file = Some(File::open(&path).map_err(Self::io_error)?);
            self.term_offset = (self.replay_position & term_mask) as usize;
            self.term_base_segment_offset = segment_offset - self.term_offset;
            if self.replay_position > self.start_position
                && self.replay_position != self.stop_position
            {
                let mut header = [0u8; data::HEADER_LENGTH];
                read_at(
                    self.file.as_ref().expect("open"),
                    &mut header,
                    segment_offset as u64,
                )
                .map_err(Self::io_error)?;
                let i32_at = |o: usize| i32::from_le_bytes(header[o..o + 4].try_into().expect("4"));
                if i32_at(data::TERM_OFFSET_FIELD_OFFSET) as usize != self.term_offset
                    || i32_at(data::TERM_ID_FIELD_OFFSET) != term_id
                    || i32_at(data::STREAM_ID_FIELD_OFFSET) != self.stream_id
                {
                    return Err((
                        INVALID_POSITION,
                        format!(
                            "replayPosition={} does not point to a valid frame",
                            self.replay_position
                        ),
                    ));
                }
            }
            if !self.ok_sent {
                self.ok_sent = true;
                event = Some(ReplayEvent::Started);
            }
        }
        if !self.publication.is_connected() {
            if now_ms > self.connect_deadline_ms {
                return Err((
                    GENERIC_ERROR,
                    format!(
                        "no connection established for replayChannel={}, replayStreamId={}",
                        self.publication.channel(),
                        self.publication.stream_id()
                    ),
                ));
            }
            return Ok((0, event));
        }
        self.state = State::Replay;
        Ok((1, event))
    }

    fn segment_path(&self) -> PathBuf {
        self.archive_dir.join(segment_file_name(
            self.recording_id,
            self.segment_file_base_position,
        ))
    }

    /// `true` when no new data can be replayed yet (`notExtended`).
    fn not_extended(&mut self, limit: LimitValue) -> bool {
        let old_stop_position = self.stop_position;
        let new_stop_position = old_stop_position.max(limit.position);
        if limit.is_final {
            self.replay_limit = self.replay_limit.min(new_stop_position);
        }
        if self.replay_position >= self.replay_limit {
            self.state = State::Inactive;
        } else if new_stop_position > old_stop_position {
            self.stop_position = new_stop_position;
            return false;
        }
        true
    }

    fn replay(&mut self, limit: Option<LimitValue>) -> Result<usize, (i64, String)> {
        if !self.publication.is_connected() {
            self.state = State::Inactive;
            return Ok(0);
        }
        if self.start_position == self.stop_position && self.replay_limit == self.replay_position {
            self.state = State::Inactive;
            return Ok(0);
        }
        if let Some(limit) = limit {
            if self.replay_position >= self.stop_position && self.not_extended(limit) {
                return Ok(0);
            }
        } else if self.replay_position >= self.stop_position {
            self.state = State::Inactive;
            return Ok(0);
        }
        if self.term_offset == self.term_length {
            self.next_term()?;
        }
        if self.publication.available_window() <= 0 {
            return Ok(0);
        }
        let bytes_read = self.read_recording()?;
        if bytes_read == 0 {
            return Ok(0);
        }
        let session_id = self.publication.session_id();
        let stream_id = self.publication.stream_id();
        let remaining =
            (self.replay_limit - self.replay_position).min(TERM_MAX_LENGTH as i64) as usize;
        let mut batch_offset = 0usize;
        let mut padding_frame_length = 0usize;
        while batch_offset < bytes_read && batch_offset < remaining {
            let frame_length = i32::from_le_bytes(
                self.buffer[batch_offset..batch_offset + 4]
                    .try_into()
                    .expect("4 bytes"),
            );
            if frame_length <= 0 {
                return Err((
                    GENERIC_ERROR,
                    format!(
                        "unexpected end of recording at position={}",
                        self.replay_position + batch_offset as i64
                    ),
                ));
            }
            let frame_length = frame_length as usize;
            let kind =
                u16::from_le_bytes([self.buffer[batch_offset + 6], self.buffer[batch_offset + 7]]);
            let aligned = frame_length.div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
            if kind == frame_type::DATA {
                if batch_offset + aligned > bytes_read {
                    break;
                }
                let at = batch_offset + data::SESSION_ID_FIELD_OFFSET;
                self.buffer[at..at + 4].copy_from_slice(&session_id.to_le_bytes());
                let at = batch_offset + data::STREAM_ID_FIELD_OFFSET;
                self.buffer[at..at + 4].copy_from_slice(&stream_id.to_le_bytes());
                batch_offset += aligned;
            } else if kind == frame_type::PAD {
                padding_frame_length = frame_length;
                break;
            } else {
                // Unknown frame types are skipped as data of their aligned length.
                if batch_offset + aligned > bytes_read {
                    break;
                }
                batch_offset += aligned;
            }
        }
        let mut work = 0;
        if batch_offset > 0 {
            let result = self.publication.offer_block(&self.buffer[..batch_offset]);
            if self.has_publication_advanced(result, batch_offset)? {
                work += 1;
            } else {
                padding_frame_length = 0;
            }
        }
        if padding_frame_length > 0 {
            let result = self
                .publication
                .append_padding(padding_frame_length - data::HEADER_LENGTH);
            let aligned = padding_frame_length.div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
            if self.has_publication_advanced(result, aligned)? {
                work += 1;
            }
        }
        Ok(work)
    }

    fn has_publication_advanced(
        &mut self,
        result: Result<OfferResult, AppendError>,
        aligned_length: usize,
    ) -> Result<bool, (i64, String)> {
        match result {
            Ok(OfferResult::Position(_)) => {
                self.term_offset += aligned_length;
                self.replay_position += aligned_length as i64;
                if self.replay_position >= self.replay_limit {
                    self.state = State::Inactive;
                }
                Ok(true)
            }
            Ok(OfferResult::Closed) | Ok(OfferResult::NotConnected) => {
                self.state = State::Inactive;
                Ok(false)
            }
            Ok(_) => Ok(false),
            Err(e) => Err((GENERIC_ERROR, e.to_string())),
        }
    }

    fn read_recording(&mut self) -> Result<usize, (i64, String)> {
        let available = (self.stop_position - self.replay_position).max(0) as usize;
        let limit = available
            .min(self.buffer.len())
            .min(self.term_length - self.term_offset);
        if limit == 0 {
            return Ok(0);
        }
        let position = (self.term_base_segment_offset + self.term_offset) as u64;
        let file = self.file.as_ref().expect("segment open");
        self.buffer[..limit].fill(0);
        read_at(file, &mut self.buffer[..limit], position).map_err(Self::io_error)?;
        Ok(limit)
    }

    fn next_term(&mut self) -> Result<(), (i64, String)> {
        self.term_offset = 0;
        self.term_base_segment_offset += self.term_length;
        if self.term_base_segment_offset == self.segment_length {
            self.file = None;
            self.segment_file_base_position += self.segment_length as i64;
            let path = self.segment_path();
            if !path.exists() {
                return Err((GENERIC_ERROR, "recording segment not found".into()));
            }
            self.file = Some(File::open(&path).map_err(Self::io_error)?);
            self.term_base_segment_offset = 0;
        }
        Ok(())
    }
}

/// Reads as many bytes as the file holds at `offset` into `buffer` (short reads leave the
/// remainder untouched).
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    let mut read = 0;
    while read < buffer.len() {
        #[cfg(unix)]
        let n = {
            use std::os::unix::fs::FileExt;
            file.read_at(&mut buffer[read..], offset + read as u64)?
        };
        #[cfg(not(unix))]
        let n = {
            use std::os::windows::fs::FileExt;
            file.seek_read(&mut buffer[read..], offset + read as u64)?
        };
        if n == 0 {
            break;
        }
        read += n;
    }
    Ok(read)
}
