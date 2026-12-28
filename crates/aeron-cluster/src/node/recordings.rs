//! Recordings of the process's own archive: descriptors and positions through the archive
//! client and the driver's counters, contents from the segment files.

use std::path::Path;

use aeron_agrona::counters::{CountersReader, RECORD_ALLOCATED};
use aeron_archive::segment::RecordingReader;
use aeron_archive_client::AeronArchive;
use aeron_protocol::counter_types::ARCHIVE_RECORDING_POSITION_TYPE_ID;

const HEADER_LENGTH: usize = 32;
const FLAGS_OFFSET: usize = 5;
const TYPE_OFFSET: usize = 6;
const PAD_TYPE: u16 = 0;
const BEGIN_FLAG: u8 = 0x80;
const END_FLAG: u8 = 0x40;
const FRAME_ALIGNMENT: usize = 32;

/// What is needed to read a recording back.
#[derive(Debug, Clone, Copy)]
pub(super) struct Descriptor {
    pub(super) start_position: i64,
    /// -1 while the recording is active.
    pub(super) stop_position: i64,
    pub(super) term_length: usize,
    pub(super) segment_length: usize,
    pub(super) initial_term_id: i32,
    pub(super) mtu: usize,
    pub(super) session_id: i32,
}

/// Asks the archive for the descriptor of `recording_id`.
pub(super) fn describe(
    archive: &mut AeronArchive<'_>,
    recording_id: i64,
) -> Result<Descriptor, String> {
    let mut found = None;
    archive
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

fn recording_id_of(key: &[u8]) -> i64 {
    i64::from_le_bytes(key[0..8].try_into().expect("8 bytes"))
}

/// The archive's recording position counter of `recording_id`, if it is recording.
pub(super) fn find_counter(counters: &CountersReader<'_>, recording_id: i64) -> Option<i32> {
    let mut found = None;
    let _ = counters.for_each(|id, type_id, key, _| {
        if found.is_none()
            && type_id == ARCHIVE_RECORDING_POSITION_TYPE_ID
            && recording_id_of(key) == recording_id
        {
            found = Some(id);
        }
    });
    found
}

/// A recording position counter for the session `session_id`: `(counter id, recording id)`.
pub(super) fn find_counter_by_session(
    counters: &CountersReader<'_>,
    session_id: i32,
) -> Option<(i32, i64)> {
    let mut found = None;
    let _ = counters.for_each(|id, type_id, key, _| {
        if found.is_none()
            && type_id == ARCHIVE_RECORDING_POSITION_TYPE_ID
            && i32::from_le_bytes(key[8..12].try_into().expect("4 bytes")) == session_id
        {
            found = Some((id, recording_id_of(key)));
        }
    });
    found
}

/// Whether `counter_id` is still the position counter of `recording_id` (`RecordingPos.isActive`).
pub(super) fn is_active(counters: &CountersReader<'_>, counter_id: i32, recording_id: i64) -> bool {
    counters.counter_state(counter_id).ok() == Some(RECORD_ALLOCATED)
        && counters.counter_type_id(counter_id).ok() == Some(ARCHIVE_RECORDING_POSITION_TYPE_ID)
        && counters
            .counter_key(counter_id)
            .ok()
            .is_some_and(|key| recording_id_of(&key) == recording_id)
}

/// Messages of `recording_id` in `[from, to)` as `(position after, message)`, and why reading
/// stopped early, if it did.
pub(super) fn read_messages(
    archive_dir: &Path,
    recording_id: i64,
    d: &Descriptor,
    from: i64,
    to: i64,
) -> (Vec<(i64, Vec<u8>)>, Option<String>) {
    let mut out = Vec::new();
    if to <= from {
        return (out, None);
    }
    let mut reader = RecordingReader::new(
        archive_dir,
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
                let error = format!("read recording {recording_id} at {position}: {e}");
                return (out, Some(error));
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
    (out, None)
}
