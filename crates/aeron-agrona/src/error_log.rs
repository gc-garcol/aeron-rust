//! Distinct error log with layout parity with Agrona `DistinctErrorLog` / `ErrorLogReader`
//! (Req 4.6).
//!
//! Record layout (8-byte aligned):
//! `length: i32 | observation_count: i32 | last_observation_ms: i64 |
//!  first_observation_ms: i64 | encoded_error: [u8]` (UTF-8).
//!
//! Distinct errors are identified by their encoded text (message plus source chain), the Rust
//! analogue of Agrona's "same type, message and stack trace" rule. Repeated observations only
//! bump the count and the last-observation timestamp.

use std::fmt::Write as _;
use std::sync::Mutex;

use crate::align;
use crate::atomic_buffer::{AtomicBuffer, BufferError};
use crate::clock::EpochClock;

/// Offset of the record length.
pub const LENGTH_OFFSET: usize = 0;
/// Offset of the observation count.
pub const OBSERVATION_COUNT_OFFSET: usize = 4;
/// Offset of the last observation timestamp (ms).
pub const LAST_OBSERVATION_TIMESTAMP_OFFSET: usize = OBSERVATION_COUNT_OFFSET + 4;
/// Offset of the first observation timestamp (ms).
pub const FIRST_OBSERVATION_TIMESTAMP_OFFSET: usize = LAST_OBSERVATION_TIMESTAMP_OFFSET + 8;
/// Offset of the encoded error text.
pub const ENCODED_ERROR_OFFSET: usize = FIRST_OBSERVATION_TIMESTAMP_OFFSET + 8;
/// Alignment of records.
pub const RECORD_ALIGNMENT: usize = 8;

#[derive(Debug, Default)]
struct Observations {
    /// Most recent first, like Agrona's prepend.
    entries: Vec<(String, usize)>,
    next_offset: usize,
}

/// Thread-safe distinct error log over an [`AtomicBuffer`] (typically the CnC error region).
#[derive(Debug)]
pub struct DistinctErrorLog<'a, C: EpochClock> {
    buffer: AtomicBuffer<'a>,
    clock: C,
    observations: Mutex<Observations>,
}

impl<'a, C: EpochClock> DistinctErrorLog<'a, C> {
    /// Creates a log over `buffer` (must be 8-byte aligned).
    pub fn new(buffer: AtomicBuffer<'a>, clock: C) -> Result<Self, BufferError> {
        if !(buffer.as_ptr() as usize).is_multiple_of(RECORD_ALIGNMENT) {
            return Err(BufferError::Misaligned {
                index: 0,
                alignment: RECORD_ALIGNMENT,
            });
        }
        Ok(Self {
            buffer,
            clock,
            observations: Mutex::new(Observations::default()),
        })
    }

    /// Underlying buffer.
    pub fn buffer(&self) -> AtomicBuffer<'a> {
        self.buffer
    }

    /// Records an error and its source chain. Returns `false` if the log is out of space.
    pub fn record(&self, error: &(dyn std::error::Error + '_)) -> bool {
        self.record_message(&encode_error(error))
    }

    /// Records a pre-encoded error description. Returns `false` if the log is out of space.
    pub fn record_message(&self, encoded: &str) -> bool {
        let timestamp_ms = self.clock.time();
        let offset = {
            let mut observations = self.observations.lock().unwrap_or_else(|e| e.into_inner());
            match observations
                .entries
                .iter()
                .find(|(text, _)| text == encoded)
            {
                Some(&(_, offset)) => offset,
                None => match self.new_observation(&mut observations, timestamp_ms, encoded) {
                    Some(offset) => offset,
                    None => return false,
                },
            }
        };

        // Offsets come from `new_observation`, which only hands out aligned in-bounds records.
        let _ = self
            .buffer
            .get_and_add_i32(offset + OBSERVATION_COUNT_OFFSET, 1);
        let _ = self
            .buffer
            .put_i64_ordered(offset + LAST_OBSERVATION_TIMESTAMP_OFFSET, timestamp_ms);
        true
    }

    fn new_observation(
        &self,
        observations: &mut Observations,
        timestamp_ms: i64,
        encoded: &str,
    ) -> Option<usize> {
        let offset = observations.next_offset;
        let capacity = self.buffer.capacity();
        let remaining = capacity.checked_sub(ENCODED_ERROR_OFFSET + offset)?;
        if remaining == 0 || encoded.len() > remaining {
            return None;
        }

        let length = ENCODED_ERROR_OFFSET + encoded.len();
        self.buffer
            .put_bytes(offset + ENCODED_ERROR_OFFSET, encoded.as_bytes())
            .ok()?;
        self.buffer
            .put_i64(offset + FIRST_OBSERVATION_TIMESTAMP_OFFSET, timestamp_ms)
            .ok()?;
        observations.next_offset = align(offset + length, RECORD_ALIGNMENT);
        observations.entries.insert(0, (encoded.to_owned(), offset));
        self.buffer
            .put_i32_ordered(offset + LENGTH_OFFSET, length as i32)
            .ok()?;
        Some(offset)
    }
}

/// Encodes an error and its `source()` chain, Java-`printStackTrace` style.
pub fn encode_error(error: &(dyn std::error::Error + '_)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let _ = write!(text, "\nCaused by: {cause}");
        source = cause.source();
    }
    text
}

/// One observation read back from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorObservation {
    /// Number of times the error was observed.
    pub observation_count: i32,
    /// First observation timestamp (ms).
    pub first_observation_timestamp: i64,
    /// Last observation timestamp (ms).
    pub last_observation_timestamp: i64,
    /// Encoded error text.
    pub encoded_error: String,
}

/// Reader for a [`DistinctErrorLog`] (Agrona `ErrorLogReader`).
pub struct ErrorLogReader;

impl ErrorLogReader {
    /// Returns `true` if the log contains at least one error.
    pub fn has_errors(buffer: &AtomicBuffer<'_>) -> bool {
        buffer.capacity() >= 4 && buffer.get_i32_volatile(LENGTH_OFFSET).unwrap_or(0) > 0
    }

    /// Reads all errors observed at or after `since_timestamp`, calling `consumer` for each.
    /// Returns the number of entries read.
    pub fn read<F: FnMut(ErrorObservation)>(
        buffer: &AtomicBuffer<'_>,
        since_timestamp: i64,
        mut consumer: F,
    ) -> usize {
        let capacity = buffer.capacity();
        let mut entries = 0;
        let mut offset = 0;

        while capacity >= ENCODED_ERROR_OFFSET && offset <= capacity - ENCODED_ERROR_OFFSET {
            let length = buffer.get_i32_volatile(offset + LENGTH_OFFSET).unwrap_or(0);
            if length <= 0 {
                break;
            }
            let length = (length as usize).min(capacity - offset);
            if length < ENCODED_ERROR_OFFSET {
                break;
            }

            let last = buffer
                .get_i64_volatile(offset + LAST_OBSERVATION_TIMESTAMP_OFFSET)
                .unwrap_or(0);
            if last >= since_timestamp {
                entries += 1;
                let mut bytes = vec![0u8; length - ENCODED_ERROR_OFFSET];
                let _ = buffer.get_bytes(offset + ENCODED_ERROR_OFFSET, &mut bytes);
                consumer(ErrorObservation {
                    observation_count: buffer
                        .get_i32(offset + OBSERVATION_COUNT_OFFSET)
                        .unwrap_or(0),
                    first_observation_timestamp: buffer
                        .get_i64(offset + FIRST_OBSERVATION_TIMESTAMP_OFFSET)
                        .unwrap_or(0),
                    last_observation_timestamp: last,
                    encoded_error: String::from_utf8_lossy(&bytes).into_owned(),
                });
            }
            offset += align(length, RECORD_ALIGNMENT);
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AlignedBuffer, CachedClock};

    #[derive(Debug, thiserror::Error)]
    #[error("outer failure")]
    struct Outer(#[source] std::io::Error);

    #[test]
    fn layout_offsets_match_agrona() {
        assert_eq!(
            (
                LENGTH_OFFSET,
                OBSERVATION_COUNT_OFFSET,
                LAST_OBSERVATION_TIMESTAMP_OFFSET,
                FIRST_OBSERVATION_TIMESTAMP_OFFSET,
                ENCODED_ERROR_OFFSET
            ),
            (0, 4, 8, 16, 24)
        );
    }

    #[test]
    fn records_distinct_errors_and_counts_duplicates() {
        let backing = AlignedBuffer::new(4096);
        let clock = CachedClock::new();
        let log = DistinctErrorLog::new(backing.buffer(), &clock).unwrap();
        assert!(!ErrorLogReader::has_errors(&backing.buffer()));

        clock.update(10);
        let err = Outer(std::io::Error::other("disk on fire"));
        assert!(log.record(&err));
        clock.update(20);
        assert!(log.record(&err));
        clock.update(30);
        assert!(log.record_message("another"));

        let buf = backing.buffer();
        assert!(ErrorLogReader::has_errors(&buf));
        let expected_text = "outer failure\nCaused by: disk on fire";
        assert_eq!(
            buf.get_i32(0).unwrap() as usize,
            ENCODED_ERROR_OFFSET + expected_text.len()
        );
        assert_eq!(buf.get_i32(OBSERVATION_COUNT_OFFSET).unwrap(), 2);

        let mut seen = Vec::new();
        assert_eq!(ErrorLogReader::read(&buf, 0, |o| seen.push(o)), 2);
        assert_eq!(
            seen[0],
            ErrorObservation {
                observation_count: 2,
                first_observation_timestamp: 10,
                last_observation_timestamp: 20,
                encoded_error: expected_text.into()
            }
        );
        assert_eq!(seen[1].encoded_error, "another");
        assert_eq!(seen[1].observation_count, 1);
        assert_eq!(ErrorLogReader::read(&buf, 25, |_| {}), 1);
    }

    #[test]
    fn returns_false_when_out_of_space() {
        let backing = AlignedBuffer::new(64);
        let log = DistinctErrorLog::new(backing.buffer(), CachedClock::new()).unwrap();
        assert!(log.record_message("short"));
        assert!(!log.record_message(&"x".repeat(64)));
        // Duplicates of an existing entry still count even when full.
        assert!(log.record_message("short"));
    }
}
