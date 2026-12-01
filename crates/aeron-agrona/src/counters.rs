//! Counters with layout parity with Agrona `CountersReader` / `CountersManager` (Req 4.1-4.4).
//!
//! Two regions:
//! - **metadata**: [`METADATA_LENGTH`]-byte records: `state: i32 | type_id: i32 |
//!   free_for_reuse_deadline_ms: i64 | key: [u8; 112] | label_length: i32 | label: [u8; 380]`.
//! - **values**: [`COUNTER_LENGTH`]-byte records: `value: i64 | registration_id: i64 |
//!   owner_id: i64 | reference_id: i64 | padding`.

use crate::atomic_buffer::{AtomicBuffer, BufferError};
use crate::clock::EpochClock;
use crate::CACHE_LINE_LENGTH;

/// Default type id of a counter.
pub const DEFAULT_TYPE_ID: i32 = 0;
/// Default registration id of a counter.
pub const DEFAULT_REGISTRATION_ID: i64 = 0;
/// Default owner id of a counter.
pub const DEFAULT_OWNER_ID: i64 = 0;
/// Default reference id of a counter.
pub const DEFAULT_REFERENCE_ID: i64 = 0;
/// Null counter id.
pub const NULL_COUNTER_ID: i32 = -1;

/// Record has never been used.
pub const RECORD_UNUSED: i32 = 0;
/// Record is allocated.
pub const RECORD_ALLOCATED: i32 = 1;
/// Record was allocated and has been reclaimed.
pub const RECORD_RECLAIMED: i32 = -1;
/// Deadline meaning "not free to reuse".
pub const NOT_FREE_TO_REUSE: i64 = i64::MAX;

/// Offset of the registration id in a value record.
pub const REGISTRATION_ID_OFFSET: usize = 8;
/// Offset of the owner id in a value record.
pub const OWNER_ID_OFFSET: usize = REGISTRATION_ID_OFFSET + 8;
/// Offset of the reference id in a value record.
pub const REFERENCE_ID_OFFSET: usize = OWNER_ID_OFFSET + 8;

/// Offset of the type id in a metadata record.
pub const TYPE_ID_OFFSET: usize = 4;
/// Offset of the free-for-reuse deadline in a metadata record.
pub const FREE_FOR_REUSE_DEADLINE_OFFSET: usize = TYPE_ID_OFFSET + 4;
/// Offset of the key in a metadata record.
pub const KEY_OFFSET: usize = FREE_FOR_REUSE_DEADLINE_OFFSET + 8;
/// Offset of the label (length-prefixed) in a metadata record.
pub const LABEL_OFFSET: usize = CACHE_LINE_LENGTH * 2;
/// Length of the label including its length prefix.
pub const FULL_LABEL_LENGTH: usize = CACHE_LINE_LENGTH * 6;
/// Max label length in bytes.
pub const MAX_LABEL_LENGTH: usize = FULL_LABEL_LENGTH - 4;
/// Max key length in bytes.
pub const MAX_KEY_LENGTH: usize = (CACHE_LINE_LENGTH * 2) - (4 * 2) - 8;
/// Length of a metadata record.
pub const METADATA_LENGTH: usize = LABEL_OFFSET + FULL_LABEL_LENGTH;
/// Length of a value record.
pub const COUNTER_LENGTH: usize = CACHE_LINE_LENGTH * 2;

/// Errors raised by counters operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CountersError {
    /// No free slot is available (Req 4.4).
    #[error("unable to allocate counter, buffer is full: maxCounterId={max_counter_id}")]
    OutOfCapacity { max_counter_id: i32 },
    /// The counter id is outside the valid range.
    #[error("counter id {counter_id} out of range: 0 - maxCounterId={max_counter_id}")]
    InvalidCounterId {
        counter_id: i32,
        max_counter_id: i32,
    },
    /// The counter is not allocated.
    #[error("counter not allocated: id={0}")]
    NotAllocated(i32),
    /// The key exceeds [`MAX_KEY_LENGTH`].
    #[error("key is too long: {length}, max: {MAX_KEY_LENGTH}")]
    KeyTooLong { length: usize },
    /// Metadata buffer is too small for the values buffer.
    #[error("metadata buffer capacity {metadata} too small for values buffer capacity {values}")]
    InvalidBuffers { metadata: usize, values: usize },
    /// The underlying buffer rejected an access.
    #[error(transparent)]
    Buffer(#[from] BufferError),
}

/// Result alias for counters operations.
pub type CountersResult<T> = Result<T, CountersError>;

/// Offset of the value record for `counter_id`.
#[inline]
pub const fn counter_offset(counter_id: i32) -> usize {
    counter_id as usize * COUNTER_LENGTH
}

/// Offset of the metadata record for `counter_id`.
#[inline]
pub const fn metadata_offset(counter_id: i32) -> usize {
    counter_id as usize * METADATA_LENGTH
}

/// Read access to the counters regions (Agrona `CountersReader`).
#[derive(Debug, Clone, Copy)]
pub struct CountersReader<'a> {
    metadata: AtomicBuffer<'a>,
    values: AtomicBuffer<'a>,
    max_counter_id: i32,
}

impl<'a> CountersReader<'a> {
    /// Wraps the metadata and values regions.
    pub fn new(metadata: AtomicBuffer<'a>, values: AtomicBuffer<'a>) -> CountersResult<Self> {
        if metadata.capacity() < values.capacity() * (METADATA_LENGTH / COUNTER_LENGTH) {
            return Err(CountersError::InvalidBuffers {
                metadata: metadata.capacity(),
                values: values.capacity(),
            });
        }
        Ok(Self {
            metadata,
            values,
            max_counter_id: (values.capacity() / COUNTER_LENGTH) as i32 - 1,
        })
    }

    /// Metadata region.
    pub fn metadata_buffer(&self) -> AtomicBuffer<'a> {
        self.metadata
    }

    /// Values region.
    pub fn values_buffer(&self) -> AtomicBuffer<'a> {
        self.values
    }

    /// Highest valid counter id.
    pub fn max_counter_id(&self) -> i32 {
        self.max_counter_id
    }

    /// Validates `counter_id` is within range.
    pub fn validate_counter_id(&self, counter_id: i32) -> CountersResult<()> {
        if counter_id < 0 || counter_id > self.max_counter_id {
            return Err(CountersError::InvalidCounterId {
                counter_id,
                max_counter_id: self.max_counter_id,
            });
        }
        Ok(())
    }

    /// Value of the counter (volatile read).
    pub fn counter_value(&self, counter_id: i32) -> CountersResult<i64> {
        self.validate_counter_id(counter_id)?;
        Ok(self.values.get_i64_volatile(counter_offset(counter_id))?)
    }

    /// Registration id of the counter.
    pub fn counter_registration_id(&self, counter_id: i32) -> CountersResult<i64> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .values
            .get_i64_volatile(counter_offset(counter_id) + REGISTRATION_ID_OFFSET)?)
    }

    /// Owner id of the counter.
    pub fn counter_owner_id(&self, counter_id: i32) -> CountersResult<i64> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .values
            .get_i64(counter_offset(counter_id) + OWNER_ID_OFFSET)?)
    }

    /// Reference id of the counter.
    pub fn counter_reference_id(&self, counter_id: i32) -> CountersResult<i64> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .values
            .get_i64(counter_offset(counter_id) + REFERENCE_ID_OFFSET)?)
    }

    /// Record state (`RECORD_UNUSED`, `RECORD_ALLOCATED`, `RECORD_RECLAIMED`).
    pub fn counter_state(&self, counter_id: i32) -> CountersResult<i32> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .metadata
            .get_i32_volatile(metadata_offset(counter_id))?)
    }

    /// Type id of the counter.
    pub fn counter_type_id(&self, counter_id: i32) -> CountersResult<i32> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .metadata
            .get_i32(metadata_offset(counter_id) + TYPE_ID_OFFSET)?)
    }

    /// Free-for-reuse deadline (ms) of the counter.
    pub fn free_for_reuse_deadline(&self, counter_id: i32) -> CountersResult<i64> {
        self.validate_counter_id(counter_id)?;
        Ok(self
            .metadata
            .get_i64_volatile(metadata_offset(counter_id) + FREE_FOR_REUSE_DEADLINE_OFFSET)?)
    }

    /// Copy of the 112-byte key of the counter.
    pub fn counter_key(&self, counter_id: i32) -> CountersResult<[u8; MAX_KEY_LENGTH]> {
        self.validate_counter_id(counter_id)?;
        let mut key = [0u8; MAX_KEY_LENGTH];
        self.metadata
            .get_bytes(metadata_offset(counter_id) + KEY_OFFSET, &mut key)?;
        Ok(key)
    }

    /// Label of the counter.
    pub fn counter_label(&self, counter_id: i32) -> CountersResult<String> {
        self.validate_counter_id(counter_id)?;
        Ok(self.label_at(metadata_offset(counter_id))?)
    }

    fn label_at(&self, record_offset: usize) -> Result<String, BufferError> {
        let length = self
            .metadata
            .get_i32_volatile(record_offset + LABEL_OFFSET)?;
        let length = (length.max(0) as usize).min(MAX_LABEL_LENGTH);
        let mut bytes = vec![0u8; length];
        self.metadata
            .get_bytes(record_offset + LABEL_OFFSET + 4, &mut bytes)?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    /// Iterates allocated counters, calling `f(counter_id, type_id, key, label)`. Stops at
    /// the first unused record, like Agrona.
    pub fn for_each<F: FnMut(i32, i32, &[u8; MAX_KEY_LENGTH], &str)>(
        &self,
        mut f: F,
    ) -> CountersResult<()> {
        for counter_id in 0..=self.max_counter_id {
            let offset = metadata_offset(counter_id);
            let state = self.metadata.get_i32_volatile(offset)?;
            if state == RECORD_UNUSED {
                break;
            }
            if state == RECORD_ALLOCATED {
                let type_id = self.metadata.get_i32(offset + TYPE_ID_OFFSET)?;
                let label = self.label_at(offset)?;
                let key = self.counter_key(counter_id)?;
                f(counter_id, type_id, &key, &label);
            }
        }
        Ok(())
    }

    /// Iterates allocated counters, calling `f(value, counter_id, label)`.
    pub fn for_each_value<F: FnMut(i64, i32, &str)>(&self, mut f: F) -> CountersResult<()> {
        self.for_each(|counter_id, _, _, label| {
            let value = self
                .values
                .get_i64_volatile(counter_offset(counter_id))
                .unwrap_or_default();
            f(value, counter_id, label)
        })
    }

    /// Finds the first allocated counter with `type_id` and `registration_id`.
    pub fn find_by_type_id_and_registration_id(
        &self,
        type_id: i32,
        registration_id: i64,
    ) -> Option<i32> {
        (0..=self.max_counter_id)
            .take_while(|&id| {
                self.counter_state(id)
                    .map(|s| s != RECORD_UNUSED)
                    .unwrap_or(false)
            })
            .find(|&id| {
                self.counter_state(id).ok() == Some(RECORD_ALLOCATED)
                    && self.counter_type_id(id).ok() == Some(type_id)
                    && self.counter_registration_id(id).ok() == Some(registration_id)
            })
    }
}

/// View over a single counter value (Agrona `AtomicCounter`).
#[derive(Debug, Clone, Copy)]
pub struct AtomicCounter<'a> {
    values: AtomicBuffer<'a>,
    id: i32,
    offset: usize,
}

impl<'a> AtomicCounter<'a> {
    /// Wraps the value record of `counter_id` in `values`.
    pub fn new(values: AtomicBuffer<'a>, counter_id: i32) -> CountersResult<Self> {
        let offset = counter_offset(counter_id);
        if counter_id < 0 {
            return Err(CountersError::InvalidCounterId {
                counter_id,
                max_counter_id: (values.capacity() / COUNTER_LENGTH) as i32 - 1,
            });
        }
        values.view(offset, COUNTER_LENGTH)?;
        Ok(Self {
            values,
            id: counter_id,
            offset,
        })
    }

    /// Counter id.
    pub fn id(&self) -> i32 {
        self.id
    }

    /// Volatile read of the value.
    pub fn get(&self) -> i64 {
        self.values
            .get_i64_volatile(self.offset)
            .expect("counter in range")
    }

    /// Plain read of the value.
    pub fn get_weak(&self) -> i64 {
        self.values.get_i64(self.offset).expect("counter in range")
    }

    /// Ordered (release) write of the value.
    pub fn set_ordered(&self, value: i64) {
        self.values
            .put_i64_ordered(self.offset, value)
            .expect("counter in range")
    }

    /// Plain write of the value.
    pub fn set_weak(&self, value: i64) {
        self.values
            .put_i64(self.offset, value)
            .expect("counter in range")
    }

    /// Atomic increment; returns the previous value.
    pub fn increment(&self) -> i64 {
        self.get_and_add(1)
    }

    /// Single-writer increment published with release semantics; returns the previous value.
    pub fn increment_ordered(&self) -> i64 {
        let current = self.get_weak();
        self.set_ordered(current + 1);
        current
    }

    /// Atomic add; returns the previous value.
    pub fn get_and_add(&self, delta: i64) -> i64 {
        self.values
            .get_and_add_i64(self.offset, delta)
            .expect("counter in range")
    }

    /// Single-writer: sets `value` if it is greater than the current value. Returns `true`
    /// when updated.
    pub fn propose_max_ordered(&self, value: i64) -> bool {
        if self.get_weak() < value {
            self.set_ordered(value);
            return true;
        }
        false
    }
}

/// Allocates and frees counters (Agrona `CountersManager`). Not thread-safe: counters are
/// centrally managed by one agent.
#[derive(Debug)]
pub struct CountersManager<'a, C: EpochClock> {
    reader: CountersReader<'a>,
    free_to_reuse_timeout_ms: i64,
    high_water_mark_id: i32,
    free_list: Vec<i32>,
    clock: C,
}

impl<'a, C: EpochClock> CountersManager<'a, C> {
    /// Creates a manager over the metadata and values regions.
    pub fn new(
        metadata: AtomicBuffer<'a>,
        values: AtomicBuffer<'a>,
        clock: C,
        free_to_reuse_timeout_ms: i64,
    ) -> CountersResult<Self> {
        if !(values.as_ptr() as usize).is_multiple_of(8) {
            return Err(BufferError::Misaligned {
                index: 0,
                alignment: 8,
            }
            .into());
        }
        Ok(Self {
            reader: CountersReader::new(metadata, values)?,
            free_to_reuse_timeout_ms,
            high_water_mark_id: -1,
            free_list: Vec::new(),
            clock,
        })
    }

    /// Read access to the counters.
    pub fn reader(&self) -> &CountersReader<'a> {
        &self.reader
    }

    /// Capacity as a count of counters.
    pub fn capacity(&self) -> usize {
        (self.reader.max_counter_id + 1) as usize
    }

    /// Number of counters that can currently be allocated.
    pub fn available(&self) -> usize {
        let now = self.clock.time();
        let reusable = self
            .free_list
            .iter()
            .filter(|&&id| now >= self.deadline(id))
            .count();
        (self.capacity() as i64 - self.high_water_mark_id as i64 - 1) as usize + reusable
    }

    fn deadline(&self, counter_id: i32) -> i64 {
        self.reader
            .metadata
            .get_i64(metadata_offset(counter_id) + FREE_FOR_REUSE_DEADLINE_OFFSET)
            .unwrap_or(NOT_FREE_TO_REUSE)
    }

    /// Allocates a counter with `label` and `type_id` and an empty key. Returns the id.
    pub fn allocate(&mut self, label: &str, type_id: i32) -> CountersResult<i32> {
        self.allocate_with_key(type_id, &[], label)
    }

    /// Allocates a counter with `type_id`, `key` (at most [`MAX_KEY_LENGTH`] bytes) and
    /// `label` (truncated to [`MAX_LABEL_LENGTH`], ASCII). Writes the metadata with state
    /// `RECORD_ALLOCATED` (Req 4.2) and returns the id.
    pub fn allocate_with_key(
        &mut self,
        type_id: i32,
        key: &[u8],
        label: &str,
    ) -> CountersResult<i32> {
        if key.len() > MAX_KEY_LENGTH {
            return Err(CountersError::KeyTooLong { length: key.len() });
        }
        let counter_id = self.next_counter_id()?;
        let record_offset = metadata_offset(counter_id);
        let metadata = self.reader.metadata;
        let result: Result<(), BufferError> = (|| {
            metadata.put_i32(record_offset + TYPE_ID_OFFSET, type_id)?;
            metadata.set_memory(record_offset + KEY_OFFSET, MAX_KEY_LENGTH, 0)?;
            metadata.put_bytes(record_offset + KEY_OFFSET, key)?;
            self.put_label(record_offset, label)?;
            metadata.put_i64(
                record_offset + FREE_FOR_REUSE_DEADLINE_OFFSET,
                NOT_FREE_TO_REUSE,
            )?;
            metadata.put_i32_ordered(record_offset, RECORD_ALLOCATED)
        })();
        if let Err(e) = result {
            self.free_list.push(counter_id);
            return Err(e.into());
        }
        Ok(counter_id)
    }

    /// Allocates a counter and wraps it as an [`AtomicCounter`].
    pub fn new_counter(&mut self, label: &str, type_id: i32) -> CountersResult<AtomicCounter<'a>> {
        let id = self.allocate(label, type_id)?;
        AtomicCounter::new(self.reader.values, id)
    }

    /// Frees a counter: sets `RECORD_RECLAIMED`, clears the key and sets the reuse deadline
    /// (Req 4.3).
    pub fn free(&mut self, counter_id: i32) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        let offset = metadata_offset(counter_id);
        let metadata = self.reader.metadata;
        if metadata.get_i32_volatile(offset)? != RECORD_ALLOCATED {
            return Err(CountersError::NotAllocated(counter_id));
        }
        metadata.put_i32_ordered(offset, RECORD_RECLAIMED)?;
        metadata.set_memory(offset + KEY_OFFSET, MAX_KEY_LENGTH, 0)?;
        metadata.put_i64(
            offset + FREE_FOR_REUSE_DEADLINE_OFFSET,
            self.clock
                .time()
                .saturating_add(self.free_to_reuse_timeout_ms),
        )?;
        self.free_list.push(counter_id);
        Ok(())
    }

    /// Sets the counter value with release semantics.
    pub fn set_counter_value(&self, counter_id: i32, value: i64) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        Ok(self
            .reader
            .values
            .put_i64_ordered(counter_offset(counter_id), value)?)
    }

    /// Sets the counter registration id with release semantics.
    pub fn set_counter_registration_id(
        &self,
        counter_id: i32,
        registration_id: i64,
    ) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        Ok(self.reader.values.put_i64_ordered(
            counter_offset(counter_id) + REGISTRATION_ID_OFFSET,
            registration_id,
        )?)
    }

    /// Sets the counter owner id.
    pub fn set_counter_owner_id(&self, counter_id: i32, owner_id: i64) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        Ok(self
            .reader
            .values
            .put_i64(counter_offset(counter_id) + OWNER_ID_OFFSET, owner_id)?)
    }

    /// Sets the counter reference id.
    pub fn set_counter_reference_id(
        &self,
        counter_id: i32,
        reference_id: i64,
    ) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        Ok(self.reader.values.put_i64(
            counter_offset(counter_id) + REFERENCE_ID_OFFSET,
            reference_id,
        )?)
    }

    /// Replaces the counter label.
    pub fn set_counter_label(&self, counter_id: i32, label: &str) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        Ok(self.put_label(metadata_offset(counter_id), label)?)
    }

    /// Appends `suffix` to the counter label (truncated at [`MAX_LABEL_LENGTH`]).
    pub fn append_to_label(&self, counter_id: i32, suffix: &str) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        let record_offset = metadata_offset(counter_id);
        let metadata = self.reader.metadata;
        let stored = metadata.get_i32_volatile(record_offset + LABEL_OFFSET)?;
        let existing = (stored.max(0) as usize).min(MAX_LABEL_LENGTH);
        let bytes = ascii_bytes(suffix, MAX_LABEL_LENGTH - existing);
        metadata.put_bytes(record_offset + LABEL_OFFSET + 4 + existing, &bytes)?;
        metadata.put_i32_ordered(
            record_offset + LABEL_OFFSET,
            (existing + bytes.len()) as i32,
        )?;
        Ok(())
    }

    /// Replaces the counter key.
    pub fn set_counter_key(&self, counter_id: i32, key: &[u8]) -> CountersResult<()> {
        self.reader.validate_counter_id(counter_id)?;
        if key.len() > MAX_KEY_LENGTH {
            return Err(CountersError::KeyTooLong { length: key.len() });
        }
        Ok(self
            .reader
            .metadata
            .put_bytes(metadata_offset(counter_id) + KEY_OFFSET, key)?)
    }

    fn put_label(&self, record_offset: usize, label: &str) -> Result<(), BufferError> {
        let bytes = ascii_bytes(label, MAX_LABEL_LENGTH);
        self.reader
            .metadata
            .put_bytes(record_offset + LABEL_OFFSET + 4, &bytes)?;
        self.reader
            .metadata
            .put_i32_ordered(record_offset + LABEL_OFFSET, bytes.len() as i32)
    }

    fn next_counter_id(&mut self) -> CountersResult<i32> {
        let now = self.clock.time();
        if let Some(pos) = self
            .free_list
            .iter()
            .position(|&id| now >= self.deadline(id))
        {
            let counter_id = self.free_list.remove(pos);
            let offset = counter_offset(counter_id);
            let values = self.reader.values;
            values.put_i64_ordered(offset + REGISTRATION_ID_OFFSET, DEFAULT_REGISTRATION_ID)?;
            values.put_i64(offset + OWNER_ID_OFFSET, DEFAULT_OWNER_ID)?;
            values.put_i64(offset + REFERENCE_ID_OFFSET, DEFAULT_REFERENCE_ID)?;
            values.put_i64_ordered(offset, 0)?;
            return Ok(counter_id);
        }

        if self.high_water_mark_id + 1 > self.reader.max_counter_id {
            return Err(CountersError::OutOfCapacity {
                max_counter_id: self.reader.max_counter_id,
            });
        }
        self.high_water_mark_id += 1;
        Ok(self.high_water_mark_id)
    }
}

/// Encodes `s` as ASCII (non-ASCII chars become `?`, like Agrona's
/// `putStringWithoutLengthAscii`), truncated to `max` bytes.
fn ascii_bytes(s: &str, max: usize) -> Vec<u8> {
    s.chars()
        .take(max)
        .map(|c| if c.is_ascii() { c as u8 } else { b'?' })
        .collect()
}
