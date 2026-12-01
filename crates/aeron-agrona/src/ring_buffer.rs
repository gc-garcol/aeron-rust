//! Ring buffers with byte-for-byte layout parity with Agrona `ManyToOneRingBuffer` and
//! `OneToOneRingBuffer` (Req 3.1, 3.5).
//!
//! Layout: a power-of-two data region followed by a [`descriptor::TRAILER_LENGTH`] trailer.
//! Each record is `length: i32 | type: i32 | payload`, aligned to [`record::ALIGNMENT`].
//! A negative length marks a record whose space is claimed but not yet committed.

use crate::atomic_buffer::{AtomicBuffer, BufferError};
use crate::{align, ControlledAction, CACHE_LINE_LENGTH};

/// Trailer layout (`RingBufferDescriptor`).
pub mod descriptor {
    use super::CACHE_LINE_LENGTH;

    /// Offset within the trailer of the producer tail position.
    pub const TAIL_POSITION_OFFSET: usize = CACHE_LINE_LENGTH * 2;
    /// Offset within the trailer of the cached consumer head position.
    pub const HEAD_CACHE_POSITION_OFFSET: usize = CACHE_LINE_LENGTH * 4;
    /// Offset within the trailer of the consumer head position.
    pub const HEAD_POSITION_OFFSET: usize = CACHE_LINE_LENGTH * 6;
    /// Offset within the trailer of the correlation id counter.
    pub const CORRELATION_COUNTER_OFFSET: usize = CACHE_LINE_LENGTH * 8;
    /// Offset within the trailer of the consumer heartbeat timestamp.
    pub const CONSUMER_HEARTBEAT_OFFSET: usize = CACHE_LINE_LENGTH * 10;
    /// Total trailer length.
    pub const TRAILER_LENGTH: usize = CACHE_LINE_LENGTH * 12;
}

/// Record layout (`RecordDescriptor`).
pub mod record {
    /// Length of the record header (`length` + `type`).
    pub const HEADER_LENGTH: usize = 8;
    /// Alignment of every record.
    pub const ALIGNMENT: usize = HEADER_LENGTH;
    /// Message type id used for padding records.
    pub const PADDING_MSG_TYPE_ID: i32 = -1;

    /// Offset of the length field for a record at `record_index`.
    #[inline]
    pub const fn length_offset(record_index: usize) -> usize {
        record_index
    }

    /// Offset of the type field for a record at `record_index`.
    #[inline]
    pub const fn type_offset(record_index: usize) -> usize {
        record_index + 4
    }

    /// Offset of the encoded message for a record at `record_index`.
    #[inline]
    pub const fn encoded_msg_offset(record_index: usize) -> usize {
        record_index + HEADER_LENGTH
    }
}

use record::{
    encoded_msg_offset, length_offset, type_offset, ALIGNMENT, HEADER_LENGTH, PADDING_MSG_TYPE_ID,
};

/// Errors raised by ring buffer construction and writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RingBufferError {
    /// Capacity (excluding trailer) is not a power of two or is below the minimum.
    #[error(
        "capacity must be a positive power of 2 + TRAILER_LENGTH (>= {min}): capacity={capacity}"
    )]
    InvalidCapacity { capacity: usize, min: usize },
    /// The message type id must be >= 1.
    #[error("message type id must be greater than zero, msgTypeId={0}")]
    InvalidTypeId(i32),
    /// The message exceeds the max message length (Req 3.3).
    #[error("encoded message exceeds maxMsgLength={max}, length={length}")]
    MessageTooLong { length: usize, max: usize },
    /// A claimed index does not refer to a valid record.
    #[error("invalid message index {0}")]
    InvalidIndex(usize),
    /// The claimed space was already committed or aborted.
    #[error("claimed space previously {0}")]
    AlreadyReleased(&'static str),
    /// The underlying buffer rejected an access.
    #[error(transparent)]
    Buffer(#[from] BufferError),
}

/// Result alias for ring buffer operations.
pub type RingBufferResult<T> = Result<T, RingBufferError>;

/// Common ring buffer operations (Agrona `RingBuffer` interface).
pub trait RingBuffer<'a> {
    /// Capacity of the data region in bytes.
    fn capacity(&self) -> usize;
    /// Maximum message payload length accepted by `write`.
    fn max_msg_length(&self) -> usize;
    /// Underlying buffer including the trailer.
    fn buffer(&self) -> AtomicBuffer<'a>;
    /// Writes a message; `Ok(false)` when there is insufficient capacity (Req 3.4).
    fn write(&self, msg_type_id: i32, src: &[u8]) -> RingBufferResult<bool>;
    /// Claims space for a message of `length` bytes. Returns the payload index to write
    /// into, or `None` when there is insufficient capacity. Must be followed by
    /// [`RingBuffer::commit`] or [`RingBuffer::abort`].
    fn try_claim(&self, msg_type_id: i32, length: usize) -> RingBufferResult<Option<usize>>;
    /// Commits a message previously claimed with `try_claim`.
    fn commit(&self, index: usize) -> RingBufferResult<()>;
    /// Aborts a message previously claimed with `try_claim`, turning it into padding.
    fn abort(&self, index: usize) -> RingBufferResult<()>;
    /// Reads up to `limit` messages, invoking `handler(msg_type_id, payload)` for each.
    fn read<F: FnMut(i32, &[u8])>(&self, handler: F, limit: usize) -> usize;
    /// Reads up to `limit` messages with flow control via [`ControlledAction`].
    fn controlled_read<F: FnMut(i32, &[u8]) -> ControlledAction>(
        &self,
        handler: F,
        limit: usize,
    ) -> usize;
    /// Returns the next value of the correlation id counter.
    fn next_correlation_id(&self) -> i64;
    /// Sets the consumer heartbeat time.
    fn set_consumer_heartbeat_time(&self, time: i64);
    /// Gets the consumer heartbeat time.
    fn consumer_heartbeat_time(&self) -> i64;
    /// Producer (tail) position.
    fn producer_position(&self) -> i64;
    /// Consumer (head) position.
    fn consumer_position(&self) -> i64;
    /// Number of bytes currently occupied.
    fn size(&self) -> usize;
    /// Unblocks a producer that died mid-write, if any. Returns `true` when unblocked.
    fn unblock(&self) -> bool;
}

/// Shared state and algorithms for both ring buffer flavours.
#[derive(Debug, Clone, Copy)]
struct Core<'a> {
    buffer: AtomicBuffer<'a>,
    capacity: usize,
    max_msg_length: usize,
    tail_position_index: usize,
    head_cache_position_index: usize,
    head_position_index: usize,
    correlation_counter_index: usize,
    consumer_heartbeat_index: usize,
}

impl<'a> Core<'a> {
    fn new(buffer: AtomicBuffer<'a>, min_capacity: usize) -> RingBufferResult<Self> {
        let total = buffer.capacity();
        let capacity = total.saturating_sub(descriptor::TRAILER_LENGTH);
        if total < descriptor::TRAILER_LENGTH
            || capacity < min_capacity
            || !capacity.is_power_of_two()
        {
            return Err(RingBufferError::InvalidCapacity {
                capacity,
                min: min_capacity,
            });
        }
        if !(buffer.as_ptr() as usize).is_multiple_of(8) {
            return Err(BufferError::Misaligned {
                index: 0,
                alignment: 8,
            }
            .into());
        }
        let max_msg_length = if capacity == min_capacity {
            0
        } else {
            HEADER_LENGTH.max(capacity >> 3)
        };
        Ok(Self {
            buffer,
            capacity,
            max_msg_length,
            tail_position_index: capacity + descriptor::TAIL_POSITION_OFFSET,
            head_cache_position_index: capacity + descriptor::HEAD_CACHE_POSITION_OFFSET,
            head_position_index: capacity + descriptor::HEAD_POSITION_OFFSET,
            correlation_counter_index: capacity + descriptor::CORRELATION_COUNTER_OFFSET,
            consumer_heartbeat_index: capacity + descriptor::CONSUMER_HEARTBEAT_OFFSET,
        })
    }

    #[inline]
    fn check_type_id(msg_type_id: i32) -> RingBufferResult<()> {
        if msg_type_id < 1 {
            return Err(RingBufferError::InvalidTypeId(msg_type_id));
        }
        Ok(())
    }

    #[inline]
    fn check_msg_length(&self, length: usize) -> RingBufferResult<()> {
        if length > self.max_msg_length {
            return Err(RingBufferError::MessageTooLong {
                length,
                max: self.max_msg_length,
            });
        }
        Ok(())
    }

    // Trailer and record header accesses below are always in bounds and aligned: the
    // trailer indices are fixed 8-byte aligned offsets past the data region validated at
    // construction, and record indices are 8-byte aligned and < capacity. Errors are
    // therefore impossible and are mapped to panics with `expect` for clarity.

    #[inline]
    fn get_long_volatile(&self, index: usize) -> i64 {
        self.buffer
            .get_i64_volatile(index)
            .expect("ring buffer trailer access")
    }

    #[inline]
    fn get_long(&self, index: usize) -> i64 {
        self.buffer
            .get_i64(index)
            .expect("ring buffer trailer access")
    }

    #[inline]
    fn put_long_ordered(&self, index: usize, value: i64) {
        self.buffer
            .put_i64_ordered(index, value)
            .expect("ring buffer trailer access")
    }

    #[inline]
    fn put_long(&self, index: usize, value: i64) {
        self.buffer
            .put_i64(index, value)
            .expect("ring buffer record access")
    }

    #[inline]
    fn get_int_volatile(&self, index: usize) -> i32 {
        self.buffer
            .get_i32_volatile(index)
            .expect("ring buffer record access")
    }

    #[inline]
    fn get_int(&self, index: usize) -> i32 {
        self.buffer
            .get_i32(index)
            .expect("ring buffer record access")
    }

    #[inline]
    fn put_int_ordered(&self, index: usize, value: i32) {
        self.buffer
            .put_i32_ordered(index, value)
            .expect("ring buffer record access")
    }

    #[inline]
    fn put_int(&self, index: usize, value: i32) {
        self.buffer
            .put_i32(index, value)
            .expect("ring buffer record access")
    }

    /// Writes the padding record header at `index` covering `padding` bytes.
    fn write_padding(&self, index: usize, padding: usize) {
        self.put_int_ordered(length_offset(index), -(padding as i32));
        std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
        self.put_int(type_offset(index), PADDING_MSG_TYPE_ID);
        self.put_int_ordered(length_offset(index), padding as i32);
    }

    fn write_claimed(
        &self,
        record_index: usize,
        msg_type_id: i32,
        src: &[u8],
    ) -> RingBufferResult<()> {
        let record_length = (src.len() + HEADER_LENGTH) as i32;
        self.put_int_ordered(length_offset(record_index), -record_length);
        std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
        self.buffer
            .put_bytes(encoded_msg_offset(record_index), src)?;
        self.put_int(type_offset(record_index), msg_type_id);
        self.put_int_ordered(length_offset(record_index), record_length);
        Ok(())
    }

    fn mark_claimed(&self, record_index: usize, msg_type_id: i32, length: usize) -> usize {
        let record_length = (length + HEADER_LENGTH) as i32;
        self.put_int_ordered(length_offset(record_index), -record_length);
        std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
        self.put_int(type_offset(record_index), msg_type_id);
        encoded_msg_offset(record_index)
    }

    fn compute_record_index(&self, index: usize) -> RingBufferResult<usize> {
        match index.checked_sub(HEADER_LENGTH) {
            Some(record_index) if record_index <= self.capacity - HEADER_LENGTH => Ok(record_index),
            _ => Err(RingBufferError::InvalidIndex(index)),
        }
    }

    fn verify_claimed_space_not_released(&self, record_index: usize) -> RingBufferResult<i32> {
        let record_length = self.get_int(length_offset(record_index));
        if record_length < 0 {
            return Ok(record_length);
        }
        Err(RingBufferError::AlreadyReleased(
            if self.get_int(type_offset(record_index)) == PADDING_MSG_TYPE_ID {
                "aborted"
            } else {
                "committed"
            },
        ))
    }

    fn commit(&self, index: usize) -> RingBufferResult<()> {
        let record_index = self.compute_record_index(index)?;
        let record_length = self.verify_claimed_space_not_released(record_index)?;
        self.put_int_ordered(length_offset(record_index), -record_length);
        Ok(())
    }

    fn abort(&self, index: usize) -> RingBufferResult<()> {
        let record_index = self.compute_record_index(index)?;
        let record_length = self.verify_claimed_space_not_released(record_index)?;
        self.put_int(type_offset(record_index), PADDING_MSG_TYPE_ID);
        self.put_int_ordered(length_offset(record_index), -record_length);
        Ok(())
    }

    /// Borrow the payload of a committed record.
    #[inline]
    fn payload(&self, record_index: usize, record_length: usize) -> &'a [u8] {
        // SAFETY: the record has been committed (positive length read with acquire), so its
        // payload is fully written and producers will not touch it again until the consumer
        // advances the head past it, which only happens after the handler returns.
        unsafe {
            self.buffer
                .slice(
                    encoded_msg_offset(record_index),
                    record_length - HEADER_LENGTH,
                )
                .expect("record within ring buffer")
        }
    }

    fn release(&self, head: i64, head_index: usize, bytes_read: usize, zero: bool) {
        if bytes_read > 0 {
            if zero {
                self.buffer
                    .set_memory(head_index, bytes_read, 0)
                    .expect("read block within ring buffer");
            }
            self.put_long_ordered(self.head_position_index, head + bytes_read as i64);
        }
    }

    fn read<F: FnMut(i32, &[u8])>(&self, mut handler: F, limit: usize, zero: bool) -> usize {
        let head = self.get_long(self.head_position_index);
        let head_index = (head as usize) & (self.capacity - 1);
        let max_block_length = self.capacity - head_index;
        let mut bytes_read = 0;
        let mut messages_read = 0;

        while bytes_read < max_block_length && messages_read < limit {
            let record_index = head_index + bytes_read;
            let record_length = self.get_int_volatile(length_offset(record_index));
            if record_length <= 0 {
                break;
            }
            let record_length = record_length as usize;
            bytes_read += align(record_length, ALIGNMENT);

            let msg_type_id = self.get_int(type_offset(record_index));
            if msg_type_id == PADDING_MSG_TYPE_ID {
                continue;
            }
            handler(msg_type_id, self.payload(record_index, record_length));
            messages_read += 1;
        }

        self.release(head, head_index, bytes_read, zero);
        messages_read
    }

    fn controlled_read<F: FnMut(i32, &[u8]) -> ControlledAction>(
        &self,
        mut handler: F,
        limit: usize,
        zero: bool,
    ) -> usize {
        let mut head = self.get_long(self.head_position_index);
        let mut head_index = (head as usize) & (self.capacity - 1);
        let max_block_length = self.capacity - head_index;
        let mut bytes_read = 0;
        let mut total_read = 0;
        let mut messages_read = 0;

        while total_read + bytes_read < max_block_length && messages_read < limit {
            let record_index = head_index + bytes_read;
            let record_length = self.get_int_volatile(length_offset(record_index));
            if record_length <= 0 {
                break;
            }
            let record_length = record_length as usize;
            let aligned_length = align(record_length, ALIGNMENT);
            bytes_read += aligned_length;

            let msg_type_id = self.get_int(type_offset(record_index));
            if msg_type_id == PADDING_MSG_TYPE_ID {
                continue;
            }

            match handler(msg_type_id, self.payload(record_index, record_length)) {
                ControlledAction::Abort => {
                    bytes_read -= aligned_length;
                    break;
                }
                ControlledAction::Break => {
                    messages_read += 1;
                    break;
                }
                ControlledAction::Commit => {
                    messages_read += 1;
                    self.release(head, head_index, bytes_read, zero);
                    head_index += bytes_read;
                    head += bytes_read as i64;
                    total_read += bytes_read;
                    bytes_read = 0;
                }
                ControlledAction::Continue => messages_read += 1,
            }
        }

        self.release(head, head_index, bytes_read, zero);
        messages_read
    }

    fn size(&self) -> usize {
        let mut head_after = self.get_long_volatile(self.head_position_index);
        let tail = loop {
            let head_before = head_after;
            let tail = self.get_long_volatile(self.tail_position_index);
            head_after = self.get_long_volatile(self.head_position_index);
            if head_after == head_before {
                break tail;
            }
        };
        let size = tail - head_after;
        if size < 0 {
            0
        } else {
            (size as usize).min(self.capacity)
        }
    }
}

macro_rules! delegate_common {
    () => {
        fn capacity(&self) -> usize {
            self.core.capacity
        }

        fn max_msg_length(&self) -> usize {
            self.core.max_msg_length
        }

        fn buffer(&self) -> AtomicBuffer<'a> {
            self.core.buffer
        }

        fn commit(&self, index: usize) -> RingBufferResult<()> {
            self.core.commit(index)
        }

        fn abort(&self, index: usize) -> RingBufferResult<()> {
            self.core.abort(index)
        }

        fn next_correlation_id(&self) -> i64 {
            self.core
                .buffer
                .get_and_add_i64(self.core.correlation_counter_index, 1)
                .expect("ring buffer trailer access")
        }

        fn set_consumer_heartbeat_time(&self, time: i64) {
            self.core
                .put_long_ordered(self.core.consumer_heartbeat_index, time)
        }

        fn consumer_heartbeat_time(&self) -> i64 {
            self.core
                .get_long_volatile(self.core.consumer_heartbeat_index)
        }

        fn producer_position(&self) -> i64 {
            self.core.get_long_volatile(self.core.tail_position_index)
        }

        fn consumer_position(&self) -> i64 {
            self.core.get_long_volatile(self.core.head_position_index)
        }

        fn size(&self) -> usize {
            self.core.size()
        }
    };
}

/// Multi-producer, single-consumer ring buffer (Agrona `ManyToOneRingBuffer`).
#[derive(Debug, Clone, Copy)]
pub struct ManyToOneRingBuffer<'a> {
    core: Core<'a>,
}

impl<'a> ManyToOneRingBuffer<'a> {
    /// Minimum capacity excluding the trailer.
    pub const MIN_CAPACITY: usize = HEADER_LENGTH;

    /// Wraps `buffer`, whose length must be a power of two plus [`descriptor::TRAILER_LENGTH`].
    pub fn new(buffer: AtomicBuffer<'a>) -> RingBufferResult<Self> {
        Ok(Self {
            core: Core::new(buffer, Self::MIN_CAPACITY)?,
        })
    }

    /// Returns the record index to write at, or `None` for insufficient capacity.
    fn claim_capacity(&self, record_length: usize) -> Option<usize> {
        let core = &self.core;
        let required_capacity = align(record_length, ALIGNMENT);
        let capacity = core.capacity;
        let mask = capacity - 1;

        let mut head = core.get_long_volatile(core.head_cache_position_index);
        let mut tail = core.get_long_volatile(core.tail_position_index);
        let (tail_index, padding, write_index) = loop {
            let available_capacity = capacity as i64 - (tail - head);
            if required_capacity as i64 > available_capacity {
                head = core.get_long_volatile(core.head_position_index);
                if required_capacity as i64 > capacity as i64 - (tail - head) {
                    return None;
                }
                core.put_long_ordered(core.head_cache_position_index, head);
            }

            let mut new_tail = tail + required_capacity as i64;
            let mut padding = 0;
            let tail_index = (tail as usize) & mask;
            let mut write_index = Some(tail_index);
            let to_buffer_end_length = capacity - tail_index;

            if required_capacity > to_buffer_end_length {
                let mut head_index = (head as usize) & mask;
                write_index = Some(0);
                if required_capacity > head_index {
                    head = core.get_long_volatile(core.head_position_index);
                    head_index = (head as usize) & mask;
                    if required_capacity > head_index {
                        // Do not claim any actual space, only pad to the buffer end.
                        write_index = None;
                        new_tail = tail;
                    }
                    core.put_long_ordered(core.head_cache_position_index, head);
                }
                padding = to_buffer_end_length;
                new_tail += padding as i64;
            }

            match core
                .buffer
                .compare_and_exchange_i64(core.tail_position_index, tail, new_tail)
                .expect("ring buffer trailer access")
            {
                Ok(_) => break (tail_index, padding, write_index),
                Err(witness) => tail = witness,
            }
        };

        if padding != 0 {
            core.write_padding(tail_index, padding);
        }
        write_index
    }
}

impl<'a> RingBuffer<'a> for ManyToOneRingBuffer<'a> {
    delegate_common!();

    fn write(&self, msg_type_id: i32, src: &[u8]) -> RingBufferResult<bool> {
        Core::check_type_id(msg_type_id)?;
        self.core.check_msg_length(src.len())?;
        match self.claim_capacity(src.len() + HEADER_LENGTH) {
            None => Ok(false),
            Some(record_index) => {
                self.core.write_claimed(record_index, msg_type_id, src)?;
                Ok(true)
            }
        }
    }

    fn try_claim(&self, msg_type_id: i32, length: usize) -> RingBufferResult<Option<usize>> {
        Core::check_type_id(msg_type_id)?;
        self.core.check_msg_length(length)?;
        Ok(self
            .claim_capacity(length + HEADER_LENGTH)
            .map(|record_index| self.core.mark_claimed(record_index, msg_type_id, length)))
    }

    fn read<F: FnMut(i32, &[u8])>(&self, handler: F, limit: usize) -> usize {
        self.core.read(handler, limit, true)
    }

    fn controlled_read<F: FnMut(i32, &[u8]) -> ControlledAction>(
        &self,
        handler: F,
        limit: usize,
    ) -> usize {
        self.core.controlled_read(handler, limit, true)
    }

    fn unblock(&self) -> bool {
        let core = &self.core;
        let head_position = core.get_long_volatile(core.head_position_index);
        let tail_position = core.get_long_volatile(core.tail_position_index);
        if head_position == tail_position {
            return false;
        }

        let mask = core.capacity - 1;
        let consumer_index = (head_position as usize) & mask;
        let producer_index = (tail_position as usize) & mask;

        let length = core.get_int_volatile(consumer_index);
        if length < 0 {
            core.put_int(type_offset(consumer_index), PADDING_MSG_TYPE_ID);
            core.put_int_ordered(length_offset(consumer_index), -length);
            return true;
        }
        if length == 0 {
            let limit = if producer_index > consumer_index {
                producer_index
            } else {
                core.capacity
            };
            let mut i = consumer_index + ALIGNMENT;
            while i < limit {
                if core.get_int_volatile(i) != 0 {
                    let still_zeroed = (consumer_index..i)
                        .step_by(ALIGNMENT)
                        .all(|j| core.get_int_volatile(j) == 0);
                    if still_zeroed {
                        core.put_int(type_offset(consumer_index), PADDING_MSG_TYPE_ID);
                        core.put_int_ordered(
                            length_offset(consumer_index),
                            (i - consumer_index) as i32,
                        );
                        return true;
                    }
                    return false;
                }
                i += ALIGNMENT;
            }
        }
        false
    }
}

/// Single-producer, single-consumer ring buffer (Agrona `OneToOneRingBuffer`).
#[derive(Debug, Clone, Copy)]
pub struct OneToOneRingBuffer<'a> {
    core: Core<'a>,
}

impl<'a> OneToOneRingBuffer<'a> {
    /// Minimum capacity excluding the trailer.
    pub const MIN_CAPACITY: usize = HEADER_LENGTH * 2;

    /// Wraps `buffer`, whose length must be a power of two plus [`descriptor::TRAILER_LENGTH`].
    pub fn new(buffer: AtomicBuffer<'a>) -> RingBufferResult<Self> {
        Ok(Self {
            core: Core::new(buffer, Self::MIN_CAPACITY)?,
        })
    }

    fn claim_capacity(&self, record_length: usize) -> Option<usize> {
        let core = &self.core;
        let aligned_record_length = align(record_length, ALIGNMENT);
        let required_capacity = aligned_record_length + HEADER_LENGTH;
        let capacity = core.capacity;
        let mask = capacity - 1;

        let mut head = core.get_long(core.head_cache_position_index);
        let tail = core.get_long(core.tail_position_index);
        let available_capacity = capacity as i64 - (tail - head);

        if required_capacity as i64 > available_capacity {
            head = core.get_long_volatile(core.head_position_index);
            if required_capacity as i64 > capacity as i64 - (tail - head) {
                return None;
            }
            core.put_long(core.head_cache_position_index, head);
        }

        let mut padding = 0;
        let record_index = (tail as usize) & mask;
        let to_buffer_end_length = capacity - record_index;
        let mut write_index = Some(record_index);
        let mut next_tail = tail + aligned_record_length as i64;

        if aligned_record_length == to_buffer_end_length {
            // Message fits exactly at the end of the buffer.
            core.put_long_ordered(core.tail_position_index, next_tail);
            core.put_long(0, 0); // pre-zero next message header
            return Some(record_index);
        } else if required_capacity > to_buffer_end_length {
            write_index = Some(0);
            let mut head_index = (head as usize) & mask;
            if required_capacity > head_index {
                head = core.get_long_volatile(core.head_position_index);
                head_index = (head as usize) & mask;
                if required_capacity > head_index {
                    write_index = None;
                    next_tail = tail;
                }
                core.put_long(core.head_cache_position_index, head);
            }
            padding = to_buffer_end_length;
            next_tail += padding as i64;
        }

        core.put_long_ordered(core.tail_position_index, next_tail);

        if padding != 0 {
            core.put_long(0, 0);
            core.write_padding(record_index, padding);
        }

        if let Some(index) = write_index {
            core.put_long(index + aligned_record_length, 0); // pre-zero next message header
        }
        write_index
    }
}

impl<'a> RingBuffer<'a> for OneToOneRingBuffer<'a> {
    delegate_common!();

    fn write(&self, msg_type_id: i32, src: &[u8]) -> RingBufferResult<bool> {
        Core::check_type_id(msg_type_id)?;
        self.core.check_msg_length(src.len())?;
        match self.claim_capacity(src.len() + HEADER_LENGTH) {
            None => Ok(false),
            Some(record_index) => {
                self.core.write_claimed(record_index, msg_type_id, src)?;
                Ok(true)
            }
        }
    }

    fn try_claim(&self, msg_type_id: i32, length: usize) -> RingBufferResult<Option<usize>> {
        Core::check_type_id(msg_type_id)?;
        self.core.check_msg_length(length)?;
        Ok(self
            .claim_capacity(length + HEADER_LENGTH)
            .map(|record_index| self.core.mark_claimed(record_index, msg_type_id, length)))
    }

    fn read<F: FnMut(i32, &[u8])>(&self, handler: F, limit: usize) -> usize {
        self.core.read(handler, limit, false)
    }

    fn controlled_read<F: FnMut(i32, &[u8]) -> ControlledAction>(
        &self,
        handler: F,
        limit: usize,
    ) -> usize {
        self.core.controlled_read(handler, limit, false)
    }

    fn unblock(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AlignedBuffer;

    #[test]
    fn write_then_read() {
        let backing = AlignedBuffer::new(1024 + descriptor::TRAILER_LENGTH);
        let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
        assert!(ring.write(7, b"hello").unwrap());
        assert!(ring.write(8, b"world!").unwrap());
        let mut seen = Vec::new();
        assert_eq!(ring.read(|t, m| seen.push((t, m.to_vec())), usize::MAX), 2);
        assert_eq!(seen, vec![(7, b"hello".to_vec()), (8, b"world!".to_vec())]);
        assert_eq!(ring.consumer_position(), ring.producer_position());
        assert_eq!(ring.size(), 0);
    }

    #[test]
    fn claim_commit_and_abort() {
        let backing = AlignedBuffer::new(1024 + descriptor::TRAILER_LENGTH);
        let ring = OneToOneRingBuffer::new(backing.buffer()).unwrap();
        let index = ring.try_claim(3, 4).unwrap().unwrap();
        ring.buffer().put_i32(index, 99).unwrap();
        ring.commit(index).unwrap();
        assert!(matches!(
            ring.commit(index),
            Err(RingBufferError::AlreadyReleased("committed"))
        ));
        let aborted = ring.try_claim(4, 4).unwrap().unwrap();
        ring.abort(aborted).unwrap();
        let mut seen = Vec::new();
        ring.read(
            |t, m| seen.push((t, i32::from_le_bytes(m.try_into().unwrap()))),
            10,
        );
        assert_eq!(seen, vec![(3, 99)]);
    }

    #[test]
    fn controlled_read_abort_keeps_message() {
        let backing = AlignedBuffer::new(1024 + descriptor::TRAILER_LENGTH);
        let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
        ring.write(1, b"a").unwrap();
        ring.write(2, b"b").unwrap();
        let n = ring.controlled_read(
            |t, _| {
                if t == 2 {
                    ControlledAction::Abort
                } else {
                    ControlledAction::Continue
                }
            },
            10,
        );
        assert_eq!(n, 1);
        let mut seen = Vec::new();
        ring.read(|t, _| seen.push(t), 10);
        assert_eq!(seen, vec![2]);
    }

    #[test]
    fn unblock_negative_length_record() {
        let backing = AlignedBuffer::new(1024 + descriptor::TRAILER_LENGTH);
        let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
        let index = ring.try_claim(5, 16).unwrap().unwrap();
        let _ = index; // producer "dies" without committing
        ring.write(6, b"after").unwrap();
        let mut seen = Vec::new();
        assert_eq!(ring.read(|t, _| seen.push(t), 10), 0);
        assert!(ring.unblock());
        ring.read(|t, _| seen.push(t), 10);
        assert_eq!(seen, vec![6]);
    }
}
