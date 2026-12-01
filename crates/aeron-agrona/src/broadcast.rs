//! Broadcast buffer with layout parity with Agrona `BroadcastTransmitter` /
//! `BroadcastReceiver` (Req 3.6, 3.7).
//!
//! Layout: a power-of-two ring of records (`length: i32 | type: i32 | payload`, 8-byte
//! aligned) followed by a [`descriptor::TRAILER_LENGTH`] trailer holding the tail-intent,
//! tail and latest counters. One transmitter, any number of receivers; slow receivers are
//! lapped (they lose messages) rather than blocking the transmitter.

use std::sync::atomic::{fence, AtomicI64, Ordering};

use crate::atomic_buffer::{AtomicBuffer, BufferError};
use crate::{align, CACHE_LINE_LENGTH};

/// Trailer layout (`BroadcastBufferDescriptor`).
pub mod descriptor {
    use super::CACHE_LINE_LENGTH;

    /// Offset within the trailer of the tail-intent counter.
    pub const TAIL_INTENT_COUNTER_OFFSET: usize = 0;
    /// Offset within the trailer of the tail counter.
    pub const TAIL_COUNTER_OFFSET: usize = 8;
    /// Offset within the trailer of the latest record counter.
    pub const LATEST_COUNTER_OFFSET: usize = 16;
    /// Total trailer length.
    pub const TRAILER_LENGTH: usize = CACHE_LINE_LENGTH * 2;
}

/// Record layout (broadcast `RecordDescriptor`).
pub mod record {
    /// Length of the record header (`length` + `type`).
    pub const HEADER_LENGTH: usize = 8;
    /// Alignment of every record.
    pub const RECORD_ALIGNMENT: usize = HEADER_LENGTH;
    /// Message type id used for padding records.
    pub const PADDING_MSG_TYPE_ID: i32 = -1;

    /// Offset of the length field for a record at `record_offset`.
    #[inline]
    pub const fn length_offset(record_offset: usize) -> usize {
        record_offset
    }

    /// Offset of the type field for a record at `record_offset`.
    #[inline]
    pub const fn type_offset(record_offset: usize) -> usize {
        record_offset + 4
    }

    /// Offset of the message payload for a record at `record_offset`.
    #[inline]
    pub const fn msg_offset(record_offset: usize) -> usize {
        record_offset + HEADER_LENGTH
    }

    /// Max message length for a broadcast buffer of `capacity` bytes.
    #[inline]
    pub const fn calculate_max_message_length(capacity: usize) -> usize {
        capacity / 8
    }
}

use descriptor::{
    LATEST_COUNTER_OFFSET, TAIL_COUNTER_OFFSET, TAIL_INTENT_COUNTER_OFFSET, TRAILER_LENGTH,
};
use record::{
    length_offset, msg_offset, type_offset, HEADER_LENGTH, PADDING_MSG_TYPE_ID, RECORD_ALIGNMENT,
};

/// Errors raised by broadcast buffer operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BroadcastError {
    /// Capacity (excluding trailer) is not a power of two.
    #[error("capacity must be a positive power of 2 + TRAILER_LENGTH: capacity={0}")]
    InvalidCapacity(usize),
    /// The message type id must be >= 1.
    #[error("message type id must be greater than zero, msgTypeId={0}")]
    InvalidTypeId(i32),
    /// The message exceeds the max message length.
    #[error("encoded message exceeds maxMsgLength of {max}, length={length}")]
    MessageTooLong { length: usize, max: usize },
    /// The receiver was lapped by the transmitter while copying a message.
    #[error("unable to keep up with broadcast")]
    Lapped,
    /// The underlying buffer rejected an access.
    #[error(transparent)]
    Buffer(#[from] BufferError),
}

fn check_capacity(buffer: &AtomicBuffer<'_>) -> Result<usize, BroadcastError> {
    let capacity = buffer.capacity().saturating_sub(TRAILER_LENGTH);
    if buffer.capacity() < TRAILER_LENGTH || !capacity.is_power_of_two() {
        return Err(BroadcastError::InvalidCapacity(capacity));
    }
    if !(buffer.as_ptr() as usize).is_multiple_of(8) {
        return Err(BufferError::Misaligned {
            index: 0,
            alignment: 8,
        }
        .into());
    }
    Ok(capacity)
}

/// Single transmitter of messages to zero or more receivers.
#[derive(Debug)]
pub struct BroadcastTransmitter<'a> {
    buffer: AtomicBuffer<'a>,
    capacity: usize,
    max_msg_length: usize,
    tail_intent_counter_index: usize,
    tail_counter_index: usize,
    latest_counter_index: usize,
}

impl<'a> BroadcastTransmitter<'a> {
    /// Wraps `buffer`, whose length must be a power of two plus [`descriptor::TRAILER_LENGTH`].
    pub fn new(buffer: AtomicBuffer<'a>) -> Result<Self, BroadcastError> {
        let capacity = check_capacity(&buffer)?;
        Ok(Self {
            buffer,
            capacity,
            max_msg_length: record::calculate_max_message_length(capacity),
            tail_intent_counter_index: capacity + TAIL_INTENT_COUNTER_OFFSET,
            tail_counter_index: capacity + TAIL_COUNTER_OFFSET,
            latest_counter_index: capacity + LATEST_COUNTER_OFFSET,
        })
    }

    /// Capacity of the data region.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Max message length that can be transmitted.
    pub fn max_msg_length(&self) -> usize {
        self.max_msg_length
    }

    /// Transmits a message to all receivers.
    pub fn transmit(&mut self, msg_type_id: i32, src: &[u8]) -> Result<(), BroadcastError> {
        if msg_type_id < 1 {
            return Err(BroadcastError::InvalidTypeId(msg_type_id));
        }
        if src.len() > self.max_msg_length {
            return Err(BroadcastError::MessageTooLong {
                length: src.len(),
                max: self.max_msg_length,
            });
        }

        let buffer = &self.buffer;
        let mut current_tail = buffer.get_i64(self.tail_counter_index)?;
        let mut record_offset = (current_tail as usize) & (self.capacity - 1);
        let record_length = HEADER_LENGTH + src.len();
        let record_length_aligned = align(record_length, RECORD_ALIGNMENT);
        let new_tail = current_tail + record_length_aligned as i64;

        let to_end_of_buffer = self.capacity - record_offset;
        if to_end_of_buffer < record_length_aligned {
            self.signal_tail_intent(new_tail + to_end_of_buffer as i64)?;
            buffer.put_i32(length_offset(record_offset), to_end_of_buffer as i32)?;
            buffer.put_i32(type_offset(record_offset), PADDING_MSG_TYPE_ID)?;
            current_tail += to_end_of_buffer as i64;
            record_offset = 0;
        } else {
            self.signal_tail_intent(new_tail)?;
        }

        buffer.put_i32(length_offset(record_offset), record_length as i32)?;
        buffer.put_i32(type_offset(record_offset), msg_type_id)?;
        buffer.put_bytes(msg_offset(record_offset), src)?;

        buffer.put_i64_ordered(self.latest_counter_index, current_tail)?;
        buffer.put_i64_ordered(
            self.tail_counter_index,
            current_tail + record_length_aligned as i64,
        )?;
        Ok(())
    }

    fn signal_tail_intent(&self, new_tail: i64) -> Result<(), BufferError> {
        self.buffer
            .put_i64_ordered(self.tail_intent_counter_index, new_tail)?;
        fence(Ordering::Release);
        Ok(())
    }
}

/// Receiver of broadcast messages. Joins at the latest message and moves forward.
#[derive(Debug)]
pub struct BroadcastReceiver<'a> {
    buffer: AtomicBuffer<'a>,
    capacity: usize,
    cursor: i64,
    next_record: i64,
    record_offset: usize,
    tail_intent_counter_index: usize,
    tail_counter_index: usize,
    latest_counter_index: usize,
    lapped_count: AtomicI64,
}

impl<'a> BroadcastReceiver<'a> {
    /// Wraps `buffer`, whose length must be a power of two plus [`descriptor::TRAILER_LENGTH`].
    pub fn new(buffer: AtomicBuffer<'a>) -> Result<Self, BroadcastError> {
        let capacity = check_capacity(&buffer)?;
        let latest_counter_index = capacity + LATEST_COUNTER_OFFSET;
        let cursor = buffer.get_i64_volatile(latest_counter_index)?;
        Ok(Self {
            buffer,
            capacity,
            cursor,
            next_record: cursor,
            record_offset: (cursor as usize) & (capacity - 1),
            tail_intent_counter_index: capacity + TAIL_INTENT_COUNTER_OFFSET,
            tail_counter_index: capacity + TAIL_COUNTER_OFFSET,
            latest_counter_index,
            lapped_count: AtomicI64::new(0),
        })
    }

    /// Capacity of the data region.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of times the transmitter has lapped this receiver (Req 3.7). Safe to read from
    /// a monitoring thread.
    pub fn lapped_count(&self) -> i64 {
        self.lapped_count.load(Ordering::Relaxed)
    }

    /// Type id of the current message.
    pub fn type_id(&self) -> i32 {
        self.buffer
            .get_i32(type_offset(self.record_offset))
            .unwrap_or(0)
    }

    /// Offset of the current message payload within [`BroadcastReceiver::buffer`].
    pub fn offset(&self) -> usize {
        msg_offset(self.record_offset)
    }

    /// Length of the current message payload (may be garbage if lapped; check `validate`).
    pub fn length(&self) -> i32 {
        self.buffer
            .get_i32(length_offset(self.record_offset))
            .unwrap_or(0)
            - HEADER_LENGTH as i32
    }

    /// Underlying buffer.
    pub fn buffer(&self) -> AtomicBuffer<'a> {
        self.buffer
    }

    /// Non-blocking receive of the next message. Returns `true` when a message is available
    /// via [`type_id`](Self::type_id), [`offset`](Self::offset) and [`length`](Self::length).
    /// Increments the lapped count when loss is detected.
    pub fn receive_next(&mut self) -> bool {
        let buffer = self.buffer;
        let tail = buffer
            .get_i64_volatile(self.tail_counter_index)
            .unwrap_or(0);
        let mut cursor = self.next_record;
        if tail <= cursor {
            return false;
        }

        let mask = self.capacity - 1;
        let mut record_offset = (cursor as usize) & mask;
        if !self.validate_cursor(cursor) {
            self.lapped_count.store(
                self.lapped_count.load(Ordering::Relaxed) + 1,
                Ordering::Relaxed,
            );
            cursor = buffer
                .get_i64_volatile(self.latest_counter_index)
                .unwrap_or(0);
            record_offset = (cursor as usize) & mask;
        }

        self.cursor = cursor;
        self.next_record = cursor + self.aligned_record_length(record_offset);

        if buffer.get_i32(type_offset(record_offset)).unwrap_or(0) == PADDING_MSG_TYPE_ID {
            record_offset = 0;
            self.cursor = self.next_record;
            self.next_record += self.aligned_record_length(record_offset);
        }

        self.record_offset = record_offset;
        true
    }

    fn aligned_record_length(&self, record_offset: usize) -> i64 {
        let length = self
            .buffer
            .get_i32(length_offset(record_offset))
            .unwrap_or(0);
        // A torn read under lapping can yield garbage; keep the cursor moving forward and
        // let `validate` / the next `receive_next` resynchronise from the latest record.
        let length = (length.max(HEADER_LENGTH as i32) as usize).min(self.capacity);
        align(length, RECORD_ALIGNMENT) as i64
    }

    /// Returns `true` when the current record has not been overwritten by the transmitter.
    pub fn validate(&self) -> bool {
        fence(Ordering::Acquire);
        self.validate_cursor(self.cursor)
    }

    fn validate_cursor(&self, cursor: i64) -> bool {
        cursor + self.capacity as i64
            > self
                .buffer
                .get_i64_volatile(self.tail_intent_counter_index)
                .unwrap_or(0)
    }
}

/// Receiver that copies each message into a scratch buffer before handing it out, so the
/// handler sees a stable slice (client-side helper).
#[derive(Debug)]
pub struct CopyBroadcastReceiver<'a> {
    receiver: BroadcastReceiver<'a>,
    scratch: Vec<u8>,
}

impl<'a> CopyBroadcastReceiver<'a> {
    /// Default scratch buffer length.
    pub const SCRATCH_BUFFER_LENGTH: usize = 4096;

    /// Wraps a receiver with a default-sized scratch buffer.
    pub fn new(receiver: BroadcastReceiver<'a>) -> Self {
        Self::with_scratch_length(receiver, Self::SCRATCH_BUFFER_LENGTH)
    }

    /// Wraps a receiver with a scratch buffer of the given length.
    pub fn with_scratch_length(receiver: BroadcastReceiver<'a>, length: usize) -> Self {
        Self {
            receiver,
            scratch: vec![0u8; length],
        }
    }

    /// Underlying receiver.
    pub fn receiver(&self) -> &BroadcastReceiver<'a> {
        &self.receiver
    }

    /// Receives at most one message. Returns the number of messages handled, or
    /// [`BroadcastError::Lapped`] when the receiver could not keep up.
    pub fn receive<F: FnMut(i32, &[u8])>(
        &mut self,
        mut handler: F,
    ) -> Result<usize, BroadcastError> {
        let last_seen_lapped_count = self.receiver.lapped_count();
        if !self.receiver.receive_next() {
            return Ok(0);
        }
        if last_seen_lapped_count != self.receiver.lapped_count() {
            return Err(BroadcastError::Lapped);
        }

        let length = self.receiver.length();
        if length < 0 || length as usize > self.scratch.len() {
            return Err(if self.receiver.validate() {
                BroadcastError::MessageTooLong {
                    length: length.max(0) as usize,
                    max: self.scratch.len(),
                }
            } else {
                BroadcastError::Lapped
            });
        }
        let length = length as usize;
        let msg_type_id = self.receiver.type_id();
        let offset = self.receiver.offset();
        if self
            .receiver
            .buffer
            .get_bytes(offset, &mut self.scratch[..length])
            .is_err()
            || !self.receiver.validate()
        {
            return Err(BroadcastError::Lapped);
        }

        handler(msg_type_id, &self.scratch[..length]);
        Ok(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AlignedBuffer;

    #[test]
    fn transmit_and_receive() {
        let backing = AlignedBuffer::new(1024 + TRAILER_LENGTH);
        let mut tx = BroadcastTransmitter::new(backing.buffer()).unwrap();
        let mut rx = CopyBroadcastReceiver::new(BroadcastReceiver::new(backing.buffer()).unwrap());
        assert_eq!(rx.receive(|_, _| panic!("nothing sent")).unwrap(), 0);

        tx.transmit(7, b"hello").unwrap();
        tx.transmit(8, b"world").unwrap();
        let mut seen = Vec::new();
        while rx.receive(|t, m| seen.push((t, m.to_vec()))).unwrap() > 0 {}
        assert_eq!(seen, vec![(7, b"hello".to_vec()), (8, b"world".to_vec())]);
    }

    #[test]
    fn wraps_with_padding() {
        let backing = AlignedBuffer::new(1024 + TRAILER_LENGTH);
        let mut tx = BroadcastTransmitter::new(backing.buffer()).unwrap();
        let mut rx = CopyBroadcastReceiver::new(BroadcastReceiver::new(backing.buffer()).unwrap());
        let mut seen = 0;
        for i in 0..100u8 {
            tx.transmit(1, &[i; 100]).unwrap();
            assert_eq!(
                rx.receive(|_, m| {
                    assert_eq!(m, &[i; 100]);
                    seen += 1;
                })
                .unwrap(),
                1
            );
        }
        assert_eq!(seen, 100);
        assert_eq!(rx.receiver().lapped_count(), 0);
    }
}
