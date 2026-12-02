//! Term appenders (Req 7.3, 7.4, 14.1, 14.2, 14.9): the log-buffer write paths of
//! `ConcurrentPublication` and `ExclusivePublication` at upstream 1.53.0.
//!
//! - Messages up to `max_payload_length` are written as one frame with BEGIN|END flags;
//!   longer messages are fragmented with BEGIN on the first and END on the last fragment.
//! - When a message does not fit in the remainder of the term, the remainder is filled with a
//!   PAD frame and the log is rotated to the next term via the active term count; the caller
//!   sees [`AppendOutcome::AdminAction`] and retries.
//! - The frame length is written last with release semantics (negative while in progress),
//!   so readers never observe a partially written frame.

use std::sync::atomic::{fence, Ordering};

use aeron_agrona::{align, AtomicBuffer};
use aeron_protocol::frame::{data, frame_type, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::{
    compute_fragmented_frame_length, compute_max_message_length, compute_position,
    compute_term_begin_position, frame_descriptor, index_by_term_count, pack_tail,
    position_bits_to_shift, term_id, term_offset, LogBufferView, LogMetadata, PARTITION_COUNT,
};

/// Supplies the reserved value for a frame: `(term_buffer, term_offset, frame_length)`.
pub type ReservedValueSupplier<'f> = dyn FnMut(&AtomicBuffer<'_>, usize, usize) -> i64 + 'f;

/// Outcome of an append at the term level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Appended; the new stream position after the message.
    Position(i64),
    /// The term was padded and the log rotated (or a rotation is in progress); retry.
    AdminAction,
    /// The log reached its maximum possible position.
    MaxPositionExceeded,
}

/// Invalid append arguments (upstream `IllegalArgumentException`s).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AppendError {
    /// Message longer than the max message length.
    #[error("message exceeds maxMessageLength of {max}, length={length}")]
    MessageTooLong { length: usize, max: usize },
    /// Claim longer than the max payload length.
    #[error("claim exceeds maxPayloadLength of {max}, length={length}")]
    PayloadTooLong { length: usize, max: usize },
    /// Padding longer than the max framed length.
    #[error("padding exceeds maxFramedLength of {max}, length={length}")]
    PaddingTooLong { length: usize, max: usize },
    /// Total vectored length overflowed.
    #[error("overflow of total message length")]
    LengthOverflow,
    /// A block offered with `offer_block` is not valid at the publication position.
    #[error("invalid block: {0}")]
    InvalidBlock(&'static str),
}

/// Writes data frame headers from the log's default header
/// (`io.aeron.logbuffer.HeaderWriter`, little-endian variant).
#[derive(Debug, Clone, Copy)]
pub struct HeaderWriter {
    version_flags_type: i64,
    session_id: i64,
    stream_id: i64,
}

impl HeaderWriter {
    /// `true` when the default header already carries BEGIN|END flags, so single-frame
    /// messages need no separate flags write.
    #[inline]
    pub fn has_begin_end_flags(&self) -> bool {
        let flags = (self.version_flags_type >> 40) as u8;
        flags & data::BEGIN_AND_END_FLAGS == data::BEGIN_AND_END_FLAGS
    }

    /// Builds a writer from a 32-byte default frame header.
    pub fn new(default_header: &[u8; data::HEADER_LENGTH]) -> Self {
        let i32_at =
            |o: usize| i32::from_le_bytes(default_header[o..o + 4].try_into().expect("4 bytes"));
        Self {
            version_flags_type: (i32_at(aeron_protocol::frame::VERSION_FIELD_OFFSET) as i64) << 32,
            session_id: (i32_at(data::SESSION_ID_FIELD_OFFSET) as i64) << 32,
            stream_id: i32_at(data::STREAM_ID_FIELD_OFFSET) as u32 as i64,
        }
    }

    /// Writes a header at `offset` with a negative (in-progress) frame length.
    #[inline]
    pub fn write(&self, term: &AtomicBuffer<'_>, offset: usize, length: usize, term_id: i32) {
        let neg_length = (-(length as i32)) as u32 as i64;
        term.put_i64_ordered(offset, self.version_flags_type | neg_length)
            .expect("frame header within term");
        fence(Ordering::Release);
        term.put_i64(
            offset + data::TERM_OFFSET_FIELD_OFFSET,
            self.session_id | offset as i64,
        )
        .expect("frame header within term");
        term.put_i64(
            offset + data::STREAM_ID_FIELD_OFFSET,
            ((term_id as i64) << 32) | self.stream_id,
        )
        .expect("frame header within term");
    }
}

/// Builds the default DATA frame header stored in log metadata by the driver.
pub fn default_frame_header(session_id: i32, stream_id: i32) -> [u8; data::HEADER_LENGTH] {
    let mut header = [0u8; data::HEADER_LENGTH];
    header[aeron_protocol::frame::FLAGS_FIELD_OFFSET] = data::BEGIN_AND_END_FLAGS;
    header[aeron_protocol::frame::TYPE_FIELD_OFFSET..aeron_protocol::frame::TYPE_FIELD_OFFSET + 2]
        .copy_from_slice(&frame_type::DATA.to_le_bytes());
    header[data::SESSION_ID_FIELD_OFFSET..data::SESSION_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&session_id.to_le_bytes());
    header[data::STREAM_ID_FIELD_OFFSET..data::STREAM_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&stream_id.to_le_bytes());
    header
}

/// Total length of a vectored message.
fn total_length(vectors: &[&[u8]]) -> Result<usize, AppendError> {
    vectors
        .iter()
        .try_fold(0usize, |acc, v| acc.checked_add(v.len()))
        .filter(|&l| l <= i32::MAX as usize)
        .ok_or(AppendError::LengthOverflow)
}

/// Copies bytes `[start, start + len)` of the concatenated `vectors` into `term` at `dst`.
#[inline]
fn copy_range(term: &AtomicBuffer<'_>, dst: usize, vectors: &[&[u8]], start: usize, len: usize) {
    let mut skip = start;
    let mut written = 0;
    for v in vectors {
        if written == len {
            break;
        }
        if skip >= v.len() {
            skip -= v.len();
            continue;
        }
        let n = (v.len() - skip).min(len - written);
        term.put_bytes(dst + written, &v[skip..skip + n])
            .expect("payload within term");
        written += n;
        skip = 0;
    }
}

/// Immutable per-log parameters shared by both appenders.
#[derive(Debug, Clone, Copy)]
struct LogParams<'a> {
    log: LogBufferView<'a>,
    header_writer: HeaderWriter,
    initial_term_id: i32,
    position_bits_to_shift: u32,
    term_length: usize,
    max_payload_length: usize,
    max_message_length: usize,
    max_framed_length: usize,
    max_possible_position: i64,
}

impl<'a> LogParams<'a> {
    fn new(log: LogBufferView<'a>) -> Self {
        let metadata = log.metadata();
        let term_length = log.term_length();
        let max_payload_length = metadata.mtu_length() as usize - data::HEADER_LENGTH;
        let max_message_length = compute_max_message_length(term_length);
        Self {
            log,
            header_writer: HeaderWriter::new(&metadata.default_frame_header()),
            initial_term_id: metadata.initial_term_id(),
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            term_length,
            max_payload_length,
            max_message_length,
            max_framed_length: compute_fragmented_frame_length(
                max_message_length,
                max_payload_length,
            ),
            max_possible_position: term_length as i64 * (1i64 << 31),
        }
    }

    fn metadata(&self) -> LogMetadata<'a> {
        self.log.metadata()
    }

    fn check_message_length(&self, length: usize) -> Result<(), AppendError> {
        if length > self.max_message_length {
            return Err(AppendError::MessageTooLong {
                length,
                max: self.max_message_length,
            });
        }
        Ok(())
    }

    fn check_payload_length(&self, length: usize) -> Result<(), AppendError> {
        if length > self.max_payload_length {
            return Err(AppendError::PayloadTooLong {
                length,
                max: self.max_payload_length,
            });
        }
        Ok(())
    }

    fn check_padding_length(&self, length: usize) -> Result<(), AppendError> {
        if length > self.max_framed_length {
            return Err(AppendError::PaddingTooLong {
                length,
                max: self.max_framed_length,
            });
        }
        Ok(())
    }

    /// Framed length occupied in the term by a message of `length` bytes.
    #[inline]
    fn framed_length(&self, length: usize) -> usize {
        if length <= self.max_payload_length {
            align(length + data::HEADER_LENGTH, FRAME_ALIGNMENT)
        } else {
            compute_fragmented_frame_length(length, self.max_payload_length)
        }
    }

    /// Writes frames for a message into an already-claimed region at `term_offset`.
    fn write_message(
        &self,
        term: &AtomicBuffer<'_>,
        term_offset: usize,
        term_id: i32,
        vectors: &[&[u8]],
        length: usize,
        mut reserved_value_supplier: Option<&mut ReservedValueSupplier<'_>>,
    ) {
        let mut frame_offset = term_offset;
        let mut remaining = length;
        let mut flags = data::BEGIN_FLAG;
        loop {
            let bytes_to_write = remaining.min(self.max_payload_length);
            let frame_length = bytes_to_write + data::HEADER_LENGTH;

            self.header_writer
                .write(term, frame_offset, frame_length, term_id);
            copy_range(
                term,
                frame_offset + data::HEADER_LENGTH,
                vectors,
                length - remaining,
                bytes_to_write,
            );

            if remaining <= self.max_payload_length {
                flags |= data::END_FLAG;
            }
            frame_descriptor::set_frame_flags(term, frame_offset, flags);

            if let Some(supplier) = reserved_value_supplier.as_deref_mut() {
                let reserved_value = supplier(term, frame_offset, frame_length);
                term.put_i64(frame_offset + data::RESERVED_VALUE_OFFSET, reserved_value)
                    .expect("frame within term");
            }

            frame_descriptor::frame_length_ordered(term, frame_offset, frame_length as i32);

            remaining -= bytes_to_write;
            if remaining == 0 {
                break;
            }
            flags = 0;
            frame_offset += align(frame_length, FRAME_ALIGNMENT);
        }
    }

    /// Writes a padding frame of `length` payload bytes at `term_offset`.
    fn write_padding(
        &self,
        term: &AtomicBuffer<'_>,
        term_offset: usize,
        frame_length: usize,
        term_id: i32,
    ) {
        self.header_writer
            .write(term, term_offset, frame_length, term_id);
        frame_descriptor::set_frame_type(term, term_offset, frame_type::PAD);
        frame_descriptor::frame_length_ordered(term, term_offset, frame_length as i32);
    }

    /// Pads the remainder of a term from `term_offset` (if any).
    fn pad_end_of_term(&self, term: &AtomicBuffer<'_>, term_offset: usize, term_id: i32) {
        if term_offset < self.term_length {
            self.write_padding(term, term_offset, self.term_length - term_offset, term_id);
        }
    }
}

/// A claimed region of a term for zero-copy publication (`io.aeron.logbuffer.BufferClaim`).
/// The frame is published by [`commit`](Self::commit) or turned into padding by
/// [`abort`](Self::abort); dropping an uncommitted claim aborts it.
#[derive(Debug)]
pub struct BufferClaim<'a> {
    term: AtomicBuffer<'a>,
    frame_offset: usize,
    frame_length: usize,
    done: bool,
}

impl<'a> BufferClaim<'a> {
    fn new(term: AtomicBuffer<'a>, frame_offset: usize, frame_length: usize) -> Self {
        Self {
            term,
            frame_offset,
            frame_length,
            done: false,
        }
    }

    /// Payload length of the claim.
    pub fn length(&self) -> usize {
        self.frame_length - data::HEADER_LENGTH
    }

    /// Offset of the payload within the term buffer.
    pub fn offset(&self) -> usize {
        self.frame_offset + data::HEADER_LENGTH
    }

    /// Mutable access to the claimed payload.
    pub fn buffer(&mut self) -> &mut [u8] {
        // SAFETY: the region was claimed exclusively by advancing the term tail past it, so no
        // other writer touches it, and readers ignore it until the frame length is published
        // by `commit`. The returned borrow is tied to `&mut self`, preventing aliasing.
        unsafe {
            self.term
                .slice_mut(self.frame_offset + data::HEADER_LENGTH, self.length())
                .expect("claim within term")
        }
    }

    /// Writes `src` into the payload at `offset`.
    pub fn put_bytes(&mut self, offset: usize, src: &[u8]) {
        self.buffer()[offset..offset + src.len()].copy_from_slice(src);
    }

    /// Sets the frame flags (default BEGIN|END).
    pub fn set_flags(&mut self, flags: u8) {
        frame_descriptor::set_frame_flags(&self.term, self.frame_offset, flags);
    }

    /// Sets the frame type (default DATA).
    pub fn set_header_type(&mut self, frame_type: u16) {
        frame_descriptor::set_frame_type(&self.term, self.frame_offset, frame_type);
    }

    /// Sets the reserved value of the frame.
    pub fn set_reserved_value(&mut self, value: i64) {
        self.term
            .put_i64(self.frame_offset + data::RESERVED_VALUE_OFFSET, value)
            .expect("claim within term");
    }

    /// Reserved value of the frame.
    pub fn reserved_value(&self) -> i64 {
        self.term
            .get_i64(self.frame_offset + data::RESERVED_VALUE_OFFSET)
            .expect("claim within term")
    }

    /// Publishes the frame.
    pub fn commit(mut self) {
        self.publish(false);
    }

    /// Turns the frame into padding so readers skip it.
    pub fn abort(mut self) {
        self.publish(true);
    }

    fn publish(&mut self, abort: bool) {
        if self.done {
            return;
        }
        self.done = true;
        if abort {
            frame_descriptor::set_frame_type(&self.term, self.frame_offset, frame_type::PAD);
        }
        frame_descriptor::frame_length_ordered(
            &self.term,
            self.frame_offset,
            self.frame_length as i32,
        );
    }
}

impl Drop for BufferClaim<'_> {
    fn drop(&mut self) {
        self.publish(true);
    }
}

/// Outcome of a claim.
#[derive(Debug)]
pub enum ClaimOutcome<'a> {
    /// Claimed; the new position and the claim to fill in.
    Claimed(i64, BufferClaim<'a>),
    /// Rotation needed; retry.
    AdminAction,
    /// The log reached its maximum possible position.
    MaxPositionExceeded,
}

/// Multi-writer appender (`ConcurrentPublication` write path): claims space with an atomic
/// get-and-add on the active partition's tail counter.
#[derive(Debug, Clone, Copy)]
pub struct ConcurrentTermAppender<'a> {
    p: LogParams<'a>,
}

/// Snapshot of the active term for limit checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailSnapshot {
    /// Current stream position of the tail.
    pub position: i64,
    /// Active partition index.
    pub partition_index: usize,
}

impl<'a> ConcurrentTermAppender<'a> {
    /// Creates an appender over a log whose metadata (initial term id, MTU, default header)
    /// has been initialised by the driver.
    pub fn new(log: LogBufferView<'a>) -> Self {
        Self {
            p: LogParams::new(log),
        }
    }

    /// Max payload per frame (MTU minus header).
    pub fn max_payload_length(&self) -> usize {
        self.p.max_payload_length
    }

    /// Max message length.
    pub fn max_message_length(&self) -> usize {
        self.p.max_message_length
    }

    /// Max possible position for the log.
    pub fn max_possible_position(&self) -> i64 {
        self.p.max_possible_position
    }

    /// Position of the tail, or `None` while a rotation is in progress (ADMIN_ACTION).
    pub fn tail(&self) -> Option<TailSnapshot> {
        let metadata = self.p.metadata();
        let term_count = metadata.active_term_count();
        let index = index_by_term_count(term_count as i64);
        let raw_tail = metadata.raw_tail_volatile(index);
        let tid = term_id(raw_tail);
        if term_count != tid.wrapping_sub(self.p.initial_term_id) {
            return None;
        }
        let offset = term_offset(raw_tail, self.p.term_length as i64);
        Some(TailSnapshot {
            position: compute_position(
                tid,
                offset,
                self.p.position_bits_to_shift,
                self.p.initial_term_id,
            ),
            partition_index: index,
        })
    }

    fn handle_end_of_log(
        &self,
        term: &AtomicBuffer<'_>,
        term_id: i32,
        term_offset: usize,
        position: i64,
    ) -> AppendOutcome {
        self.p.pad_end_of_term(term, term_offset, term_id);
        if position >= self.p.max_possible_position {
            return AppendOutcome::MaxPositionExceeded;
        }
        self.p
            .metadata()
            .rotate_log(term_id.wrapping_sub(self.p.initial_term_id), term_id);
        AppendOutcome::AdminAction
    }

    /// Claims `framed_length` bytes in `partition_index`; returns (term_id, term_offset, position_after).
    #[inline]
    fn claim_tail(&self, partition_index: usize, framed_length: usize) -> (i32, usize, i64) {
        let raw_tail = self
            .p
            .metadata()
            .get_and_add_raw_tail(partition_index, framed_length as i64);
        let tid = term_id(raw_tail);
        let offset = term_offset(raw_tail, self.p.term_length as i64) as usize;
        let position = compute_position(
            tid,
            (offset + framed_length) as i32,
            self.p.position_bits_to_shift,
            self.p.initial_term_id,
        );
        (tid, offset, position)
    }

    /// Appends a message made of `vectors` to the term at `partition_index` (from [`tail`](Self::tail)).
    pub fn append(
        &self,
        partition_index: usize,
        vectors: &[&[u8]],
        reserved_value_supplier: Option<&mut ReservedValueSupplier<'_>>,
    ) -> Result<AppendOutcome, AppendError> {
        let length = total_length(vectors)?;
        self.p.check_message_length(length)?;
        let framed_length = self.p.framed_length(length);
        let term = self.p.log.term(partition_index);

        let (tid, offset, position) = self.claim_tail(partition_index, framed_length);
        if offset + framed_length > self.p.term_length {
            return Ok(self.handle_end_of_log(&term, tid, offset, position));
        }
        self.p
            .write_message(&term, offset, tid, vectors, length, reserved_value_supplier);
        Ok(AppendOutcome::Position(position))
    }

    /// Claims space for a single-frame message of `length` bytes (`tryClaim`).
    pub fn claim(
        &self,
        partition_index: usize,
        length: usize,
    ) -> Result<ClaimOutcome<'a>, AppendError> {
        self.p.check_payload_length(length)?;
        let frame_length = length + data::HEADER_LENGTH;
        let aligned_length = align(frame_length, FRAME_ALIGNMENT);
        let term = self.p.log.term(partition_index);

        let (tid, offset, position) = self.claim_tail(partition_index, aligned_length);
        if offset + aligned_length > self.p.term_length {
            return Ok(match self.handle_end_of_log(&term, tid, offset, position) {
                AppendOutcome::MaxPositionExceeded => ClaimOutcome::MaxPositionExceeded,
                _ => ClaimOutcome::AdminAction,
            });
        }
        self.p.header_writer.write(&term, offset, frame_length, tid);
        Ok(ClaimOutcome::Claimed(
            position,
            BufferClaim::new(term, offset, frame_length),
        ))
    }

    /// Framed length for a message (for back-pressure checks).
    pub fn framed_length(&self, length: usize) -> usize {
        self.p.framed_length(length)
    }
}

/// Single-writer appender (`ExclusivePublication` write path): keeps the tail locally and
/// publishes it with release stores.
#[derive(Debug)]
pub struct ExclusiveTermAppender<'a> {
    p: LogParams<'a>,
    term_offset: usize,
    term_id: i32,
    active_partition_index: usize,
    term_begin_position: i64,
}

impl<'a> ExclusiveTermAppender<'a> {
    /// Creates an appender, picking up the tail from the log metadata.
    pub fn new(log: LogBufferView<'a>) -> Self {
        let p = LogParams::new(log);
        let metadata = p.metadata();
        let term_count = metadata.active_term_count();
        let index = index_by_term_count(term_count as i64);
        let raw_tail = metadata.raw_tail_volatile(index);
        let tid = term_id(raw_tail);
        let offset = term_offset(raw_tail, p.term_length as i64) as usize;
        Self {
            term_begin_position: compute_term_begin_position(
                tid,
                p.position_bits_to_shift,
                p.initial_term_id,
            ),
            p,
            term_offset: offset,
            term_id: tid,
            active_partition_index: index,
        }
    }

    /// Max payload per frame (MTU minus header).
    pub fn max_payload_length(&self) -> usize {
        self.p.max_payload_length
    }

    /// Max message length.
    pub fn max_message_length(&self) -> usize {
        self.p.max_message_length
    }

    /// Max possible position for the log.
    pub fn max_possible_position(&self) -> i64 {
        self.p.max_possible_position
    }

    /// Current stream position.
    #[inline]
    pub fn position(&self) -> i64 {
        self.term_begin_position + self.term_offset as i64
    }

    /// Current term id.
    pub fn term_id(&self) -> i32 {
        self.term_id
    }

    /// Current term offset.
    pub fn term_offset(&self) -> usize {
        self.term_offset
    }

    /// Framed length for a message (for back-pressure checks).
    pub fn framed_length(&self, length: usize) -> usize {
        self.p.framed_length(length)
    }

    #[inline]
    fn tail_counter_publish(&self, resulting_offset: usize) {
        self.p.metadata().set_raw_tail_ordered(
            self.active_partition_index,
            pack_tail(self.term_id, resulting_offset as i32),
        );
    }

    /// Applies the result of a term-level append (`ExclusivePublication.newPosition`).
    fn new_position(&mut self, resulting_offset: Option<usize>) -> AppendOutcome {
        if let Some(offset) = resulting_offset {
            self.term_offset = offset;
            return AppendOutcome::Position(self.term_begin_position + offset as i64);
        }
        if self.term_begin_position + self.p.term_length as i64 >= self.p.max_possible_position {
            return AppendOutcome::MaxPositionExceeded;
        }
        self.rotate_term();
        AppendOutcome::AdminAction
    }

    fn rotate_term(&mut self) {
        let next_index = (self.active_partition_index + 1) % PARTITION_COUNT;
        let next_term_id = self.term_id.wrapping_add(1);
        self.active_partition_index = next_index;
        self.term_offset = 0;
        self.term_id = next_term_id;
        self.term_begin_position += self.p.term_length as i64;

        let metadata = self.p.metadata();
        metadata.initialise_tail_with_term_id(next_index, next_term_id);
        metadata.set_active_term_count_ordered(next_term_id.wrapping_sub(self.p.initial_term_id));
    }

    /// Reserves `framed_length` at the current offset; `None` if the term trips (padded).
    #[inline]
    fn reserve(&mut self, framed_length: usize) -> Option<AtomicBuffer<'a>> {
        let resulting_offset = self.term_offset + framed_length;
        self.tail_counter_publish(resulting_offset);
        let term = self.p.log.term(self.active_partition_index);
        if resulting_offset > self.p.term_length {
            self.p
                .pad_end_of_term(&term, self.term_offset, self.term_id);
            return None;
        }
        Some(term)
    }

    /// Appends a block of complete frames at the current tail (`appendBlock`): the first
    /// frame's length is published last so readers see the block atomically. The caller has
    /// checked that the block fits in the term and starts at the tail.
    pub fn append_block(&mut self, block: &[u8]) -> AppendOutcome {
        let offset = self.term_offset;
        let resulting_offset = offset + block.len();
        let term = self.p.log.term(self.active_partition_index);
        let first_frame_length = i32::from_le_bytes(block[0..4].try_into().expect("4 bytes"));
        term.put_bytes(offset + 4, &block[4..])
            .expect("block within term");
        frame_descriptor::frame_length_ordered(&term, offset, first_frame_length);
        self.tail_counter_publish(resulting_offset);
        self.term_offset = resulting_offset;
        AppendOutcome::Position(self.term_begin_position + resulting_offset as i64)
    }

    /// Rotates to the next term when the current one is exactly full (`offerBlock`).
    pub fn rotate_if_term_full(&mut self) {
        if self.term_offset >= self.p.term_length {
            self.rotate_term();
        }
    }

    /// Term length of the log.
    pub fn term_length(&self) -> usize {
        self.p.term_length
    }

    /// Appends a single-frame message (`payload.len() <= max_payload_length`), the hot path of
    /// `ExclusivePublication.offer` (`appendUnfragmentedMessage`): no vectors, no reserved
    /// value and the BEGIN|END flags come from the default header.
    #[inline]
    pub fn append_unfragmented(&mut self, payload: &[u8]) -> AppendOutcome {
        debug_assert!(payload.len() <= self.p.max_payload_length);
        let frame_length = payload.len() + data::HEADER_LENGTH;
        let framed_length = align(frame_length, FRAME_ALIGNMENT);
        let offset = self.term_offset;
        match self.reserve(framed_length) {
            Some(term) => {
                self.p
                    .header_writer
                    .write(&term, offset, frame_length, self.term_id);
                term.put_bytes(offset + data::HEADER_LENGTH, payload)
                    .expect("payload within term");
                if !self.p.header_writer.has_begin_end_flags() {
                    frame_descriptor::set_frame_flags(&term, offset, data::BEGIN_AND_END_FLAGS);
                }
                frame_descriptor::frame_length_ordered(&term, offset, frame_length as i32);
                self.term_offset = offset + framed_length;
                AppendOutcome::Position(self.term_begin_position + self.term_offset as i64)
            }
            None => self.new_position(None),
        }
    }

    /// Appends a message made of `vectors`.
    pub fn append(
        &mut self,
        vectors: &[&[u8]],
        reserved_value_supplier: Option<&mut ReservedValueSupplier<'_>>,
    ) -> Result<AppendOutcome, AppendError> {
        let length = total_length(vectors)?;
        self.p.check_message_length(length)?;
        let framed_length = self.p.framed_length(length);
        let offset = self.term_offset;
        let result = self.reserve(framed_length).map(|term| {
            self.p.write_message(
                &term,
                offset,
                self.term_id,
                vectors,
                length,
                reserved_value_supplier,
            );
            offset + framed_length
        });
        Ok(self.new_position(result))
    }

    /// Claims space for a single-frame message of `length` bytes (`tryClaim`).
    pub fn claim(&mut self, length: usize) -> Result<ClaimOutcome<'a>, AppendError> {
        self.p.check_payload_length(length)?;
        let frame_length = length + data::HEADER_LENGTH;
        let aligned_length = align(frame_length, FRAME_ALIGNMENT);
        let offset = self.term_offset;
        match self.reserve(aligned_length) {
            Some(term) => {
                self.p
                    .header_writer
                    .write(&term, offset, frame_length, self.term_id);
                let claim = BufferClaim::new(term, offset, frame_length);
                match self.new_position(Some(offset + aligned_length)) {
                    AppendOutcome::Position(position) => Ok(ClaimOutcome::Claimed(position, claim)),
                    _ => unreachable!("successful reservation yields a position"),
                }
            }
            None => Ok(match self.new_position(None) {
                AppendOutcome::MaxPositionExceeded => ClaimOutcome::MaxPositionExceeded,
                _ => ClaimOutcome::AdminAction,
            }),
        }
    }

    /// Appends a padding frame with `length` bytes of payload (`appendPadding`).
    pub fn append_padding(&mut self, length: usize) -> Result<AppendOutcome, AppendError> {
        self.p.check_padding_length(length)?;
        let frame_length = length + data::HEADER_LENGTH;
        let aligned_length = align(frame_length, FRAME_ALIGNMENT);
        let offset = self.term_offset;
        let result = self.reserve(aligned_length).map(|term| {
            self.p
                .write_padding(&term, offset, frame_length, self.term_id);
            offset + aligned_length
        });
        Ok(self.new_position(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_agrona::AlignedBuffer;
    use aeron_protocol::logbuffer::{LogMetadata, LOG_META_DATA_LENGTH, TERM_MIN_LENGTH};

    const TERM_LENGTH: usize = TERM_MIN_LENGTH as usize;
    const MTU: i32 = 1408;

    fn new_log(initial_term_id: i32) -> AlignedBuffer {
        let backing = AlignedBuffer::new(3 * TERM_LENGTH + LOG_META_DATA_LENGTH);
        let meta = LogMetadata::new(
            backing
                .buffer()
                .view(3 * TERM_LENGTH, LOG_META_DATA_LENGTH)
                .unwrap(),
        )
        .unwrap();
        meta.set_term_length(TERM_LENGTH as i32);
        meta.set_mtu_length(MTU);
        meta.set_initial_term_id(initial_term_id);
        meta.store_default_frame_header(&default_frame_header(77, 1001));
        meta.initialise_tail_with_term_id(0, initial_term_id);
        for i in 1..PARTITION_COUNT {
            meta.initialise_tail_with_term_id(
                i,
                initial_term_id + i as i32 - PARTITION_COUNT as i32,
            );
        }
        backing
    }

    #[test]
    fn unfragmented_frame_layout() {
        let backing = new_log(5);
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let mut appender = ExclusiveTermAppender::new(log);
        assert_eq!(
            appender.append(&[b"hello"], None).unwrap(),
            AppendOutcome::Position(64)
        );
        let term = log.term(0);
        assert_eq!(term.get_i32(0).unwrap(), 37);
        assert_eq!(term.get_u8(5).unwrap(), data::BEGIN_AND_END_FLAGS);
        assert_eq!(term.get_u16(6).unwrap(), frame_type::DATA);
        assert_eq!(term.get_i32(8).unwrap(), 0);
        assert_eq!(term.get_i32(12).unwrap(), 77);
        assert_eq!(term.get_i32(16).unwrap(), 1001);
        assert_eq!(term.get_i32(20).unwrap(), 5);
        assert_eq!(log.metadata().raw_tail(0), pack_tail(5, 64));
    }

    #[test]
    fn fragments_with_begin_and_end_flags() {
        let backing = new_log(0);
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let appender = ConcurrentTermAppender::new(log);
        let max_payload = appender.max_payload_length();
        let msg = vec![7u8; max_payload * 2 + 10];
        let tail = appender.tail().unwrap();
        let expected = (2 * (max_payload + 32) + align(10 + 32, 32)) as i64;
        assert_eq!(
            appender
                .append(tail.partition_index, &[&msg], None)
                .unwrap(),
            AppendOutcome::Position(expected)
        );
        let term = log.term(0);
        let step = max_payload + 32;
        assert_eq!(term.get_u8(5).unwrap(), data::BEGIN_FLAG);
        assert_eq!(term.get_u8(step + 5).unwrap(), 0);
        assert_eq!(term.get_u8(2 * step + 5).unwrap(), data::END_FLAG);
        assert_eq!(term.get_i32(2 * step).unwrap(), 42);
        assert_eq!(term.get_i32(step + 8).unwrap(), step as i32);
    }

    #[test]
    fn pads_and_rotates_at_end_of_term() {
        let backing = new_log(10);
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let mut appender = ExclusiveTermAppender::new(log);
        let chunk = vec![1u8; 1000];
        let mut position = 0;
        loop {
            match appender.append(&[&chunk], None).unwrap() {
                AppendOutcome::Position(p) => position = p,
                AppendOutcome::AdminAction => break,
                AppendOutcome::MaxPositionExceeded => unreachable!(),
            }
        }
        let term0 = log.term(0);
        let pad_offset = position as usize;
        assert_eq!(
            frame_descriptor::frame_type(&term0, pad_offset),
            frame_type::PAD
        );
        assert_eq!(
            term0.get_i32(pad_offset).unwrap() as usize,
            TERM_LENGTH - pad_offset
        );
        assert_eq!(log.metadata().active_term_count(), 1);
        assert_eq!(term_id(log.metadata().raw_tail(1)), 11);
        assert_eq!(
            appender.append(&[&chunk], None).unwrap(),
            AppendOutcome::Position(TERM_LENGTH as i64 + 1056)
        );

        // Concurrent appender over the same log continues at the exclusive tail.
        let concurrent = ConcurrentTermAppender::new(log);
        assert_eq!(
            concurrent.tail().unwrap().position,
            TERM_LENGTH as i64 + 1056
        );
    }

    #[test]
    fn concurrent_rotation_and_claims() {
        let backing = new_log(-3);
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let appender = ConcurrentTermAppender::new(log);
        let chunk = vec![2u8; appender.max_payload_length()];
        let mut admin = 0;
        let mut last = 0;
        while admin < 2 {
            let tail = appender.tail().unwrap();
            match appender
                .append(tail.partition_index, &[&chunk], None)
                .unwrap()
            {
                AppendOutcome::Position(p) => last = p,
                AppendOutcome::AdminAction => admin += 1,
                AppendOutcome::MaxPositionExceeded => unreachable!(),
            }
        }
        assert!(last > TERM_LENGTH as i64);
        assert_eq!(log.metadata().active_term_count(), 2);

        let tail = appender.tail().unwrap();
        match appender.claim(tail.partition_index, 16).unwrap() {
            ClaimOutcome::Claimed(position, mut claim) => {
                claim.put_bytes(0, b"claimed!");
                claim.set_reserved_value(42);
                assert_eq!(position, tail.position + 64);
                claim.commit();
            }
            other => panic!("{other:?}"),
        }
        let term = log.term(2);
        assert_eq!(term.get_i32(0).unwrap(), 48);
        assert_eq!(term.get_i64(24).unwrap(), 42);
    }

    #[test]
    fn padding_reserved_value_and_errors() {
        let backing = new_log(0);
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let mut appender = ExclusiveTermAppender::new(log);
        assert_eq!(
            appender.append_padding(100).unwrap(),
            AppendOutcome::Position(160)
        );
        assert_eq!(
            frame_descriptor::frame_type(&log.term(0), 0),
            frame_type::PAD
        );

        let mut supplier =
            |_: &AtomicBuffer<'_>, offset: usize, len: usize| (offset * 1000 + len) as i64;
        appender
            .append(&[b"ab", b"cd"], Some(&mut supplier))
            .unwrap();
        assert_eq!(log.term(0).get_i64(160 + 24).unwrap(), 160 * 1000 + 36);
        let mut payload = [0u8; 4];
        log.term(0).get_bytes(160 + 32, &mut payload).unwrap();
        assert_eq!(&payload, b"abcd");

        let too_long = vec![0u8; appender.max_message_length() + 1];
        assert!(matches!(
            appender.append(&[&too_long], None),
            Err(AppendError::MessageTooLong { .. })
        ));
        assert!(matches!(
            appender.claim(MTU as usize),
            Err(AppendError::PayloadTooLong { .. })
        ));

        // Dropping a claim without commit aborts it into padding.
        match appender.claim(8).unwrap() {
            ClaimOutcome::Claimed(_, claim) => drop(claim),
            other => panic!("{other:?}"),
        }
        assert_eq!(
            frame_descriptor::frame_type(&log.term(0), 224),
            frame_type::PAD
        );
        assert_eq!(log.term(0).get_i32(224).unwrap(), 40);
    }
}
