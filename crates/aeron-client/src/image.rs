//! [`Image`]: the subscriber's view of one publisher's stream (`io.aeron.Image`), Req 15.1-15.4.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use aeron_agrona::{align, AtomicBuffer, AtomicCounter};
use aeron_protocol::frame::{data, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::{
    frame_descriptor, index_by_position, position_bits_to_shift, LogBufferView,
};

use crate::header::{ControlledPollAction, Header};
use crate::term_reader;

/// A position indicator read and advanced by its single owner (subscriber position counter).
pub trait Position {
    /// Current value.
    fn get(&self) -> i64;
    /// Sets the value with release semantics.
    fn set_release(&self, value: i64);
}

impl Position for AtomicCounter<'_> {
    #[inline]
    fn get(&self) -> i64 {
        self.get_weak()
    }

    #[inline]
    fn set_release(&self, value: i64) {
        self.set_ordered(value)
    }
}

/// An in-process position (tests, embedded readers without a counters file).
#[derive(Debug, Default)]
pub struct LocalPosition(AtomicI64);

impl LocalPosition {
    /// Creates a position at `value`.
    pub fn new(value: i64) -> Self {
        Self(AtomicI64::new(value))
    }
}

impl Position for LocalPosition {
    #[inline]
    fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }

    #[inline]
    fn set_release(&self, value: i64) {
        self.0.store(value, Ordering::Release)
    }
}

impl<P: Position + ?Sized> Position for &P {
    fn get(&self) -> i64 {
        (**self).get()
    }

    fn set_release(&self, value: i64) {
        (**self).set_release(value)
    }
}

impl<P: Position + ?Sized> Position for std::sync::Arc<P> {
    fn get(&self) -> i64 {
        (**self).get()
    }

    fn set_release(&self, value: i64) {
        (**self).set_release(value)
    }
}

/// Errors from repositioning an image.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ImagePositionError {
    /// The new position is outside the current term window.
    #[error("{new_position} position out of range {lower}-{upper}")]
    OutOfRange {
        new_position: i64,
        lower: i64,
        upper: i64,
    },
    /// The new position is not frame aligned.
    #[error("{0} position not aligned to FRAME_ALIGNMENT")]
    NotAligned(i64),
}

/// The subscriber's view of one publication (session) on a subscription.
#[derive(Debug)]
pub struct Image<'a, P: Position> {
    log: LogBufferView<'a>,
    subscriber_position: P,
    session_id: i32,
    correlation_id: i64,
    subscription_registration_id: i64,
    join_position: i64,
    initial_term_id: i32,
    position_bits_to_shift: u32,
    term_length_mask: i64,
    source_identity: String,
    is_closed: AtomicBool,
    final_position: AtomicI64,
}

impl<'a, P: Position> Image<'a, P> {
    /// Creates an image over `log` reading from `subscriber_position`.
    pub fn new(
        log: LogBufferView<'a>,
        subscriber_position: P,
        session_id: i32,
        correlation_id: i64,
        subscription_registration_id: i64,
        source_identity: impl Into<String>,
    ) -> Self {
        let term_length = log.term_length();
        let join_position = subscriber_position.get();
        Self {
            initial_term_id: log.metadata().initial_term_id(),
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            term_length_mask: term_length as i64 - 1,
            log,
            subscriber_position,
            session_id,
            correlation_id,
            subscription_registration_id,
            join_position,
            source_identity: source_identity.into(),
            is_closed: AtomicBool::new(false),
            final_position: AtomicI64::new(join_position),
        }
    }

    /// Session id of the publication.
    pub fn session_id(&self) -> i32 {
        self.session_id
    }

    /// Correlation id assigned by the driver.
    pub fn correlation_id(&self) -> i64 {
        self.correlation_id
    }

    /// Registration id of the owning subscription.
    pub fn subscription_registration_id(&self) -> i64 {
        self.subscription_registration_id
    }

    /// Source identity (e.g. sender address).
    pub fn source_identity(&self) -> &str {
        &self.source_identity
    }

    /// Initial term id of the stream.
    pub fn initial_term_id(&self) -> i32 {
        self.initial_term_id
    }

    /// Term buffer length.
    pub fn term_buffer_length(&self) -> usize {
        self.log.term_length()
    }

    /// MTU of the stream.
    pub fn mtu_length(&self) -> i32 {
        self.log.metadata().mtu_length()
    }

    /// Position at which the image was joined.
    pub fn join_position(&self) -> i64 {
        self.join_position
    }

    /// Log buffers of the image.
    pub fn log(&self) -> LogBufferView<'a> {
        self.log
    }

    /// Current subscriber position.
    pub fn position(&self) -> i64 {
        if self.is_closed() {
            return self.final_position.load(Ordering::Acquire);
        }
        self.subscriber_position.get()
    }

    /// Sets the subscriber position, which must be frame aligned and within the current term
    /// window (`Image.position(long)`).
    pub fn set_position(&self, new_position: i64) -> Result<(), ImagePositionError> {
        if self.is_closed() {
            return Ok(());
        }
        let current = self.subscriber_position.get();
        let limit = (current - (current & self.term_length_mask)) + self.term_length_mask + 1;
        if new_position < current || new_position > limit {
            return Err(ImagePositionError::OutOfRange {
                new_position,
                lower: current,
                upper: limit,
            });
        }
        if new_position & (FRAME_ALIGNMENT as i64 - 1) != 0 {
            return Err(ImagePositionError::NotAligned(new_position));
        }
        self.subscriber_position.set_release(new_position);
        Ok(())
    }

    /// `true` once the image has been closed.
    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Acquire)
    }

    /// Marks the image closed (called when the driver reports it unavailable).
    pub fn close(&self) {
        if !self.is_closed.swap(true, Ordering::AcqRel) {
            self.final_position
                .store(self.subscriber_position.get(), Ordering::Release);
        }
    }

    /// End-of-stream position reported by the publisher.
    pub fn end_of_stream_position(&self) -> i64 {
        self.log.metadata().end_of_stream_position()
    }

    /// `true` when the publisher has ended the stream and it has been fully consumed.
    pub fn is_end_of_stream(&self) -> bool {
        if self.is_closed() {
            return self.final_position.load(Ordering::Acquire) >= self.end_of_stream_position();
        }
        self.subscriber_position.get() >= self.end_of_stream_position()
    }

    /// Number of transports actively delivering this stream.
    pub fn active_transport_count(&self) -> i32 {
        self.log.metadata().active_transport_count()
    }

    #[inline]
    fn active_term(&self, position: i64) -> AtomicBuffer<'a> {
        self.log
            .term(index_by_position(position, self.position_bits_to_shift))
    }

    /// Polls up to `fragment_limit` fragments, passing a zero-copy payload slice and header.
    pub fn poll<F>(&self, mut handler: F, fragment_limit: usize) -> usize
    where
        F: FnMut(&[u8], &Header<'_>),
    {
        if self.is_closed() {
            return 0;
        }
        let position = self.subscriber_position.get();
        let term_offset = (position & self.term_length_mask) as usize;
        let term = self.active_term(position);
        let (fragments_read, offset) = term_reader::read(
            &term,
            term_offset,
            &mut |payload, header| handler(payload, header),
            fragment_limit,
            self.initial_term_id,
            self.position_bits_to_shift,
        );
        let new_position = position + (offset - term_offset) as i64;
        if new_position > position {
            self.subscriber_position.set_release(new_position);
        }
        fragments_read
    }

    /// Polls up to `fragment_limit` fragments with flow control over position advancement
    /// via [`ControlledPollAction`] (upstream ABORT / BREAK / COMMIT / CONTINUE semantics).
    pub fn controlled_poll<F>(&self, handler: F, fragment_limit: usize) -> usize
    where
        F: FnMut(&[u8], &Header<'_>) -> ControlledPollAction,
    {
        self.bounded_controlled_poll(handler, i64::MAX, fragment_limit)
    }

    /// Polls fragments up to `limit_position` (`boundedPoll`).
    pub fn bounded_poll<F>(
        &self,
        mut handler: F,
        limit_position: i64,
        fragment_limit: usize,
    ) -> usize
    where
        F: FnMut(&[u8], &Header<'_>),
    {
        self.bounded_controlled_poll(
            |payload, header| {
                handler(payload, header);
                ControlledPollAction::Continue
            },
            limit_position,
            fragment_limit,
        )
    }

    /// Controlled poll bounded by `limit_position` (`boundedControlledPoll`).
    pub fn bounded_controlled_poll<F>(
        &self,
        mut handler: F,
        limit_position: i64,
        fragment_limit: usize,
    ) -> usize
    where
        F: FnMut(&[u8], &Header<'_>) -> ControlledPollAction,
    {
        if self.is_closed() {
            return 0;
        }
        let mut initial_position = self.subscriber_position.get();
        if initial_position >= limit_position {
            return 0;
        }
        let mut initial_offset = (initial_position & self.term_length_mask) as usize;
        let mut offset = initial_offset;
        let term = self.active_term(initial_position);
        let capacity = term.capacity();
        let limit_offset = ((limit_position - initial_position) as i128 + offset as i128)
            .min(capacity as i128) as usize;
        let mut fragments_read = 0;

        while fragments_read < fragment_limit && offset < limit_offset && !self.is_closed() {
            let length = frame_descriptor::frame_length_volatile(&term, offset);
            if length <= 0 {
                break;
            }
            let frame_offset = offset;
            let aligned_length = align(length as usize, FRAME_ALIGNMENT);
            offset += aligned_length;
            if frame_descriptor::is_padding_frame(&term, frame_offset) {
                continue;
            }

            fragments_read += 1;
            let (header_bytes, payload) =
                term_reader::committed_frame(&term, frame_offset, length as usize);
            let header = Header::new(
                header_bytes,
                self.initial_term_id,
                self.position_bits_to_shift,
            );
            match handler(payload, &header) {
                ControlledPollAction::Abort => {
                    fragments_read -= 1;
                    offset -= aligned_length;
                    break;
                }
                ControlledPollAction::Break => break,
                ControlledPollAction::Commit => {
                    initial_position += (offset - initial_offset) as i64;
                    initial_offset = offset;
                    if !self.is_closed() {
                        self.subscriber_position.set_release(initial_position);
                    }
                }
                ControlledPollAction::Continue => {}
            }
        }

        let resulting_position = initial_position + (offset - initial_offset) as i64;
        if resulting_position > initial_position && !self.is_closed() {
            self.subscriber_position.set_release(resulting_position);
        }
        fragments_read
    }

    /// Polls a contiguous block of complete frames (`blockPoll`): `handler(block, session_id,
    /// term_id)`. Returns the number of bytes consumed.
    pub fn block_poll<F>(&self, mut handler: F, block_length_limit: usize) -> usize
    where
        F: FnMut(&[u8], i32, i32),
    {
        if self.is_closed() {
            return 0;
        }
        let position = self.subscriber_position.get();
        let offset = (position & self.term_length_mask) as usize;
        let limit_offset = (offset + block_length_limit).min(self.term_length_mask as usize + 1);
        let term = self.active_term(position);
        let resulting_offset = term_reader::scan_block(&term, offset, limit_offset);
        let length = resulting_offset - offset;
        if length > 0 {
            let term_id = term
                .get_i32(offset + data::TERM_ID_FIELD_OFFSET)
                .expect("frame within term");
            // SAFETY: `scan_block` only includes committed frames (positive lengths read with
            // acquire), which are immutable until the subscriber position passes them.
            let block = unsafe { term.slice(offset, length).expect("block within term") };
            handler(block, self.session_id, term_id);
            if !self.is_closed() {
                self.subscriber_position
                    .set_release(position + length as i64);
            }
        }
        length
    }

    /// Like [`block_poll`](Self::block_poll) but also passes the block's offset within the
    /// log file (`rawPoll`): `handler(file_offset, block, session_id, term_id)`.
    pub fn raw_poll<F>(&self, mut handler: F, block_length_limit: usize) -> usize
    where
        F: FnMut(u64, &[u8], i32, i32),
    {
        if self.is_closed() {
            return 0;
        }
        let position = self.subscriber_position.get();
        let offset = (position & self.term_length_mask) as usize;
        let active_index = index_by_position(position, self.position_bits_to_shift);
        let term = self.log.term(active_index);
        let capacity = term.capacity();
        let limit_offset = (offset + block_length_limit).min(capacity);
        let resulting_offset = term_reader::scan_block(&term, offset, limit_offset);
        let length = resulting_offset - offset;
        if length > 0 {
            let file_offset = (capacity * active_index + offset) as u64;
            let term_id = term
                .get_i32(offset + data::TERM_ID_FIELD_OFFSET)
                .expect("frame within term");
            // SAFETY: as in `block_poll`, the scanned block contains only committed frames.
            let block = unsafe { term.slice(offset, length).expect("block within term") };
            handler(file_offset, block, self.session_id, term_id);
            if !self.is_closed() {
                self.subscriber_position
                    .set_release(position + length as i64);
            }
        }
        length
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::term_appender::{default_frame_header, AppendOutcome, ExclusiveTermAppender};
    use crate::FragmentAssembler;
    use aeron_agrona::AlignedBuffer;
    use aeron_protocol::logbuffer::{
        LogMetadata, LOG_META_DATA_LENGTH, PARTITION_COUNT, TERM_MIN_LENGTH,
    };

    const TERM_LENGTH: usize = TERM_MIN_LENGTH as usize;

    fn new_log() -> AlignedBuffer {
        let backing = AlignedBuffer::new(3 * TERM_LENGTH + LOG_META_DATA_LENGTH);
        let meta = LogMetadata::new(
            backing
                .buffer()
                .view(3 * TERM_LENGTH, LOG_META_DATA_LENGTH)
                .unwrap(),
        )
        .unwrap();
        meta.set_term_length(TERM_LENGTH as i32);
        meta.set_mtu_length(1408);
        meta.set_initial_term_id(0);
        meta.store_default_frame_header(&default_frame_header(9, 10));
        meta.initialise_tail_with_term_id(0, 0);
        for i in 1..PARTITION_COUNT {
            meta.initialise_tail_with_term_id(i, i as i32 - PARTITION_COUNT as i32);
        }
        backing
    }

    #[test]
    fn poll_reassembles_and_advances_position() {
        let backing = new_log();
        let log = LogBufferView::new(backing.buffer(), TERM_LENGTH).unwrap();
        let mut appender = ExclusiveTermAppender::new(log);
        let big = vec![3u8; 3000];
        assert!(matches!(
            appender.append(&[b"small"], None).unwrap(),
            AppendOutcome::Position(_)
        ));
        let AppendOutcome::Position(end) = appender.append(&[&big], None).unwrap() else {
            panic!()
        };

        let image = Image::new(log, LocalPosition::new(0), 9, 1, 2, "src");
        let mut messages = Vec::new();
        let mut assembler = FragmentAssembler::new(|buf: &[u8], h: &Header<'_>| {
            messages.push((buf.to_vec(), h.position(), h.session_id()))
        });
        let fragments = image.poll(|b, h| assembler.on_fragment(b, h), 10);
        drop(assembler);
        assert_eq!(fragments, 4);
        assert_eq!(image.position(), end);
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].0, b"small");
        assert_eq!(messages[1].0, big);
        assert_eq!(messages[1].1, end);
        assert_eq!(messages[1].2, 9);
        assert_eq!(image.poll(|_, _| panic!("no more data"), 10), 0);
    }
}
