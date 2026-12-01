//! Reassembly of fragmented messages (`io.aeron.FragmentAssembler`), Req 15.6, 15.7.

use std::collections::HashMap;

use aeron_protocol::frame::{data, FLAGS_FIELD_OFFSET, FRAME_LENGTH_FIELD_OFFSET};
use aeron_protocol::logbuffer::compute_fragmented_frame_length;

use crate::header::Header;

/// Sentinel for "no next term offset expected".
const NULL_TERM_OFFSET: i32 = i32::MIN;

/// Per-session reassembly state (`io.aeron.BufferBuilder`).
#[derive(Debug)]
struct BufferBuilder {
    buffer: Vec<u8>,
    header: [u8; data::HEADER_LENGTH],
    first_frame_length: usize,
    initial_term_id: i32,
    position_bits_to_shift: u32,
    next_term_offset: i32,
}

impl BufferBuilder {
    fn new() -> Self {
        Self {
            buffer: Vec::new(),
            header: [0; data::HEADER_LENGTH],
            first_frame_length: 0,
            initial_term_id: 0,
            position_bits_to_shift: 0,
            next_term_offset: NULL_TERM_OFFSET,
        }
    }

    fn reset(&mut self) {
        self.buffer.clear();
        self.next_term_offset = NULL_TERM_OFFSET;
    }

    fn capture_header(&mut self, header: &Header<'_>) {
        self.header.copy_from_slice(header.bytes());
        self.first_frame_length = header.frame_length() as usize;
        self.initial_term_id = header.initial_term_id();
        self.position_bits_to_shift = header.position_bits_to_shift();
    }

    /// Completes the captured header for the reassembled message: frame length covers the
    /// whole message and the flags gain the END flag of the last fragment.
    fn complete_header(&mut self, last: &Header<'_>) -> usize {
        let fragmented_frame_length = compute_fragmented_frame_length(
            self.buffer.len(),
            self.first_frame_length - data::HEADER_LENGTH,
        );
        self.header[FRAME_LENGTH_FIELD_OFFSET..FRAME_LENGTH_FIELD_OFFSET + 4]
            .copy_from_slice(&((data::HEADER_LENGTH + self.buffer.len()) as i32).to_le_bytes());
        self.header[FLAGS_FIELD_OFFSET] |= last.flags();
        fragmented_frame_length
    }
}

/// Reassembles BEGIN..END fragments per session id and delivers whole messages to a delegate
/// handler. Unfragmented messages are passed through without copying. A middle or end
/// fragment that does not continue the session's message (orphan) is discarded and the
/// session state is reset.
#[derive(Debug)]
pub struct FragmentAssembler<F> {
    delegate: F,
    builders: HashMap<i32, BufferBuilder>,
}

impl<F> FragmentAssembler<F>
where
    F: FnMut(&[u8], &Header<'_>),
{
    /// Creates an assembler delivering complete messages to `delegate`.
    pub fn new(delegate: F) -> Self {
        Self {
            delegate,
            builders: HashMap::new(),
        }
    }

    /// The delegate handler.
    pub fn delegate_mut(&mut self) -> &mut F {
        &mut self.delegate
    }

    /// Feeds one fragment; use as the fragment handler of a poll.
    pub fn on_fragment(&mut self, buffer: &[u8], header: &Header<'_>) {
        let flags = header.flags();
        if flags & data::BEGIN_AND_END_FLAGS == data::BEGIN_AND_END_FLAGS {
            (self.delegate)(buffer, header);
            return;
        }

        if flags & data::BEGIN_FLAG == data::BEGIN_FLAG {
            let builder = self
                .builders
                .entry(header.session_id())
                .or_insert_with(BufferBuilder::new);
            builder.reset();
            builder.capture_header(header);
            builder.buffer.extend_from_slice(buffer);
            builder.next_term_offset = header.next_term_offset();
            return;
        }

        let Some(builder) = self.builders.get_mut(&header.session_id()) else {
            return;
        };
        if header.term_offset() != builder.next_term_offset {
            builder.reset();
            return;
        }
        builder.buffer.extend_from_slice(buffer);
        if flags & data::END_FLAG == data::END_FLAG {
            let fragmented_frame_length = builder.complete_header(header);
            let complete = Header::new(
                &builder.header,
                builder.initial_term_id,
                builder.position_bits_to_shift,
            )
            .with_fragmented_frame_length(fragmented_frame_length);
            (self.delegate)(&builder.buffer, &complete);
            builder.reset();
        } else {
            builder.next_term_offset = header.next_term_offset();
        }
    }

    /// Drops reassembly state for a session (e.g. when its image goes away).
    pub fn free_session_buffer(&mut self, session_id: i32) -> bool {
        self.builders.remove(&session_id).is_some()
    }

    /// Clears all reassembly state.
    pub fn clear(&mut self) {
        self.builders.values_mut().for_each(BufferBuilder::reset);
    }
}
