//! Frame header view passed to fragment handlers (`io.aeron.logbuffer.Header`).

use aeron_agrona::align;
use aeron_protocol::frame::{data, FLAGS_FIELD_OFFSET, FRAME_ALIGNMENT, TYPE_FIELD_OFFSET};
use aeron_protocol::logbuffer::compute_position;

/// Action returned by controlled fragment handlers (`ControlledFragmentHandler.Action`).
pub use aeron_agrona::ControlledAction as ControlledPollAction;

/// Read-only view of a DATA frame header.
#[derive(Debug, Clone, Copy)]
pub struct Header<'a> {
    bytes: &'a [u8],
    initial_term_id: i32,
    position_bits_to_shift: u32,
    fragmented_frame_length: Option<usize>,
}

impl<'a> Header<'a> {
    /// Wraps the 32 header bytes of a frame.
    pub fn new(bytes: &'a [u8], initial_term_id: i32, position_bits_to_shift: u32) -> Self {
        debug_assert!(bytes.len() >= data::HEADER_LENGTH);
        Self {
            bytes,
            initial_term_id,
            position_bits_to_shift,
            fragmented_frame_length: None,
        }
    }

    pub(crate) fn with_fragmented_frame_length(mut self, length: usize) -> Self {
        self.fragmented_frame_length = Some(length);
        self
    }

    #[inline]
    fn i32_at(&self, offset: usize) -> i32 {
        i32::from_le_bytes(self.bytes[offset..offset + 4].try_into().expect("4 bytes"))
    }

    /// Raw header bytes.
    pub fn bytes(&self) -> &'a [u8] {
        &self.bytes[..data::HEADER_LENGTH]
    }

    /// Initial term id of the stream.
    pub fn initial_term_id(&self) -> i32 {
        self.initial_term_id
    }

    /// Bits to shift to convert term count to position.
    pub fn position_bits_to_shift(&self) -> u32 {
        self.position_bits_to_shift
    }

    /// Frame length including the header.
    #[inline]
    pub fn frame_length(&self) -> i32 {
        self.i32_at(0)
    }

    /// Session id.
    #[inline]
    pub fn session_id(&self) -> i32 {
        self.i32_at(data::SESSION_ID_FIELD_OFFSET)
    }

    /// Stream id.
    #[inline]
    pub fn stream_id(&self) -> i32 {
        self.i32_at(data::STREAM_ID_FIELD_OFFSET)
    }

    /// Term id.
    #[inline]
    pub fn term_id(&self) -> i32 {
        self.i32_at(data::TERM_ID_FIELD_OFFSET)
    }

    /// Term offset of the frame.
    #[inline]
    pub fn term_offset(&self) -> i32 {
        self.i32_at(data::TERM_OFFSET_FIELD_OFFSET)
    }

    /// Frame flags (BEGIN/END/EOS).
    #[inline]
    pub fn flags(&self) -> u8 {
        self.bytes[FLAGS_FIELD_OFFSET]
    }

    /// Frame type.
    #[inline]
    pub fn frame_type(&self) -> u16 {
        u16::from_le_bytes([
            self.bytes[TYPE_FIELD_OFFSET],
            self.bytes[TYPE_FIELD_OFFSET + 1],
        ])
    }

    /// Reserved value.
    #[inline]
    pub fn reserved_value(&self) -> i64 {
        i64::from_le_bytes(
            self.bytes[data::RESERVED_VALUE_OFFSET..data::RESERVED_VALUE_OFFSET + 8]
                .try_into()
                .expect("8 bytes"),
        )
    }

    /// Length the message occupies in the term (fragmented length for reassembled messages).
    #[inline]
    pub fn term_occupancy_length(&self) -> usize {
        self.fragmented_frame_length
            .unwrap_or(self.frame_length().max(0) as usize)
    }

    /// Term offset immediately after this frame (or reassembled message).
    #[inline]
    pub fn next_term_offset(&self) -> i32 {
        align(
            self.term_offset() as usize + self.term_occupancy_length(),
            FRAME_ALIGNMENT,
        ) as i32
    }

    /// Stream position immediately after this frame (or reassembled message).
    #[inline]
    pub fn position(&self) -> i64 {
        compute_position(
            self.term_id(),
            self.next_term_offset(),
            self.position_bits_to_shift,
            self.initial_term_id,
        )
    }
}
