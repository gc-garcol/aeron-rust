//! Term scanning helpers for the read path (`TermReader`, `TermBlockScanner`).

use aeron_agrona::{align, AtomicBuffer};
use aeron_protocol::frame::{data, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::frame_descriptor;

use crate::header::Header;

/// Borrows the header and payload of a committed frame at `frame_offset`.
///
/// The caller must have observed a positive frame length with acquire semantics, which
/// guarantees the frame is fully written; publishers never rewrite a committed frame until
/// the term is recycled three terms later, which flow control prevents while a subscriber
/// position lags behind it.
#[inline]
pub(crate) fn committed_frame<'a>(
    term: &AtomicBuffer<'a>,
    frame_offset: usize,
    frame_length: usize,
) -> (&'a [u8], &'a [u8]) {
    // SAFETY: see the function contract above: the frame `[frame_offset, frame_offset +
    // frame_length)` is committed and immutable while the subscriber position has not passed
    // it; `slice` checks the range is inside the term.
    unsafe {
        (
            term.slice(frame_offset, data::HEADER_LENGTH)
                .expect("frame header within term"),
            term.slice(
                frame_offset + data::HEADER_LENGTH,
                frame_length - data::HEADER_LENGTH,
            )
            .expect("frame payload within term"),
        )
    }
}

/// Reads up to `fragments_limit` fragments starting at `term_offset`, calling `handler` for
/// each non-padding frame. Returns `(fragments_read, resulting_offset)`.
#[inline]
pub fn read<'a, F>(
    term: &AtomicBuffer<'a>,
    term_offset: usize,
    handler: &mut F,
    fragments_limit: usize,
    initial_term_id: i32,
    position_bits_to_shift: u32,
) -> (usize, usize)
where
    F: FnMut(&'a [u8], &Header<'a>),
{
    let capacity = term.capacity();
    let mut fragments_read = 0;
    let mut offset = term_offset;

    while fragments_read < fragments_limit && offset < capacity {
        let frame_length = frame_descriptor::frame_length_volatile(term, offset);
        if frame_length <= 0 {
            break;
        }
        let frame_offset = offset;
        offset += align(frame_length as usize, FRAME_ALIGNMENT);
        if frame_descriptor::is_padding_frame(term, frame_offset) {
            continue;
        }
        fragments_read += 1;
        let (header_bytes, payload) = committed_frame(term, frame_offset, frame_length as usize);
        handler(
            payload,
            &Header::new(header_bytes, initial_term_id, position_bits_to_shift),
        );
    }
    (fragments_read, offset)
}

/// Scans for a contiguous block of complete frames in `[term_offset, limit_offset)`, stopping
/// at padding unless it is the first frame. Returns the resulting offset.
#[inline]
pub fn scan_block(term: &AtomicBuffer<'_>, term_offset: usize, limit_offset: usize) -> usize {
    let mut offset = term_offset;
    while offset < limit_offset {
        let frame_length = frame_descriptor::frame_length_volatile(term, offset);
        if frame_length <= 0 {
            break;
        }
        let aligned_frame_length = align(frame_length as usize, FRAME_ALIGNMENT);
        if frame_descriptor::is_padding_frame(term, offset) {
            if term_offset == offset {
                offset += aligned_frame_length;
            }
            break;
        }
        if offset + aligned_frame_length > limit_offset {
            break;
        }
        offset += aligned_frame_length;
    }
    offset
}
