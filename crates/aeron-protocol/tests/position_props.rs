use aeron_protocol::frame::FRAME_ALIGNMENT;
use aeron_protocol::logbuffer::*;
use proptest::prelude::*;

/// Valid (term_length, initial_term_id, term_count, term_offset): term length a power of two
/// in [64 KiB, 1 GiB], a non-negative term count (the term id may wrap around i32), and a
/// frame-aligned offset within the term.
fn valid_inputs() -> impl Strategy<Value = (i32, i32, i32, i32)> {
    (16u32..=30, any::<i32>(), 0i32..=i32::MAX).prop_flat_map(
        |(shift, initial_term_id, term_count)| {
            let term_length = 1i32 << shift;
            let max_frames = term_length / FRAME_ALIGNMENT as i32;
            (
                Just(term_length),
                Just(initial_term_id),
                Just(term_count),
                (0..max_frames).prop_map(|frames| frames * FRAME_ALIGNMENT as i32),
            )
        },
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    // Feature: aeron-rust-port, Property 9: For all valid (termId, termOffset) pairs, computing the Position and then computing back the termId and termOffset returns the original pair.
    #[test]
    fn position_term_round_trip((term_length, initial_term_id, term_count, term_offset) in valid_inputs()) {
        let term_id = initial_term_id.wrapping_add(term_count);
        let bits = position_bits_to_shift(term_length);

        let position = compute_position(term_id, term_offset, bits, initial_term_id);
        // Upstream formula: (termId - initialTermId) * termLength + termOffset.
        prop_assert_eq!(position, term_count as i64 * term_length as i64 + term_offset as i64);

        prop_assert_eq!(compute_term_id_from_position(position, bits, initial_term_id), term_id);
        prop_assert_eq!(compute_term_offset_from_position(position, bits), term_offset);
        prop_assert_eq!(
            compute_term_begin_position(term_id, bits, initial_term_id),
            position - term_offset as i64
        );
        prop_assert_eq!(index_by_position(position, bits), index_by_term(initial_term_id, term_id));
    }
}
