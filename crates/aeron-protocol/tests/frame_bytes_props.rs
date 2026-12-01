mod common;

use aeron_protocol::FrameCodec;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    // Feature: aeron-rust-port, Property 6: For all valid frame byte sequences b, decoding b and then encoding produces a byte sequence equal to b.
    #[test]
    fn frame_bytes_decode_encode_round_trip(bytes in common::any_frame_bytes()) {
        let (frame, consumed) = FrameCodec::decode(&bytes).unwrap();
        prop_assert_eq!(consumed, bytes.len());
        prop_assert_eq!(FrameCodec::to_bytes(&frame), bytes);
    }
}
