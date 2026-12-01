mod common;

use aeron_protocol::FrameCodec;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    // Feature: aeron-rust-port, Property 5: For all valid frame headers h of any frame type, encoding h to bytes and then decoding produces a header equal to h.
    #[test]
    fn frame_header_encode_decode_round_trip(frame in common::any_frame()) {
        let bytes = FrameCodec::to_bytes(&frame);
        prop_assert_eq!(bytes.len(), frame.encoded_length());
        let (decoded, consumed) = FrameCodec::decode(&bytes).unwrap();
        prop_assert_eq!(consumed, bytes.len());
        prop_assert_eq!(decoded, frame);
    }
}
