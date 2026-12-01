mod common;

use aeron_client::{
    AppendOutcome, ConcurrentTermAppender, FragmentAssembler, Header, Image, LocalPosition,
};
use aeron_protocol::frame::data;
use proptest::prelude::*;

const TERM_LENGTH: usize = 1 << 20; // 1 MiB term: max message length 128 KiB
const MAX_MESSAGE_LENGTH: usize = TERM_LENGTH / 8;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: aeron-rust-port, Property 12: For all messages with lengths from 0 to the max message length, fragmenting the message via the Publication and then reassembling via the FragmentAssembler produces a message equal to the original.
    #[test]
    fn fragment_reassemble_round_trip(
        length in prop_oneof![0usize..2048, 0usize..=MAX_MESSAGE_LENGTH, Just(MAX_MESSAGE_LENGTH)],
        seed in any::<u8>(),
        mtu in prop_oneof![Just(1408i32), Just(4096), Just(8192), (2i32..=256).prop_map(|k| k * 32)],
        // Start part-way into the term so some messages straddle the term end and rotate.
        prefill in 0usize..(TERM_LENGTH / MAX_MESSAGE_LENGTH),
    ) {
        let message: Vec<u8> = (0..length).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect();
        let backing = common::new_log(TERM_LENGTH, mtu, 0);
        let log = common::view(&backing, TERM_LENGTH);
        let appender = ConcurrentTermAppender::new(log);
        let max_payload = appender.max_payload_length();
        prop_assert_eq!(max_payload, mtu as usize - data::HEADER_LENGTH);

        let filler = vec![0u8; MAX_MESSAGE_LENGTH];
        // Framed size depends on the MTU (small MTUs roughly double it), so only prefill while
        // the filler still fits in the first term.
        let framed_filler = appender.framed_length(filler.len()) as i64;
        for _ in 0..prefill {
            let tail = appender.tail().unwrap();
            if tail.position + framed_filler > TERM_LENGTH as i64 {
                break;
            }
            prop_assert!(matches!(appender.append(tail.partition_index, &[&filler], None).unwrap(), AppendOutcome::Position(_)));
        }
        let start = appender.tail().unwrap().position;

        let end = loop {
            let tail = appender.tail().unwrap();
            match appender.append(tail.partition_index, &[&message], None).unwrap() {
                AppendOutcome::Position(p) => break p,
                AppendOutcome::AdminAction => continue,
                AppendOutcome::MaxPositionExceeded => unreachable!(),
            }
        };

        let image = Image::new(log, LocalPosition::new(start), common::SESSION_ID, 1, 2, "test");
        let mut received = Vec::new();
        let mut fragments = 0;
        {
            let mut assembler = FragmentAssembler::new(|buf: &[u8], header: &Header<'_>| {
                received.push((buf.to_vec(), header.position(), header.flags()));
            });
            while image.position() < end {
                fragments += image.poll(|b, h| assembler.on_fragment(b, h), 64);
            }
        }

        prop_assert_eq!(received.len(), 1);
        let (bytes, position, flags) = &received[0];
        prop_assert_eq!(bytes, &message);
        prop_assert_eq!(*position, end);
        prop_assert_eq!(*flags & data::BEGIN_AND_END_FLAGS, data::BEGIN_AND_END_FLAGS);
        let expected_fragments = if length <= max_payload { 1 } else { length.div_ceil(max_payload) };
        prop_assert_eq!(fragments, expected_fragments);
    }
}
