mod common;

use aeron_client::{
    AppendOutcome, ExclusiveTermAppender, FragmentAssembler, Header, Image, LocalPosition,
};
use aeron_protocol::logbuffer::{position_bits_to_shift, PARTITION_COUNT, TERM_MIN_LENGTH};
use proptest::prelude::*;

const TERM_LENGTH: usize = TERM_MIN_LENGTH as usize;
const MTU: i32 = 1408;
const MAX_MESSAGE_LENGTH: usize = TERM_LENGTH / 8;

fn message() -> impl Strategy<Value = Vec<u8>> {
    // Bias towards a mix of small, MTU-sized and multi-fragment messages.
    prop_oneof![
        prop::collection::vec(any::<u8>(), 0..64),
        prop::collection::vec(any::<u8>(), 1300..1500),
        prop::collection::vec(any::<u8>(), 1500..=MAX_MESSAGE_LENGTH),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: aeron-rust-port, Property 8: For all message sequences written to a Log_Buffer by an ExclusivePublication (including messages larger than the max payload to force fragmentation and term rotation), reading via an Image with a FragmentAssembler returns a message sequence equal to the written sequence.
    #[test]
    fn log_buffer_write_read_round_trip(
        messages in prop::collection::vec(message(), 1..200),
        initial_term_id in any::<i32>(),
        poll_limit in 1usize..20,
    ) {
        let backing = common::new_log(TERM_LENGTH, MTU, initial_term_id);
        let log = common::view(&backing, TERM_LENGTH);
        let bits = position_bits_to_shift(TERM_LENGTH as i32);
        let mut appender = ExclusiveTermAppender::new(log);
        let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "test");

        let mut received: Vec<Vec<u8>> = Vec::new();
        let mut last_position = 0i64;
        let mut assembler = FragmentAssembler::new(|buf: &[u8], header: &Header<'_>| {
            received.push(buf.to_vec());
            last_position = header.position();
        });
        let mut cleaned_term_count = 0i64;

        // Poll and, like the driver, zero terms the reader has fully passed so they can be reused.
        let drain = |assembler: &mut FragmentAssembler<_>, cleaned: &mut i64| {
            image.poll(|b, h| assembler.on_fragment(b, h), poll_limit);
            let reader_term_count = image.position() >> bits;
            while *cleaned < reader_term_count {
                let term = log.term((*cleaned as usize) % PARTITION_COUNT);
                term.set_memory(0, TERM_LENGTH, 0).unwrap();
                *cleaned += 1;
            }
        };

        let mut rotations = 0;
        for msg in &messages {
            loop {
                // Keep the writer within one term of the reader so it never laps unread data.
                while appender.position() - image.position() > TERM_LENGTH as i64 - (MAX_MESSAGE_LENGTH as i64 * 2) {
                    drain(&mut assembler, &mut cleaned_term_count);
                }
                match appender.append(&[msg], None).unwrap() {
                    AppendOutcome::Position(_) => break,
                    AppendOutcome::AdminAction => rotations += 1,
                    AppendOutcome::MaxPositionExceeded => prop_assert!(false, "max position"),
                }
            }
        }
        while image.position() < appender.position() {
            drain(&mut assembler, &mut cleaned_term_count);
        }
        drop(assembler);

        prop_assert_eq!(&received, &messages);
        prop_assert_eq!(last_position, appender.position());
        let total: usize = messages.iter().map(Vec::len).sum();
        if total > 2 * TERM_LENGTH {
            prop_assert!(rotations > 0, "expected term rotation for {} bytes", total);
        }
    }
}
