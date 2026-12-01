use aeron_agrona::ring_buffer::descriptor::TRAILER_LENGTH;
use aeron_agrona::{AlignedBuffer, OneToOneRingBuffer, RingBuffer};
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: aeron-rust-port, Property 3: For all valid message sequences written to the one-to-one ring buffer, the sequence read by the consumer equals the written sequence, with order preserved.
    #[test]
    fn one_to_one_round_trip(
        messages in prop::collection::vec((1i32..1000, prop::collection::vec(any::<u8>(), 0..128)), 0..300),
        read_limit in 1usize..16,
    ) {
        let capacity = 1024;
        let backing = AlignedBuffer::new(capacity + TRAILER_LENGTH);
        let ring = OneToOneRingBuffer::new(backing.buffer()).unwrap();

        let mut received = Vec::with_capacity(messages.len());
        let mut pending = messages.iter();
        let mut next = pending.next();
        while let Some((msg_type_id, payload)) = next {
            if ring.write(*msg_type_id, payload).unwrap() {
                next = pending.next();
            } else {
                // Full: drain some to make room, exercising wrap-around and padding.
                ring.read(|t, m| received.push((t, m.to_vec())), read_limit);
            }
        }
        // A read that only consumes padding returns 0, so drain by position, not count.
        while ring.consumer_position() < ring.producer_position() {
            ring.read(|t, m| received.push((t, m.to_vec())), read_limit);
        }

        prop_assert_eq!(received, messages);
    }
}
