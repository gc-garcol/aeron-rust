use std::sync::atomic::{AtomicUsize, Ordering};

use aeron_agrona::ring_buffer::descriptor::TRAILER_LENGTH;
use aeron_agrona::{AlignedBuffer, ManyToOneRingBuffer, RingBuffer};
use proptest::prelude::*;

/// Encodes `(producer, seq)` followed by `filler` bytes of a deterministic pattern.
fn encode(producer: u32, seq: u32, filler: usize) -> Vec<u8> {
    let mut msg = Vec::with_capacity(8 + filler);
    msg.extend_from_slice(&producer.to_le_bytes());
    msg.extend_from_slice(&seq.to_le_bytes());
    msg.extend((0..filler).map(|i| (producer as usize + seq as usize + i) as u8));
    msg
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: aeron-rust-port, Property 2: For all sets of messages written concurrently by multiple producers, the consumer receives every successfully written message exactly once, and the per-producer order of messages is preserved.
    #[test]
    fn many_to_one_exactly_once_ordered(
        producers in prop::collection::vec(prop::collection::vec(0usize..100, 1..200), 1..5),
        capacity_shift in 10u32..13,
    ) {
        let capacity = 1usize << capacity_shift;
        let backing = AlignedBuffer::new(capacity + TRAILER_LENGTH);
        let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
        let expected_total: usize = producers.iter().map(Vec::len).sum();
        let done = AtomicUsize::new(0);

        let received = std::thread::scope(|scope| {
            for (p, fillers) in producers.iter().enumerate() {
                let done = &done;
                scope.spawn(move || {
                    for (seq, &filler) in fillers.iter().enumerate() {
                        let msg = encode(p as u32, seq as u32, filler);
                        while !ring.write(1 + p as i32, &msg).unwrap() {
                            std::thread::yield_now();
                        }
                    }
                    done.fetch_add(1, Ordering::Release);
                });
            }

            let mut received: Vec<(i32, Vec<u8>)> = Vec::with_capacity(expected_total);
            while received.len() < expected_total {
                let n = ring.read(|t, m| received.push((t, m.to_vec())), usize::MAX);
                if n == 0 {
                    std::thread::yield_now();
                }
            }
            received
        });

        prop_assert_eq!(received.len(), expected_total);
        let mut next_seq = vec![0u32; producers.len()];
        for (msg_type_id, msg) in &received {
            let p = u32::from_le_bytes(msg[0..4].try_into().unwrap());
            let seq = u32::from_le_bytes(msg[4..8].try_into().unwrap());
            prop_assert_eq!(*msg_type_id, 1 + p as i32);
            prop_assert_eq!(seq, next_seq[p as usize], "per-producer order violated");
            let filler = producers[p as usize][seq as usize];
            prop_assert_eq!(msg, &encode(p, seq, filler));
            next_seq[p as usize] += 1;
        }
        for (p, fillers) in producers.iter().enumerate() {
            prop_assert_eq!(next_seq[p] as usize, fillers.len());
        }
        prop_assert_eq!(ring.read(|_, _| {}, usize::MAX), 0);
    }
}
