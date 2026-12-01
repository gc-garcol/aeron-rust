use aeron_agrona::broadcast::descriptor::{TAIL_INTENT_COUNTER_OFFSET, TRAILER_LENGTH};
use aeron_agrona::{
    AlignedBuffer, BroadcastError, BroadcastReceiver, BroadcastTransmitter, CopyBroadcastReceiver,
};
use proptest::prelude::*;

const CAPACITY: usize = 1024;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: aeron-rust-port, Property 4: For all transmit sequences that overrun a slower receiver, the receiver reports the lapped state and the lapped count is incremented.
    #[test]
    fn slow_receiver_is_lapped(
        lengths in prop::collection::vec(0usize..=CAPACITY / 8, 1..64),
        consumed_before in 0usize..4,
        overrun_laps in 1usize..4,
    ) {
        let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
        let buf = backing.buffer();
        let mut tx = BroadcastTransmitter::new(buf).unwrap();
        let mut rx = BroadcastReceiver::new(buf).unwrap();

        // Optionally let the receiver consume a few messages first so it does not sit at 0.
        for sent in 0..consumed_before as u32 {
            tx.transmit(1, &sent.to_le_bytes()).unwrap();
            prop_assert!(rx.receive_next());
            prop_assert!(rx.validate());
        }
        prop_assert_eq!(rx.lapped_count(), 0);

        // Overrun: transmit until the tail intent has moved at least `overrun_laps`
        // capacities past the receiver's next record.
        let start = buf.get_i64(CAPACITY + TAIL_INTENT_COUNTER_OFFSET).unwrap();
        let target = start + (overrun_laps * CAPACITY) as i64;
        let mut i = 0usize;
        let mut last = Vec::new();
        while buf.get_i64(CAPACITY + TAIL_INTENT_COUNTER_OFFSET).unwrap() < target {
            let len = lengths[i % lengths.len()].max(4);
            let mut msg = vec![(i % 251) as u8; len];
            msg[..4].copy_from_slice(&(i as u32).to_le_bytes());
            tx.transmit(2, &msg).unwrap();
            last = msg;
            i += 1;
        }

        // The receiver reports the lap, increments the count once and resynchronises to the
        // latest message.
        prop_assert!(rx.receive_next());
        prop_assert_eq!(rx.lapped_count(), 1);
        prop_assert!(rx.validate());
        prop_assert_eq!(rx.type_id(), 2);
        prop_assert_eq!(rx.length() as usize, last.len());
        let mut got = vec![0u8; last.len()];
        buf.get_bytes(rx.offset(), &mut got).unwrap();
        prop_assert_eq!(&got, &last);
        prop_assert!(!rx.receive_next());

        // The copy receiver surfaces the lap as an error and counts it too.
        let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
        let buf = backing.buffer();
        let mut tx = BroadcastTransmitter::new(buf).unwrap();
        let mut copy = CopyBroadcastReceiver::new(BroadcastReceiver::new(buf).unwrap());
        let mut j = 0usize;
        while buf.get_i64(CAPACITY + TAIL_INTENT_COUNTER_OFFSET).unwrap() < target - start {
            tx.transmit(3, &vec![1u8; lengths[j % lengths.len()]]).unwrap();
            j += 1;
        }
        prop_assert_eq!(copy.receive(|_, _| {}), Err(BroadcastError::Lapped));
        prop_assert_eq!(copy.receiver().lapped_count(), 1);
    }
}
