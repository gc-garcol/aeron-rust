use aeron_agrona::AlignedBuffer;
use proptest::prelude::*;

const CAPACITY: usize = 1024;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: aeron-rust-port, Property 1: For all i32/i64 values v and all aligned offsets o within capacity, putting v at o and then getting at o returns v, and the stored bytes are little-endian.
    #[test]
    fn i64_put_get_round_trip(value in any::<i64>(), slot in 0..CAPACITY / 8) {
        let backing = AlignedBuffer::new(CAPACITY);
        let buf = backing.buffer();
        let offset = slot * 8;

        buf.put_i64(offset, value).unwrap();
        prop_assert_eq!(buf.get_i64(offset).unwrap(), value);
        prop_assert_eq!(buf.get_i64_volatile(offset).unwrap(), value);

        buf.put_i64_ordered(offset, value).unwrap();
        prop_assert_eq!(buf.get_i64(offset).unwrap(), value);

        let mut bytes = [0u8; 8];
        buf.get_bytes(offset, &mut bytes).unwrap();
        prop_assert_eq!(bytes, value.to_le_bytes());
    }

    // Feature: aeron-rust-port, Property 1: For all i32/i64 values v and all aligned offsets o within capacity, putting v at o and then getting at o returns v, and the stored bytes are little-endian.
    #[test]
    fn i32_put_get_round_trip(value in any::<i32>(), slot in 0..CAPACITY / 4) {
        let backing = AlignedBuffer::new(CAPACITY);
        let buf = backing.buffer();
        let offset = slot * 4;

        buf.put_i32(offset, value).unwrap();
        prop_assert_eq!(buf.get_i32(offset).unwrap(), value);
        prop_assert_eq!(buf.get_i32_volatile(offset).unwrap(), value);

        buf.put_i32_ordered(offset, value).unwrap();
        prop_assert_eq!(buf.get_i32(offset).unwrap(), value);

        let mut bytes = [0u8; 4];
        buf.get_bytes(offset, &mut bytes).unwrap();
        prop_assert_eq!(bytes, value.to_le_bytes());
    }

    // Feature: aeron-rust-port, Property 1: For all i32/i64 values v and all aligned offsets o within capacity, putting v at o and then getting at o returns v, and the stored bytes are little-endian.
    #[test]
    fn atomic_ops_round_trip(initial in any::<i64>(), delta in any::<i64>(), slot in 0..CAPACITY / 8) {
        let backing = AlignedBuffer::new(CAPACITY);
        let buf = backing.buffer();
        let offset = slot * 8;

        buf.put_i64_volatile(offset, initial).unwrap();
        prop_assert_eq!(buf.get_and_add_i64(offset, delta).unwrap(), initial);
        let sum = initial.wrapping_add(delta);
        prop_assert_eq!(buf.get_i64(offset).unwrap(), sum);
        prop_assert!(buf.compare_and_set_i64(offset, sum, initial).unwrap());
        prop_assert_eq!(buf.get_i64(offset).unwrap(), initial);

        let low = initial as i32;
        buf.put_i32_volatile(offset, low).unwrap();
        prop_assert_eq!(buf.get_and_add_i32(offset, delta as i32).unwrap(), low);
        prop_assert_eq!(buf.get_i32(offset).unwrap(), low.wrapping_add(delta as i32));
    }
}
