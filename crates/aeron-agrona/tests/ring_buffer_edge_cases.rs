//! Ring buffer edge cases (Req 3.1, 3.3, 3.4).

use aeron_agrona::ring_buffer::descriptor::*;
use aeron_agrona::ring_buffer::record::{HEADER_LENGTH, PADDING_MSG_TYPE_ID};
use aeron_agrona::{
    AlignedBuffer, ManyToOneRingBuffer, OneToOneRingBuffer, RingBuffer, RingBufferError,
};

const CAPACITY: usize = 1024;

#[test]
fn trailer_offsets_match_agrona() {
    // Agrona RingBufferDescriptor with CACHE_LINE_LENGTH = 64.
    assert_eq!(TAIL_POSITION_OFFSET, 128);
    assert_eq!(HEAD_CACHE_POSITION_OFFSET, 256);
    assert_eq!(HEAD_POSITION_OFFSET, 384);
    assert_eq!(CORRELATION_COUNTER_OFFSET, 512);
    assert_eq!(CONSUMER_HEARTBEAT_OFFSET, 640);
    assert_eq!(TRAILER_LENGTH, 768);
    assert_eq!(HEADER_LENGTH, 8);
    assert_eq!(PADDING_MSG_TYPE_ID, -1);
}

#[test]
fn record_and_trailer_bytes_match_agrona_layout() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let buf = backing.buffer();
    let ring = ManyToOneRingBuffer::new(buf).unwrap();

    assert!(ring.write(101, &[1, 2, 3]).unwrap());
    // Record header: length (header + payload, unaligned) then type id.
    assert_eq!(buf.get_i32(0).unwrap(), 11);
    assert_eq!(buf.get_i32(4).unwrap(), 101);
    assert_eq!(buf.get_u8(8).unwrap(), 1);
    // Tail advanced by the aligned record length.
    assert_eq!(buf.get_i64(CAPACITY + TAIL_POSITION_OFFSET).unwrap(), 16);

    assert_eq!(ring.next_correlation_id(), 0);
    assert_eq!(ring.next_correlation_id(), 1);
    assert_eq!(
        buf.get_i64(CAPACITY + CORRELATION_COUNTER_OFFSET).unwrap(),
        2
    );

    ring.set_consumer_heartbeat_time(12345);
    assert_eq!(
        buf.get_i64(CAPACITY + CONSUMER_HEARTBEAT_OFFSET).unwrap(),
        12345
    );

    ring.read(|_, _| {}, 1);
    assert_eq!(buf.get_i64(CAPACITY + HEAD_POSITION_OFFSET).unwrap(), 16);
    // Many-to-one consumer zeroes consumed records.
    assert_eq!(buf.get_i64(0).unwrap(), 0);
}

#[test]
fn oversized_message_is_rejected() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let mpsc = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
    assert_eq!(mpsc.max_msg_length(), CAPACITY / 8);
    let too_long = vec![0u8; mpsc.max_msg_length() + 1];
    assert_eq!(
        mpsc.write(1, &too_long),
        Err(RingBufferError::MessageTooLong {
            length: CAPACITY / 8 + 1,
            max: CAPACITY / 8
        })
    );
    assert!(mpsc.write(1, &too_long[1..]).unwrap());

    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let spsc = OneToOneRingBuffer::new(backing.buffer()).unwrap();
    assert!(matches!(
        spsc.write(1, &too_long),
        Err(RingBufferError::MessageTooLong { .. })
    ));
    assert!(matches!(
        spsc.try_claim(1, too_long.len()),
        Err(RingBufferError::MessageTooLong { .. })
    ));
}

#[test]
fn invalid_type_id_is_rejected() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
    assert_eq!(ring.write(0, b"x"), Err(RingBufferError::InvalidTypeId(0)));
    assert_eq!(
        ring.write(-1, b"x"),
        Err(RingBufferError::InvalidTypeId(-1))
    );
}

#[test]
fn full_buffer_returns_false() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let ring = ManyToOneRingBuffer::new(backing.buffer()).unwrap();
    let msg = vec![7u8; 120]; // 128-byte aligned records
    for _ in 0..CAPACITY / 128 {
        assert!(ring.write(1, &msg).unwrap());
    }
    assert!(!ring.write(1, &msg).unwrap());
    assert!(!ring.write(1, &[]).unwrap());
    assert_eq!(ring.size(), CAPACITY);

    assert_eq!(ring.read(|_, _| {}, 1), 1);
    assert!(ring.write(1, &msg).unwrap());
}

#[test]
fn one_to_one_full_buffer_returns_false() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let ring = OneToOneRingBuffer::new(backing.buffer()).unwrap();
    let msg = vec![7u8; 120];
    let mut written = 0;
    while ring.write(1, &msg).unwrap() {
        written += 1;
    }
    // One-to-one keeps a spare header slot, so it holds one record fewer.
    assert_eq!(written, CAPACITY / 128 - 1);
    assert!(ring.try_claim(1, 120).unwrap().is_none());
}

#[test]
fn invalid_capacity_is_rejected() {
    let backing = AlignedBuffer::new(1000 + TRAILER_LENGTH);
    assert!(matches!(
        ManyToOneRingBuffer::new(backing.buffer()),
        Err(RingBufferError::InvalidCapacity { capacity: 1000, .. })
    ));
    let backing = AlignedBuffer::new(100);
    assert!(matches!(
        OneToOneRingBuffer::new(backing.buffer()),
        Err(RingBufferError::InvalidCapacity { .. })
    ));
}

#[test]
fn wrap_inserts_padding_record() {
    let backing = AlignedBuffer::new(CAPACITY + TRAILER_LENGTH);
    let buf = backing.buffer();
    let ring = ManyToOneRingBuffer::new(buf).unwrap();
    let msg = vec![1u8; 120];
    for _ in 0..7 {
        assert!(ring.write(1, &msg).unwrap());
    }
    assert_eq!(ring.read(|_, _| {}, 7), 7);
    // Advance the tail to 1008 (a 108-byte record aligned to 112).
    assert!(ring.write(1, &[0u8; 100]).unwrap());
    assert_eq!(ring.read(|_, _| {}, 1), 1);
    // Only 16 bytes remain before the end, so a 128-byte record wraps.
    let big = vec![2u8; 120];
    assert!(ring.write(9, &big).unwrap());
    // Padding record covers 1008..1024, the message is written at 0.
    assert_eq!(buf.get_i32(1008).unwrap(), 16);
    assert_eq!(buf.get_i32(1012).unwrap(), PADDING_MSG_TYPE_ID);
    assert_eq!(buf.get_i32(0).unwrap(), 128);
    assert_eq!(buf.get_i32(4).unwrap(), 9);
    assert_eq!(ring.producer_position(), 1008 + 16 + 128);

    // First read consumes only the padding (up to the end of the buffer), the next one the message.
    assert_eq!(ring.read(|_, _| panic!("padding delivered"), 10), 0);
    assert_eq!(ring.consumer_position(), 1024);
    let mut seen = Vec::new();
    assert_eq!(ring.read(|t, m| seen.push((t, m.len())), 10), 1);
    assert_eq!(seen, vec![(9, 120)]);
    assert!(ring.write(1, &big).unwrap());
}
