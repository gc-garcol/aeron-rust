//! Error conditions for `AtomicBuffer` (Req 2.3, 2.4).

use aeron_agrona::{AlignedBuffer, BufferError};

#[test]
fn plain_access_out_of_bounds() {
    let backing = AlignedBuffer::new(16);
    let buf = backing.buffer();

    assert_eq!(
        buf.get_i64(9),
        Err(BufferError::OutOfBounds {
            index: 9,
            length: 8,
            capacity: 16
        })
    );
    assert!(matches!(
        buf.put_i32(13, 1),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.get_u8(16),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.put_bytes(10, &[0u8; 7]),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.get_bytes(usize::MAX, &mut [0u8; 2]),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.set_memory(1, 16, 0),
        Err(BufferError::OutOfBounds { .. })
    ));
    // Last valid positions still work.
    buf.put_i64(8, 1).unwrap();
    buf.put_u8(15, 1).unwrap();
}

#[test]
fn atomic_access_out_of_bounds() {
    let backing = AlignedBuffer::new(16);
    let buf = backing.buffer();

    assert!(matches!(
        buf.get_i64_volatile(16),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.put_i64_ordered(16, 0),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.compare_and_set_i32(16, 0, 1),
        Err(BufferError::OutOfBounds { .. })
    ));
    assert!(matches!(
        buf.get_and_add_i64(24, 1),
        Err(BufferError::OutOfBounds { .. })
    ));
}

#[test]
fn view_out_of_bounds() {
    let backing = AlignedBuffer::new(16);
    let buf = backing.buffer();

    assert!(matches!(
        buf.view(8, 9),
        Err(BufferError::OutOfBounds { .. })
    ));
    let sub = buf.view(8, 8).unwrap();
    assert!(matches!(
        sub.get_i64(1),
        Err(BufferError::OutOfBounds { .. })
    ));
}

#[test]
fn misaligned_atomic_access() {
    let backing = AlignedBuffer::new(64);
    let buf = backing.buffer();

    assert_eq!(
        buf.get_i64_volatile(4),
        Err(BufferError::Misaligned {
            index: 4,
            alignment: 8
        })
    );
    assert!(matches!(
        buf.put_i64_ordered(1, 0),
        Err(BufferError::Misaligned { .. })
    ));
    assert!(matches!(
        buf.compare_and_set_i64(12, 0, 1),
        Err(BufferError::Misaligned { .. })
    ));
    assert!(matches!(
        buf.get_and_add_i64(2, 1),
        Err(BufferError::Misaligned { .. })
    ));
    assert!(matches!(
        buf.get_i32_volatile(2),
        Err(BufferError::Misaligned { .. })
    ));
    assert!(matches!(
        buf.put_i32_ordered(3, 0),
        Err(BufferError::Misaligned { .. })
    ));
    assert!(matches!(
        buf.get_and_add_i32(5, 1),
        Err(BufferError::Misaligned { .. })
    ));

    // Plain access has no alignment requirement.
    buf.put_i64(3, 77).unwrap();
    assert_eq!(buf.get_i64(3).unwrap(), 77);

    // Alignment is checked against the absolute address: a view at an odd offset
    // misaligns index 0.
    let shifted = buf.view(4, 32).unwrap();
    assert!(matches!(
        shifted.get_i64_volatile(0),
        Err(BufferError::Misaligned { .. })
    ));
    shifted.get_i64_volatile(4).unwrap();
}
