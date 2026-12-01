//! CountersManager unit tests (Req 4.1-4.4).

use aeron_agrona::counters::*;
use aeron_agrona::{AlignedBuffer, CachedClock, CountersError, CountersManager};

const NUM_COUNTERS: usize = 4;

fn buffers() -> (AlignedBuffer, AlignedBuffer) {
    (
        AlignedBuffer::new(NUM_COUNTERS * METADATA_LENGTH),
        AlignedBuffer::new(NUM_COUNTERS * COUNTER_LENGTH),
    )
}

#[test]
fn layout_offsets_match_agrona() {
    assert_eq!(TYPE_ID_OFFSET, 4);
    assert_eq!(FREE_FOR_REUSE_DEADLINE_OFFSET, 8);
    assert_eq!(KEY_OFFSET, 16);
    assert_eq!(MAX_KEY_LENGTH, 112);
    assert_eq!(LABEL_OFFSET, 128);
    assert_eq!(FULL_LABEL_LENGTH, 384);
    assert_eq!(MAX_LABEL_LENGTH, 380);
    assert_eq!(METADATA_LENGTH, 512);
    assert_eq!(COUNTER_LENGTH, 128);
    assert_eq!(REGISTRATION_ID_OFFSET, 8);
    assert_eq!(OWNER_ID_OFFSET, 16);
    assert_eq!(REFERENCE_ID_OFFSET, 24);
    assert_eq!(
        (RECORD_UNUSED, RECORD_ALLOCATED, RECORD_RECLAIMED),
        (0, 1, -1)
    );
    assert_eq!(NOT_FREE_TO_REUSE, i64::MAX);
}

#[test]
fn allocate_writes_metadata_with_allocated_state() {
    let (meta, values) = buffers();
    let clock = CachedClock::new();
    let mut manager = CountersManager::new(meta.buffer(), values.buffer(), &clock, 0).unwrap();

    let key = [7u8; 20];
    let id = manager.allocate_with_key(42, &key, "my counter").unwrap();
    assert_eq!(id, 0);

    // Raw bytes at the Agrona offsets.
    let m = meta.buffer();
    assert_eq!(m.get_i32(0).unwrap(), RECORD_ALLOCATED);
    assert_eq!(m.get_i32(TYPE_ID_OFFSET).unwrap(), 42);
    assert_eq!(
        m.get_i64(FREE_FOR_REUSE_DEADLINE_OFFSET).unwrap(),
        NOT_FREE_TO_REUSE
    );
    assert_eq!(m.get_u8(KEY_OFFSET).unwrap(), 7);
    assert_eq!(m.get_u8(KEY_OFFSET + 20).unwrap(), 0);
    assert_eq!(m.get_i32(LABEL_OFFSET).unwrap(), 10);
    let mut label = [0u8; 10];
    m.get_bytes(LABEL_OFFSET + 4, &mut label).unwrap();
    assert_eq!(&label, b"my counter");

    let reader = manager.reader();
    assert_eq!(reader.counter_state(id).unwrap(), RECORD_ALLOCATED);
    assert_eq!(reader.counter_type_id(id).unwrap(), 42);
    assert_eq!(reader.counter_label(id).unwrap(), "my counter");
    assert_eq!(&reader.counter_key(id).unwrap()[..20], &key);

    manager.set_counter_value(id, 99).unwrap();
    manager.set_counter_registration_id(id, 5).unwrap();
    manager.set_counter_owner_id(id, 6).unwrap();
    manager.set_counter_reference_id(id, 8).unwrap();
    let v = values.buffer();
    assert_eq!(v.get_i64(0).unwrap(), 99);
    assert_eq!(v.get_i64(REGISTRATION_ID_OFFSET).unwrap(), 5);
    assert_eq!(v.get_i64(OWNER_ID_OFFSET).unwrap(), 6);
    assert_eq!(v.get_i64(REFERENCE_ID_OFFSET).unwrap(), 8);
    assert_eq!(
        manager.reader().find_by_type_id_and_registration_id(42, 5),
        Some(id)
    );

    let second = manager.allocate("second", 1).unwrap();
    assert_eq!(second, 1);
    assert_eq!(m.get_i32(METADATA_LENGTH).unwrap(), RECORD_ALLOCATED);

    let mut seen = Vec::new();
    manager
        .reader()
        .for_each(|id, type_id, _, label| seen.push((id, type_id, label.to_string())))
        .unwrap();
    assert_eq!(
        seen,
        vec![(0, 42, "my counter".into()), (1, 1, "second".into())]
    );
}

#[test]
fn label_is_truncated_and_ascii_encoded() {
    let (meta, values) = buffers();
    let mut manager =
        CountersManager::new(meta.buffer(), values.buffer(), CachedClock::new(), 0).unwrap();
    let long = "x".repeat(MAX_LABEL_LENGTH + 50);
    let id = manager.allocate(&long, 0).unwrap();
    assert_eq!(
        manager.reader().counter_label(id).unwrap().len(),
        MAX_LABEL_LENGTH
    );

    let id = manager.allocate("café", 0).unwrap();
    assert_eq!(manager.reader().counter_label(id).unwrap(), "caf?");
    manager.append_to_label(id, " suffix").unwrap();
    assert_eq!(manager.reader().counter_label(id).unwrap(), "caf? suffix");

    assert!(matches!(
        manager.allocate_with_key(0, &[0u8; MAX_KEY_LENGTH + 1], "k"),
        Err(CountersError::KeyTooLong { .. })
    ));
}

#[test]
fn free_sets_reclaimed_and_reuses_only_after_timeout() {
    let (meta, values) = buffers();
    let clock = CachedClock::new();
    clock.update(1_000);
    let mut manager = CountersManager::new(meta.buffer(), values.buffer(), &clock, 500).unwrap();

    let a = manager.allocate_with_key(1, &[9u8; 8], "a").unwrap();
    let b = manager.allocate("b", 1).unwrap();
    manager.set_counter_value(a, 123).unwrap();
    manager.set_counter_registration_id(a, 77).unwrap();

    manager.free(a).unwrap();
    let reader = *manager.reader();
    assert_eq!(reader.counter_state(a).unwrap(), RECORD_RECLAIMED);
    assert_eq!(reader.free_for_reuse_deadline(a).unwrap(), 1_500);
    assert_eq!(reader.counter_key(a).unwrap(), [0u8; MAX_KEY_LENGTH]);
    assert_eq!(manager.free(a), Err(CountersError::NotAllocated(a)));

    // Before the deadline a fresh id is used instead of the freed one.
    clock.update(1_499);
    let c = manager.allocate("c", 1).unwrap();
    assert_ne!(c, a);
    assert_eq!(c, 2);

    // At the deadline the freed id is reused and its value record is reset.
    clock.update(1_500);
    let d = manager.allocate("d", 1).unwrap();
    assert_eq!(d, a);
    assert_eq!(reader.counter_state(d).unwrap(), RECORD_ALLOCATED);
    assert_eq!(reader.counter_value(d).unwrap(), 0);
    assert_eq!(
        reader.counter_registration_id(d).unwrap(),
        DEFAULT_REGISTRATION_ID
    );
    assert_eq!(reader.counter_label(d).unwrap(), "d");
    let _ = b;
}

#[test]
fn out_of_capacity_error_when_full() {
    let (meta, values) = buffers();
    let mut manager =
        CountersManager::new(meta.buffer(), values.buffer(), CachedClock::new(), 1_000).unwrap();
    assert_eq!(manager.capacity(), NUM_COUNTERS);
    for i in 0..NUM_COUNTERS {
        assert_eq!(manager.allocate("c", 0).unwrap(), i as i32);
    }
    assert_eq!(manager.available(), 0);
    assert_eq!(
        manager.allocate("overflow", 0),
        Err(CountersError::OutOfCapacity {
            max_counter_id: NUM_COUNTERS as i32 - 1
        })
    );

    // A freed counter still inside its reuse timeout does not free up capacity.
    manager.free(0).unwrap();
    assert_eq!(manager.available(), 0);
    assert!(matches!(
        manager.allocate("overflow", 0),
        Err(CountersError::OutOfCapacity { .. })
    ));
}

#[test]
fn invalid_ids_and_buffers_are_rejected() {
    let (meta, values) = buffers();
    let mut manager =
        CountersManager::new(meta.buffer(), values.buffer(), CachedClock::new(), 0).unwrap();
    assert!(matches!(
        manager.free(NUM_COUNTERS as i32),
        Err(CountersError::InvalidCounterId { .. })
    ));
    assert!(matches!(
        manager.reader().counter_value(-1),
        Err(CountersError::InvalidCounterId { .. })
    ));
    assert_eq!(manager.free(0), Err(CountersError::NotAllocated(0)));

    let small_meta = AlignedBuffer::new(METADATA_LENGTH);
    assert!(matches!(
        CountersManager::new(small_meta.buffer(), values.buffer(), CachedClock::new(), 0),
        Err(CountersError::InvalidBuffers { .. })
    ));
}

#[test]
fn atomic_counter_operations() {
    let (meta, values) = buffers();
    let mut manager =
        CountersManager::new(meta.buffer(), values.buffer(), CachedClock::new(), 0).unwrap();
    let counter = manager.new_counter("atomic", 3).unwrap();
    assert_eq!(counter.increment(), 0);
    assert_eq!(counter.increment_ordered(), 1);
    assert_eq!(counter.get_and_add(10), 2);
    assert!(counter.propose_max_ordered(20));
    assert!(!counter.propose_max_ordered(5));
    assert_eq!(counter.get(), 20);
    assert_eq!(manager.reader().counter_value(counter.id()).unwrap(), 20);
}
