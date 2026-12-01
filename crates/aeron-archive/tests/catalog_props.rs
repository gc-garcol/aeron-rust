//! Catalog descriptor round trip (Req 18.6).

use std::sync::atomic::{AtomicUsize, Ordering};

use aeron_archive::catalog::{Catalog, Crc32, RecordingDescriptorEntry, DEFAULT_CAPACITY};
use proptest::prelude::*;

static CASE: AtomicUsize = AtomicUsize::new(0);

fn ascii(max: usize) -> impl Strategy<Value = String> {
    prop::collection::vec(32u8..127, 0..max).prop_map(|b| String::from_utf8(b).unwrap())
}

fn descriptor() -> impl Strategy<Value = RecordingDescriptorEntry> {
    (
        (any::<i64>(), any::<i64>(), any::<i64>(), any::<i64>()),
        (
            any::<i32>(),
            any::<i32>(),
            any::<i32>(),
            any::<i32>(),
            any::<i32>(),
            any::<i32>(),
        ),
        (ascii(200), ascii(300), ascii(60)),
    )
        .prop_map(|(t, i, s)| RecordingDescriptorEntry {
            recording_id: 0,
            start_timestamp: t.0,
            stop_timestamp: t.1,
            start_position: t.2,
            stop_position: t.3,
            initial_term_id: i.0,
            segment_file_length: i.1,
            term_buffer_length: i.2,
            mtu_length: i.3,
            session_id: i.4,
            stream_id: i.5,
            stripped_channel: s.0,
            original_channel: s.1,
            source_identity: s.2,
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: aeron-rust-port, Property 14: For all valid Recording_Descriptors d, writing d
    // to the Catalog and then reading it back produces a descriptor equal to d.
    #[test]
    fn catalog_descriptor_round_trip(descriptors in prop::collection::vec(descriptor(), 1..20)) {
        let dir = std::env::temp_dir().join(format!(
            "aeron-catalog-props-{}-{}",
            std::process::id(),
            CASE.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut ids = Vec::new();
        {
            let mut catalog = Catalog::open(&dir, 4096, Some(Box::new(Crc32)), 0).unwrap();
            for d in &descriptors {
                let id = catalog.add_new_recording(d.clone()).unwrap();
                let mut expected = d.clone();
                expected.recording_id = id;
                prop_assert_eq!(catalog.descriptor(id).unwrap(), expected);
                ids.push(id);
            }
        }
        // Read back after reopening (validating checksums).
        let catalog = Catalog::open(&dir, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        let read: Vec<RecordingDescriptorEntry> = catalog.recordings_from(0).collect();
        prop_assert_eq!(read.len(), descriptors.len());
        for ((d, id), r) in descriptors.iter().zip(&ids).zip(&read) {
            let mut expected = d.clone();
            expected.recording_id = *id;
            prop_assert_eq!(r, &expected);
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
