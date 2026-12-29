//! Purging a recording in progress and truncating a stopped one, checked by replaying them.

use std::path::PathBuf;

use aeron_archive::segment::list_segments;
use archive_purge_example::{
    numbers, purge_to_length, truncate_after, ArchivingDriver, Purged, Writer, MIB, SEGMENT_LENGTH,
};

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        let name = format!("archive-purge-{name}-{}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }

    /// Base positions of the segment files.
    fn segments(&self, recording_id: i64) -> Vec<i64> {
        let segments = list_segments(&self.0.join("archive"), recording_id).unwrap();
        segments.into_iter().map(|s| s.0).collect()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn purging_keeps_the_end_of_a_recording_in_progress() {
    let dir = TestDir::new("purge");
    let driver = ArchivingDriver::launch(&dir.0).unwrap();
    let mut archive = driver.client().unwrap();
    let mut writer = Writer::start(&mut archive).unwrap();
    let id = writer.recording_id;
    let max_length = 2 * MIB;

    while writer.position < MIB {
        writer.write().unwrap();
    }
    assert_eq!(purge_to_length(&mut archive, id, max_length).unwrap(), None);

    while writer.position < 5 * MIB + MIB / 2 {
        writer.write().unwrap();
    }
    while archive.get_recording_position(id).unwrap() < writer.position {
        std::thread::yield_now();
    }
    let purged = purge_to_length(&mut archive, id, max_length).unwrap();
    let expected = Purged {
        start_position: 3 * SEGMENT_LENGTH,
        segments: 3,
    };
    assert_eq!(purged, Some(expected));
    assert_eq!(archive.get_start_position(id).unwrap(), 3 * MIB);
    assert_eq!(dir.segments(id), [3 * MIB, 4 * MIB, 5 * MIB]);
    // Nothing more to delete, and nothing deleted that is not a whole segment.
    assert_eq!(purge_to_length(&mut archive, id, max_length).unwrap(), None);
    assert!(archive.purge_segments(id, 4 * MIB + 32).is_err());
    assert_eq!(dir.segments(id).len(), 3);

    // It goes on recording.
    writer.write().unwrap();
    let written = writer.last;
    writer.finish(&mut archive).unwrap();
    let (first, last) = numbers(&mut archive, id).unwrap();
    assert!(first > 1);
    assert_eq!(last, written);
}

#[test]
fn truncation_deletes_all_after_a_message() {
    let dir = TestDir::new("truncate");
    let driver = ArchivingDriver::launch(&dir.0).unwrap();
    let mut archive = driver.client().unwrap();
    let mut writer = Writer::start(&mut archive).unwrap();
    let id = writer.recording_id;
    let mut kept = (0, 0);
    while writer.position < 3 * MIB {
        writer.write().unwrap();
        if writer.last == 1500 {
            kept = (writer.last, writer.position);
        }
    }
    // Not while it is recorded.
    assert!(truncate_after(&mut archive, id, kept.1).is_err());
    writer.finish(&mut archive).unwrap();

    truncate_after(&mut archive, id, kept.1).unwrap();
    assert_eq!(archive.get_stop_position(id).unwrap(), kept.1);
    assert_eq!(numbers(&mut archive, id).unwrap(), (1, kept.0));
    assert_eq!(dir.segments(id), [0, MIB]);
}
