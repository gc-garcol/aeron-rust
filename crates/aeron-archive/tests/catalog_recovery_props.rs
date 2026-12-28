//! Stop-position recovery after an unclean shutdown (archive-unclean-stop-recovery, Req 1-2).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use aeron_archive::catalog::{
    Catalog, Crc32, RecordingDescriptorEntry, CATALOG_FILE_NAME, DEFAULT_CAPACITY, NULL_VALUE,
};
use aeron_archive::segment::{recover_stop_position, segment_file_name};
use aeron_protocol::frame::{frame_type, FRAME_ALIGNMENT};
use aeron_sbe::archive::RecordingState;
use proptest::prelude::*;

const PAGE: usize = 4096;

static CASE: AtomicUsize = AtomicUsize::new(0);

fn case_dir(name: &str) -> PathBuf {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    let d = std::env::temp_dir().join(format!(
        "aeron-recovery-props-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn align(length: usize) -> usize {
    length.div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT
}

/// A complete frame: data (every byte non-zero) or padding (header only, rest zero).
fn frame(is_padding: bool, length: usize) -> Vec<u8> {
    let fill = if is_padding { 0 } else { 0xAB };
    let mut f = vec![fill; align(length)];
    f[0..4].copy_from_slice(&(length as i32).to_le_bytes());
    let kind = if is_padding {
        frame_type::PAD
    } else {
        frame_type::DATA
    };
    f[6..8].copy_from_slice(&kind.to_le_bytes());
    f
}

/// Recording layout: term and segment lengths, start position, and the highest segment.
#[derive(Debug, Clone)]
struct Layout {
    term: usize,
    segment: usize,
    start_position: i64,
    /// Index of the highest segment file, counted from the start term base.
    segment_index: i64,
    recording_id: i64,
}

impl Layout {
    fn start_term_base(&self) -> i64 {
        self.start_position - (self.start_position & (self.term as i64 - 1))
    }

    fn base(&self) -> i64 {
        self.start_term_base() + self.segment_index * self.segment as i64
    }

    /// Offset in the highest segment file where the walk starts.
    fn walk_start(&self) -> usize {
        if self.segment_index == 0 {
            (self.start_position - self.base()) as usize
        } else {
            0
        }
    }

    /// Writes every segment file; the highest one gets `bytes` from the walk start.
    fn write(&self, dir: &Path, bytes: &[u8], file_length: usize) {
        for index in 0..self.segment_index {
            let base = self.start_term_base() + index * self.segment as i64;
            let lower = frame(false, 256).repeat(self.segment / 256);
            std::fs::write(dir.join(segment_file_name(self.recording_id, base)), lower).unwrap();
        }
        let mut file = vec![0u8; file_length];
        let at = self.walk_start().min(file_length);
        let n = bytes.len().min(file_length - at);
        file[at..at + n].copy_from_slice(&bytes[..n]);
        let name = segment_file_name(self.recording_id, self.base());
        std::fs::write(dir.join(name), file).unwrap();
    }

    fn try_recover(&self, dir: &Path) -> std::io::Result<i64> {
        recover_stop_position(
            dir,
            self.recording_id,
            self.start_position,
            self.term,
            self.segment,
        )
    }

    fn recover(&self, dir: &Path) -> i64 {
        self.try_recover(dir).unwrap()
    }

    fn descriptor(&self) -> RecordingDescriptorEntry {
        RecordingDescriptorEntry {
            start_timestamp: 1000,
            stop_timestamp: NULL_VALUE,
            start_position: self.start_position,
            stop_position: NULL_VALUE,
            initial_term_id: 7,
            segment_file_length: self.segment as i32,
            term_buffer_length: self.term as i32,
            mtu_length: 1408,
            session_id: 3,
            stream_id: 100,
            stripped_channel: "aeron:ipc".into(),
            original_channel: "aeron:ipc".into(),
            source_identity: "aeron:ipc".into(),
            ..Default::default()
        }
    }
}

fn layout() -> impl Strategy<Value = Layout> {
    (16u32..=17, 0u32..=2, 0i64..4, 0usize..2048, 0i64..3).prop_map(
        |(term_shift, segment_shift, start_term, start_slot, segment_index)| {
            let term = 1usize << term_shift;
            let start_offset = (start_slot * FRAME_ALIGNMENT) % term;
            Layout {
                term,
                segment: term << segment_shift,
                start_position: start_term * term as i64 + start_offset as i64,
                segment_index,
                recording_id: 1,
            }
        },
    )
}

/// Complete frames `(is_padding, length)` that fit in `space` bytes.
fn fitting(frames: &[(bool, usize)], space: usize) -> Vec<Vec<u8>> {
    let mut used = 0;
    let mut out = Vec::new();
    for &(is_padding, length) in frames {
        let f = frame(is_padding, length);
        if used + f.len() > space {
            break;
        }
        used += f.len();
        out.push(f);
    }
    out
}

/// Descriptor frames in a catalog file: `(recording id, start, end)` byte ranges.
fn descriptor_frames(catalog: &[u8]) -> Vec<(i64, usize, usize)> {
    let get_i32 = |at: usize| i32::from_le_bytes(catalog[at..at + 4].try_into().unwrap());
    let alignment = get_i32(16) as usize;
    let mut out = Vec::new();
    let mut offset = 32;
    while offset + 32 <= catalog.len() && get_i32(offset) > 0 {
        let end = offset + (32 + get_i32(offset) as usize).div_ceil(alignment) * alignment;
        let id = i64::from_le_bytes(catalog[offset + 48..offset + 56].try_into().unwrap());
        out.push((id, offset, end));
        offset = end;
    }
    out
}

/// What a generated recording looks like before the repair.
#[derive(Debug, Clone)]
enum Kind {
    /// Stopped cleanly at `frames * 64`.
    Stopped(usize),
    /// Left unstopped by a crash after `frames` complete 64-byte frames.
    Unstopped(usize),
    /// DELETED, with segment files and no stop position.
    Deleted(usize),
}

fn kinds() -> impl Strategy<Value = Vec<Kind>> {
    prop::collection::vec(
        prop_oneof![
            (0usize..64).prop_map(Kind::Stopped),
            (0usize..64).prop_map(Kind::Unstopped),
            (0usize..64).prop_map(Kind::Deleted),
        ],
        0..12,
    )
}

fn frames() -> impl Strategy<Value = Vec<(bool, usize)>> {
    prop::collection::vec((prop::bool::weighted(0.2), 32usize..6000), 0..40)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: archive-unclean-stop-recovery, Property 1: Walk equals written frames. For any
    // start position, term length, segment length and sequence of complete frames written from
    // the start offset into the highest segment file, the recovered stop position equals
    // segment base + walk start + sum of aligned frame lengths.
    #[test]
    fn walk_equals_written_frames(layout in layout(), frames in frames()) {
        let dir = case_dir("walk");
        let written = fitting(&frames, layout.segment - layout.walk_start());
        let bytes = written.concat();
        layout.write(&dir, &bytes, layout.segment);
        let expected = layout.base() + (layout.walk_start() + bytes.len()) as i64;
        prop_assert_eq!(layout.recover(&dir), expected);
        let _ = std::fs::remove_dir_all(dir);
    }

    // Feature: archive-unclean-stop-recovery, Property 2: Incomplete fragment refused. For
    // any such sequence followed by a non-padding fragment that straddles a page and has an
    // all-zero page after its first page, recovery fails and the segment file is unchanged.
    #[test]
    fn incomplete_fragment_refused(
        layout in layout(),
        frames in frames(),
        extra_slots in 1usize..256,
    ) {
        let dir = case_dir("torn");
        let start = layout.walk_start();
        let written = fitting(&frames, layout.segment - start);
        let bytes = written.concat();
        let fragment_offset = start + bytes.len();
        let first_page_end = (fragment_offset / PAGE + 1) * PAGE;
        let fragment_length = first_page_end - fragment_offset + extra_slots * FRAME_ALIGNMENT;
        prop_assume!(fragment_offset + fragment_length <= layout.segment);
        // Only the part in the first page reached the disk.
        let mut torn = frame(false, fragment_length);
        torn[first_page_end - fragment_offset..].fill(0);
        layout.write(&dir, &[bytes, torn].concat(), layout.segment);

        let path = dir.join(segment_file_name(layout.recording_id, layout.base()));
        let before = std::fs::read(&path).unwrap();
        let err = layout.try_recover(&dir).unwrap_err();
        prop_assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        prop_assert!(std::fs::read(&path).unwrap() == before);
        let _ = std::fs::remove_dir_all(dir);
    }

    // Feature: archive-unclean-stop-recovery, Property 3: Lower bound. For any recording and
    // any segment contents, including none, garbage or zero-length frames, the recovered stop
    // position is at least start_position, unless the last fragment looks incomplete and
    // recovery refuses it. With no segment file it equals start_position.
    #[test]
    fn lower_bound(
        layout in layout(),
        garbage in prop::collection::vec(any::<u8>(), 0..8192),
        lengths in prop::collection::vec(prop_oneof![Just(0i32), any::<i32>(), 32i32..512], 0..8),
        file_length in 0usize..16384,
    ) {
        let dir = case_dir("bound");
        prop_assert_eq!(layout.recover(&dir), layout.start_position);

        // Garbage bytes, with frame lengths (zero, negative or arbitrary) sprinkled in.
        let mut bytes = garbage;
        for (i, length) in lengths.iter().enumerate() {
            let at = i * 64;
            if at + 4 <= bytes.len() {
                bytes[at..at + 4].copy_from_slice(&length.to_le_bytes());
            }
        }
        layout.write(&dir, &bytes, file_length.min(layout.segment));
        match layout.try_recover(&dir) {
            Ok(position) => prop_assert!(position >= layout.start_position),
            Err(e) => prop_assert_eq!(e.kind(), std::io::ErrorKind::InvalidData),
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    // Feature: archive-unclean-stop-recovery, Property 4: Selective, persisted, idempotent
    // repair. For any catalog with a mix of stopped, unstopped and DELETED recordings,
    // refresh_catalog changes exactly the VALID unstopped ones (stop timestamp = now_ms) and
    // leaves every other descriptor byte-for-byte equal. After reopening, the repaired values
    // are kept, checksums validate, and a second refresh_catalog returns no ids.
    #[test]
    fn selective_persisted_idempotent_repair(kinds in kinds(), now_ms in 1i64..i64::MAX) {
        let dir = case_dir("repair");
        let segment = 64 * 1024;
        let mut catalog = Catalog::open(&dir, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        let mut expected = Vec::new();
        for (id, kind) in kinds.iter().enumerate() {
            let id = id as i64;
            let layout = Layout {
                term: segment,
                segment,
                start_position: 0,
                segment_index: 0,
                recording_id: id,
            };
            prop_assert_eq!(catalog.add_new_recording(layout.descriptor()).unwrap(), id);
            let (Kind::Stopped(n) | Kind::Unstopped(n) | Kind::Deleted(n)) = *kind;
            layout.write(&dir, &frame(false, 64).repeat(n), segment);
            match kind {
                Kind::Stopped(_) => catalog.record_stop(id, (n * 64) as i64, 77).unwrap(),
                Kind::Unstopped(_) => expected.push((id, (n * 64) as i64)),
                Kind::Deleted(_) => catalog.change_state(id, RecordingState::Deleted).unwrap(),
            }
        }
        drop(catalog);
        let before = std::fs::read(dir.join(CATALOG_FILE_NAME)).unwrap();

        let mut catalog = Catalog::open(&dir, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        let repaired = catalog.refresh_catalog(&dir, now_ms).unwrap();
        prop_assert_eq!(&repaired, &expected.iter().map(|(id, _)| *id).collect::<Vec<_>>());
        drop(catalog);

        let after = std::fs::read(dir.join(CATALOG_FILE_NAME)).unwrap();
        prop_assert_eq!(before.len(), after.len());
        prop_assert_eq!(descriptor_frames(&before).len(), kinds.len());
        for (id, start, end) in descriptor_frames(&before) {
            if !repaired.contains(&id) {
                prop_assert_eq!(&before[start..end], &after[start..end], "recording {}", id);
            }
        }
        prop_assert_eq!(&before[..32], &after[..32]);

        // Reopen validates every checksum; the repair is kept and not repeated.
        let mut catalog = Catalog::open(&dir, DEFAULT_CAPACITY, Some(Box::new(Crc32)), 0).unwrap();
        for (id, stop) in &expected {
            let d = catalog.descriptor(*id).unwrap();
            prop_assert_eq!((d.stop_position, d.stop_timestamp), (*stop, now_ms));
        }
        prop_assert!(catalog.refresh_catalog(&dir, now_ms + 1).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    // Feature: archive-unclean-stop-recovery, Property 5: Crash after complete writes equals
    // clean stop. For any recording stopped cleanly at position S, setting its stop position
    // to -1 and running the repair yields stop position S.
    #[test]
    fn crash_after_complete_writes_equals_clean_stop(layout in layout(), frames in frames()) {
        let dir = case_dir("clean");
        let layout = Layout { recording_id: 0, ..layout };
        let bytes = fitting(&frames, layout.segment - layout.walk_start()).concat();
        layout.write(&dir, &bytes, layout.segment);
        let stop = layout.base() + (layout.walk_start() + bytes.len()) as i64;

        let mut catalog = Catalog::open(&dir, DEFAULT_CAPACITY, None, 0).unwrap();
        prop_assert_eq!(catalog.add_new_recording(layout.descriptor()).unwrap(), 0);
        catalog.record_stop(0, stop, 55).unwrap();
        catalog.extend(0).unwrap();
        prop_assert_eq!(catalog.refresh_catalog(&dir, 99).unwrap(), vec![0]);
        let d = catalog.descriptor(0).unwrap();
        prop_assert_eq!((d.stop_position, d.stop_timestamp), (stop, 99));
        let _ = std::fs::remove_dir_all(dir);
    }
}
