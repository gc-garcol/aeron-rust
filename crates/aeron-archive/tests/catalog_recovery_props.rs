//! Stop-position recovery after an unclean shutdown (archive-unclean-stop-recovery, Req 2).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use aeron_archive::segment::{recover_stop_position, segment_file_name};
use aeron_protocol::frame::{frame_type, FRAME_ALIGNMENT};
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
            std::fs::write(dir.join(segment_file_name(1, base)), lower).unwrap();
        }
        let mut file = vec![0u8; file_length];
        let at = self.walk_start().min(file_length);
        let n = bytes.len().min(file_length - at);
        file[at..at + n].copy_from_slice(&bytes[..n]);
        std::fs::write(dir.join(segment_file_name(1, self.base())), file).unwrap();
    }

    fn recover(&self, dir: &Path) -> i64 {
        recover_stop_position(dir, 1, self.start_position, self.term, self.segment).unwrap()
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

    // Feature: archive-unclean-stop-recovery, Property 2: Torn fragment excluded. For any such
    // sequence followed by a non-padding fragment that straddles a page and has an all-zero
    // page after its first page, the recovered stop position equals the position before that
    // fragment, and the fragment's bytes on disk are zero afterwards.
    #[test]
    fn torn_fragment_excluded(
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

        prop_assert_eq!(layout.recover(&dir), layout.base() + fragment_offset as i64);
        let file = std::fs::read(dir.join(segment_file_name(1, layout.base()))).unwrap();
        prop_assert_eq!(file.len(), layout.segment);
        prop_assert!(file[fragment_offset..fragment_offset + fragment_length]
            .iter()
            .all(|b| *b == 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    // Feature: archive-unclean-stop-recovery, Property 3: Lower bound. For any recording and
    // any segment contents, including none, garbage or zero-length frames, the recovered stop
    // position is at least start_position. With no segment file it equals start_position.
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
        prop_assert!(layout.recover(&dir) >= layout.start_position);
        let _ = std::fs::remove_dir_all(dir);
    }
}
