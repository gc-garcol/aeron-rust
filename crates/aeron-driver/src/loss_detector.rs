//! Gap detection and NAK scheduling (`io.aeron.driver.LossDetector`, `TermGapScanner`,
//! `TermGapFiller`, delay generators at 1.53.0), Req 13.1, 13.4.

use aeron_agrona::AtomicBuffer;
use aeron_protocol::frame::{data, frame_type, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::frame_descriptor;

use crate::network_publication::align;

/// Generates the delay before acting on a gap or a NAK.
pub trait FeedbackDelayGenerator: Send + std::fmt::Debug {
    /// Delay before the first NAK for a new gap.
    fn generate_delay(&mut self) -> i64;
    /// Delay before re-sending a NAK for a gap that is still open.
    fn retry_delay(&mut self) -> i64;
}

/// Fixed delays (`StaticDelayGenerator`), used for unicast.
#[derive(Debug, Clone)]
pub struct StaticDelayGenerator {
    delay_ns: i64,
    retry_delay_ns: i64,
}

impl StaticDelayGenerator {
    pub fn new(delay_ns: i64, retry_delay_ns: i64) -> Self {
        Self {
            delay_ns,
            retry_delay_ns,
        }
    }
}

impl FeedbackDelayGenerator for StaticDelayGenerator {
    fn generate_delay(&mut self) -> i64 {
        self.delay_ns
    }

    fn retry_delay(&mut self) -> i64 {
        self.retry_delay_ns
    }
}

/// Randomised exponential backoff for multicast so receivers do not all NAK at once
/// (`OptimalMulticastDelayGenerator`).
#[derive(Debug, Clone)]
pub struct OptimalMulticastDelayGenerator {
    max_backoff_ns: f64,
    lambda: f64,
    factor: f64,
    state: u64,
}

impl OptimalMulticastDelayGenerator {
    pub fn new(max_backoff_ns: i64, group_size: i32, seed: u64) -> Self {
        let group_size = group_size.max(1) as f64;
        let lambda = group_size.ln() + 1.0;
        let max_backoff = max_backoff_ns.max(1) as f64;
        Self {
            max_backoff_ns: max_backoff,
            lambda,
            factor: 1.0 / ((lambda.exp() - 1.0) * (max_backoff / lambda)),
            state: seed | 1,
        }
    }

    fn next_f64(&mut self) -> f64 {
        // xorshift64*
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        let x = self.state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        (x >> 11) as f64 / (1u64 << 53) as f64
    }
}

impl FeedbackDelayGenerator for OptimalMulticastDelayGenerator {
    fn generate_delay(&mut self) -> i64 {
        let x = self.next_f64() * self.lambda / self.max_backoff_ns + self.factor;
        let delay = (self.max_backoff_ns / self.lambda) * (x / self.factor).ln();
        delay.clamp(0.0, self.max_backoff_ns) as i64
    }

    fn retry_delay(&mut self) -> i64 {
        self.generate_delay()
    }
}

/// A gap found by [`scan_for_gap`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gap {
    pub term_id: i32,
    pub term_offset: i32,
    pub length: i32,
}

/// Scans `term` from `term_offset` over contiguous frames up to `limit_offset`. Returns the
/// offset where the contiguous region ends and the gap that follows, if any
/// (`TermGapScanner.scanForGap`).
pub fn scan_for_gap(
    term: &AtomicBuffer<'_>,
    term_id: i32,
    term_offset: usize,
    limit_offset: usize,
) -> (usize, Option<Gap>) {
    let mut offset = term_offset;
    while offset < limit_offset {
        let frame_length = frame_descriptor::frame_length_volatile(term, offset);
        if frame_length <= 0 {
            break;
        }
        offset += align(frame_length as usize);
    }
    let gap_begin = offset;
    if offset >= limit_offset {
        return (gap_begin, None);
    }
    let limit = limit_offset.saturating_sub(data::HEADER_LENGTH);
    while offset < limit {
        offset += FRAME_ALIGNMENT;
        if term.get_i32_volatile(offset).unwrap_or(0) != 0 {
            offset -= data::HEADER_LENGTH;
            break;
        }
    }
    let length = (offset - gap_begin) + data::HEADER_LENGTH;
    (
        gap_begin,
        Some(Gap {
            term_id,
            term_offset: gap_begin as i32,
            length: length as i32,
        }),
    )
}

/// Fills a gap with a padding frame so the stream can move on (`TermGapFiller.tryFillGap`).
/// Returns `false` if the gap was filled concurrently.
pub fn fill_gap(
    term: &AtomicBuffer<'_>,
    default_header: &[u8; data::HEADER_LENGTH],
    gap: &Gap,
) -> bool {
    let offset = gap.term_offset as usize;
    if term.get_i32_volatile(offset).unwrap_or(1) != 0 {
        return false;
    }
    let mut header = *default_header;
    header[aeron_protocol::frame::TYPE_FIELD_OFFSET..aeron_protocol::frame::TYPE_FIELD_OFFSET + 2]
        .copy_from_slice(&frame_type::PAD.to_le_bytes());
    header[aeron_protocol::frame::FLAGS_FIELD_OFFSET] = data::BEGIN_AND_END_FLAGS;
    header[data::TERM_OFFSET_FIELD_OFFSET..data::TERM_OFFSET_FIELD_OFFSET + 4]
        .copy_from_slice(&gap.term_offset.to_le_bytes());
    header[data::TERM_ID_FIELD_OFFSET..data::TERM_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&gap.term_id.to_le_bytes());
    term.put_bytes(offset + 4, &header[4..])
        .expect("gap within term");
    frame_descriptor::frame_length_ordered(term, offset, gap.length);
    true
}

/// Outcome of [`LossDetector::on_scan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LossOutcome {
    /// A new gap was activated in this scan.
    pub loss_found: bool,
    /// The active gap's timer expired: send a NAK (or fill it when unreliable).
    pub expired: Option<Gap>,
}

/// Tracks the active gap and its NAK timer (`LossDetector`).
#[derive(Debug)]
pub struct LossDetector {
    delay_generator: Box<dyn FeedbackDelayGenerator>,
    active: Option<Gap>,
    expiry_ns: i64,
}

impl LossDetector {
    pub fn new(delay_generator: Box<dyn FeedbackDelayGenerator>) -> Self {
        Self {
            delay_generator,
            active: None,
            expiry_ns: i64::MAX,
        }
    }

    /// Currently active gap.
    pub fn active_gap(&self) -> Option<Gap> {
        self.active
    }

    /// Processes the gap found by a rebuild scan (`None` when the stream is contiguous up to
    /// the high-water mark).
    pub fn on_scan(&mut self, gap: Option<Gap>, now_ns: i64) -> LossOutcome {
        let Some(gap) = gap else {
            self.active = None;
            self.expiry_ns = i64::MAX;
            return LossOutcome {
                loss_found: false,
                expired: None,
            };
        };
        let mut loss_found = false;
        let same_start = self
            .active
            .is_some_and(|a| a.term_id == gap.term_id && a.term_offset == gap.term_offset);
        if !same_start {
            self.active = Some(gap);
            self.expiry_ns = now_ns + self.delay_generator.generate_delay();
            loss_found = true;
        } else {
            // The gap may have shrunk or grown at its end; NAK what is missing now.
            self.active = Some(gap);
        }
        let mut expired = None;
        if now_ns - self.expiry_ns >= 0 {
            expired = self.active;
            self.expiry_ns = now_ns + self.delay_generator.retry_delay();
        }
        LossOutcome {
            loss_found,
            expired,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_agrona::AlignedBuffer;

    fn frame(term: &AtomicBuffer<'_>, offset: usize, length: i32) {
        frame_descriptor::frame_length_ordered(term, offset, length);
    }

    #[test]
    fn scans_contiguous_frames_then_measures_the_gap() {
        let backing = AlignedBuffer::new(64 * 1024);
        let term = backing.buffer();
        frame(&term, 0, 64);
        frame(&term, 64, 40); // aligned 64
        frame(&term, 256, 64);
        assert_eq!(
            scan_for_gap(&term, 5, 0, 320),
            (
                128,
                Some(Gap {
                    term_id: 5,
                    term_offset: 128,
                    length: 128
                })
            )
        );
        assert_eq!(scan_for_gap(&term, 5, 0, 128), (128, None));
        // Gap to the limit when nothing follows.
        assert_eq!(
            scan_for_gap(&term, 5, 320, 1024).1,
            Some(Gap {
                term_id: 5,
                term_offset: 320,
                length: 704
            })
        );
    }

    #[test]
    fn fill_gap_writes_a_pad_frame() {
        let backing = AlignedBuffer::new(64 * 1024);
        let term = backing.buffer();
        let gap = Gap {
            term_id: 9,
            term_offset: 128,
            length: 256,
        };
        assert!(fill_gap(&term, &[0u8; 32], &gap));
        assert!(frame_descriptor::is_padding_frame(&term, 128));
        assert_eq!(frame_descriptor::frame_length_volatile(&term, 128), 256);
        assert!(!fill_gap(&term, &[0u8; 32], &gap));
        assert_eq!(scan_for_gap(&term, 9, 128, 384), (384, None));
    }

    #[test]
    fn multicast_delays_are_bounded() {
        let mut g = OptimalMulticastDelayGenerator::new(10_000_000, 10, 42);
        for _ in 0..1000 {
            let d = g.generate_delay();
            assert!((0..=10_000_000).contains(&d), "{d}");
        }
    }
}
