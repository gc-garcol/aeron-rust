//! The client loop of every latency benchmark: sends messages, matches their echoes and records
//! round-trip times. The transport and the cluster are measured by this same code, through a
//! [`Port`].
//!
//! [`Load`] decides when messages are sent: [`Load::Window`] measures round trips (window 1 is
//! ping-pong) or the highest throughput (large window); [`Load::Rate`] measures latency under a
//! fixed load, from the time a message was due, so a stall counts for every message it delayed
//! (no coordinated omission).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Shortest payload: the command's sequence number.
pub const MIN_PAYLOAD_LENGTH: usize = 8;
/// A run fails when no echo arrives for this long.
const STALL_TIMEOUT: Duration = Duration::from_secs(15);

/// Reported percentiles: label, and the fraction as numerator and denominator.
pub const PERCENTILES: [(&str, u64, u64); 9] = [
    ("p50", 1, 2),
    ("p90", 9, 10),
    ("p99", 99, 100),
    ("p99.9", 999, 1_000),
    ("p99.99", 9_999, 10_000),
    ("p99.999", 99_999, 100_000),
    ("p99.9999", 999_999, 1_000_000),
    ("p99.99999", 9_999_999, 10_000_000),
    ("max", 1, 1),
];

/// Exact latency distribution of a run, in nanoseconds.
#[derive(Debug, Clone)]
pub struct Distribution {
    sorted: Vec<u64>,
}

impl Distribution {
    pub fn new(mut samples: Vec<u64>) -> Self {
        samples.sort_unstable();
        Self { sorted: samples }
    }

    /// All latencies, shortest first.
    pub fn samples(&self) -> &[u64] {
        &self.sorted
    }

    pub fn count(&self) -> usize {
        self.sorted.len()
    }

    /// Nearest-rank percentile `numerator / denominator`. `None` with fewer than `denominator`
    /// samples: the value would only repeat the maximum.
    pub fn percentile(&self, numerator: u64, denominator: u64) -> Option<u64> {
        let count = self.sorted.len() as u64;
        if count < denominator.max(1) {
            return None;
        }
        let rank = (u128::from(count) * u128::from(numerator)).div_ceil(u128::from(denominator));
        Some(self.sorted[(rank as usize).max(1) - 1])
    }

    pub fn mean(&self) -> f64 {
        let sum: u128 = self.sorted.iter().map(|&s| u128::from(s)).sum();
        sum as f64 / self.sorted.len().max(1) as f64
    }

    pub fn min(&self) -> Option<u64> {
        self.sorted.first().copied()
    }

    /// Population standard deviation, in nanoseconds.
    pub fn std_dev(&self) -> f64 {
        let mean = self.mean();
        let squares: f64 = self.sorted.iter().map(|&s| (s as f64 - mean).powi(2)).sum();
        (squares / self.sorted.len().max(1) as f64).sqrt()
    }
}

/// When the client sends commands.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Load {
    /// As soon as fewer than this many commands are unanswered.
    Window(usize),
    /// This many commands per second, whether or not earlier ones were answered.
    Rate(f64),
}

/// What to run.
#[derive(Debug, Clone, Copy)]
pub struct Run {
    pub load: Load,
    pub warmup: usize,
    pub commands: usize,
    pub payload_length: usize,
}

/// Result of a [`Run`].
#[derive(Debug, Clone)]
pub struct Report {
    pub latency: Distribution,
    /// Echoed commands per second, after the warmup.
    pub commands_per_sec: f64,
}

/// What the messages go through.
pub trait Port {
    /// Sends a message. `false`: back pressured, to be tried again.
    fn offer(&mut self, payload: &[u8]) -> Result<bool, String>;
    /// Passes received echoes to `echoes`; returns how many.
    fn poll(&mut self, echoes: &mut Echoes) -> usize;
    /// Called when there was nothing to send or receive.
    fn idle(&mut self);
}

/// Matches echoes to the commands sent, which come back in order.
pub struct Echoes {
    /// Start time of each unanswered command, oldest first.
    unanswered: VecDeque<Instant>,
    received: usize,
    warmup: usize,
    warmed_up_at: Instant,
    last_at: Instant,
    samples: Vec<u64>,
    error: Option<String>,
}

impl Echoes {
    pub fn on_echo(&mut self, payload: &[u8]) {
        let now = Instant::now();
        let sequence = payload
            .first_chunk::<MIN_PAYLOAD_LENGTH>()
            .map(|b| u64::from_le_bytes(*b));
        let expected = self.received as u64;
        match self.unanswered.pop_front() {
            Some(start) if sequence == Some(expected) => {
                if self.received >= self.warmup {
                    self.samples.push((now - start).as_nanos() as u64);
                }
            }
            _ => {
                self.error.get_or_insert(format!(
                    "expected the echo of command {expected}, got {sequence:?}"
                ));
            }
        }
        self.received += 1;
        self.last_at = now;
        if self.received == self.warmup {
            self.warmed_up_at = now;
        }
    }

    /// Ends the run with this error.
    pub fn fail(&mut self, error: String) {
        self.error.get_or_insert(error);
    }
}

/// Runs a load. Fails when an echo is lost or out of order.
pub fn drive(port: &mut impl Port, run: Run) -> Result<Report, String> {
    assert!(run.payload_length >= MIN_PAYLOAD_LENGTH);
    assert!(run.commands > 0);
    match run.load {
        Load::Window(window) => assert!(window > 0),
        Load::Rate(rate) => assert!(rate.is_finite() && rate > 0.0),
    }
    let total = run.warmup + run.commands;
    let begin = Instant::now();
    let mut echoes = Echoes {
        unanswered: VecDeque::new(),
        received: 0,
        warmup: run.warmup,
        warmed_up_at: begin,
        last_at: begin,
        samples: Vec::with_capacity(run.commands),
        error: None,
    };
    let mut payload = vec![0u8; run.payload_length];
    let mut sent = 0usize;
    // Start time of the next command while the ingress is back pressured.
    let mut blocked_since: Option<Instant> = None;
    while echoes.received < total {
        // One message, then a poll: a burst after a stall does not hold up the echoes.
        let mut work = 0;
        let now = Instant::now();
        let start = match run.load {
            _ if sent == total => None,
            Load::Window(window) if echoes.unanswered.len() < window => {
                Some(*blocked_since.get_or_insert(now))
            }
            Load::Window(_) => None,
            Load::Rate(rate) => Some(begin + Duration::from_secs_f64(sent as f64 / rate)),
        };
        if let Some(start) = start.filter(|&start| start <= now) {
            payload[..MIN_PAYLOAD_LENGTH].copy_from_slice(&(sent as u64).to_le_bytes());
            if port.offer(&payload)? {
                blocked_since = None;
                echoes.unanswered.push_back(start);
                sent += 1;
                work = 1;
            }
        }
        work += port.poll(&mut echoes);
        if let Some(e) = echoes.error.take() {
            return Err(e);
        }
        if work == 0 {
            if echoes.last_at.elapsed() >= STALL_TIMEOUT {
                return Err(format!(
                    "no echo for {STALL_TIMEOUT:?}: sent {sent}, received {} of {total}",
                    echoes.received
                ));
            }
            port.idle();
        }
    }
    let elapsed = echoes.last_at - echoes.warmed_up_at;
    Ok(Report {
        commands_per_sec: run.commands as f64 / elapsed.as_secs_f64(),
        latency: Distribution::new(echoes.samples),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_are_nearest_rank_and_need_enough_samples() {
        let d = Distribution::new((1..=1000).rev().collect());
        assert_eq!(d.percentile(1, 2), Some(500));
        assert_eq!(d.percentile(99, 100), Some(990));
        assert_eq!(d.percentile(999, 1_000), Some(999));
        assert_eq!(d.percentile(9_999, 10_000), None);
        assert_eq!(d.percentile(1, 1), Some(1000));
        assert_eq!(d.mean(), 500.5);
        assert_eq!(Distribution::new(Vec::new()).percentile(1, 1), None);
    }

    #[test]
    fn standard_deviation_and_minimum() {
        let d = Distribution::new(vec![9, 2, 4, 5, 4, 7, 4, 5]);
        assert_eq!(d.mean(), 5.0);
        assert_eq!(d.std_dev(), 2.0);
        assert_eq!(d.min(), Some(2));
        let empty = Distribution::new(Vec::new());
        assert_eq!((empty.std_dev(), empty.min()), (0.0, None));
    }
}
