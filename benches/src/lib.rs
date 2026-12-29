//! Benchmarks: `EmbeddedPingPong` and `EmbeddedThroughput` equivalents (Req 27.1-27.3).
//!
//! Both run an embedded Rust media driver in DEDICATED mode with no-op sender/receiver and
//! backoff conductor idle strategies (as upstream `EmbeddedPingPong`) over IPC; clients
//! busy-spin. The C baseline uses the same driver settings. Results are written to
//! `target/bench-results/<name>.toml` and compared with a C baseline for the current host
//! when `benches/baseline/<host>.toml` exists (Assumption A2): p99 latency must be at most
//! 120% of C and throughput at least 80% of C. Produce a baseline with
//! `cargo run --release -p aeron-benches --bin c_baseline`.
//!
//! [`cluster`] measures a 3-member cluster end to end, [`transport`] IPC and UDP between
//! processes; they have no baseline. The `suite` benchmark repeats both and keeps the raw results.

pub mod cluster;
pub mod drive;
pub mod process;
pub mod transport;

#[path = "../../test-support/free_port.rs"]
mod ports;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_agrona::{BusySpinIdleStrategy, IdleStrategy};
use aeron_client::{Aeron, Context, OfferResult};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

/// Message length used by both benchmarks.
pub const MESSAGE_LENGTH: usize = 32;
/// Max allowed p99 latency relative to C (Req 27.2).
pub const MAX_P99_RATIO: f64 = 1.20;
/// Min required throughput relative to C (Req 27.3).
pub const MIN_THROUGHPUT_RATIO: f64 = 0.80;

/// Workspace root.
pub fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

/// Host name used to key baselines.
pub fn host_name() -> String {
    std::process::Command::new("hostname")
        .arg("-s")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".into())
}

/// An embedded Rust driver tuned for benchmarking.
pub struct EmbeddedDriver {
    pub driver: MediaDriver,
    pub dir: PathBuf,
}

impl EmbeddedDriver {
    pub fn launch(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("aeron-bench-{name}-{}", std::process::id()));
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, dir.to_str().expect("utf-8 temp dir"))
            .set(prop::THREADING_MODE, "DEDICATED")
            .set(prop::CONDUCTOR_IDLE_STRATEGY, "backoff")
            .set(prop::SENDER_IDLE_STRATEGY, "noop")
            .set(prop::RECEIVER_IDLE_STRATEGY, "noop")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "16m");
        let config = DriverConfig::from_properties(&props).expect("valid bench config");
        let driver = MediaDriver::launch(config).expect("driver launch");
        Self { driver, dir }
    }

    pub fn client(&self) -> Aeron {
        let mut ctx = Context::new(&self.dir);
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).expect("client connect")
    }
}

impl Drop for EmbeddedDriver {
    fn drop(&mut self) {
        self.driver.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Latency percentiles in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Latency {
    pub count: usize,
    pub p50_ns: u64,
    pub p90_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub max_ns: u64,
}

impl Latency {
    pub fn from_samples(mut samples: Vec<u64>) -> Self {
        samples.sort_unstable();
        let at = |p: f64| samples[((samples.len() as f64 * p) as usize).min(samples.len() - 1)];
        Self {
            count: samples.len(),
            p50_ns: at(0.50),
            p90_ns: at(0.90),
            p99_ns: at(0.99),
            p999_ns: at(0.999),
            max_ns: *samples.last().expect("samples"),
        }
    }
}

fn wait_connected(connected: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !connected() {
        assert!(Instant::now() < deadline, "not connected");
        std::thread::yield_now();
    }
}

/// `EmbeddedPingPong`: round-trip latency of `MESSAGE_LENGTH`-byte messages over IPC,
/// ping on stream 1001 and pong on stream 1002.
pub fn run_ping_pong(warmup: usize, messages: usize) -> Latency {
    let driver = EmbeddedDriver::launch("ping-pong");
    let aeron = driver.client();
    let ping_sub = aeron.add_subscription("aeron:ipc", 1001).expect("ping sub");
    let pong_pub = aeron
        .add_exclusive_publication("aeron:ipc", 1002)
        .expect("pong pub");
    let mut ping_pub = aeron
        .add_exclusive_publication("aeron:ipc", 1001)
        .expect("ping pub");
    let pong_sub = aeron.add_subscription("aeron:ipc", 1002).expect("pong sub");
    wait_connected(|| ping_pub.is_connected() && pong_pub.is_connected());

    // Like cping/cpong, both sides poll their image directly.
    while ping_sub.image_count() == 0 || pong_sub.image_count() == 0 {
        std::thread::yield_now();
    }
    let ping_image = Arc::clone(&ping_sub.images()[0]);
    let pong_image = Arc::clone(&pong_sub.images()[0]);
    let running = Arc::new(AtomicBool::new(true));
    let pong_running = Arc::clone(&running);
    let pong = std::thread::spawn(move || {
        let _keep = ping_sub;
        let mut pong_pub = pong_pub;
        // Busy-spin idle strategy, as the upstream samples.
        let mut idle = BusySpinIdleStrategy;
        while pong_running.load(Ordering::Acquire) {
            let fragments = ping_image.poll(
                |b, _| {
                    while !matches!(pong_pub.offer(b), Ok(OfferResult::Position(_))) {
                        BusySpinIdleStrategy.idle();
                    }
                },
                16,
            );
            idle.idle_work(fragments as i32);
        }
    });

    let mut buffer = [0u8; MESSAGE_LENGTH];
    let mut samples = Vec::with_capacity(messages);
    for i in 0..warmup + messages {
        let start = Instant::now();
        buffer[..8].copy_from_slice(&(i as u64).to_le_bytes());
        while !matches!(ping_pub.offer(&buffer), Ok(OfferResult::Position(_))) {
            BusySpinIdleStrategy.idle();
        }
        while pong_image.poll(|_, _| {}, 1) == 0 {
            BusySpinIdleStrategy.idle();
        }
        if i >= warmup {
            samples.push(start.elapsed().as_nanos() as u64);
        }
    }
    running.store(false, Ordering::Release);
    pong.join().expect("pong thread");
    Latency::from_samples(samples)
}

/// `EmbeddedThroughput`: messages per second of `MESSAGE_LENGTH`-byte messages over IPC,
/// measured at the publisher like the C `streaming_exclusive_publisher` sample.
pub fn run_throughput(messages: u64) -> f64 {
    let driver = EmbeddedDriver::launch("throughput");
    let aeron = driver.client();
    let subscription = aeron.add_subscription("aeron:ipc", 1001).expect("sub");
    let mut publication = aeron
        .add_exclusive_publication("aeron:ipc", 1001)
        .expect("pub");
    wait_connected(|| publication.is_connected());
    let received = Arc::new(AtomicU64::new(0));
    let sub_received = Arc::clone(&received);
    let consumer = std::thread::spawn(move || {
        let mut count = 0u64;
        let mut idle = BusySpinIdleStrategy;
        while count < messages {
            let fragments = subscription.poll(|_, _| {}, 256);
            count += fragments as u64;
            idle.idle_work(fragments as i32);
        }
        sub_received.store(count, Ordering::Release);
    });
    let buffer = [7u8; MESSAGE_LENGTH];
    let start = Instant::now();
    let mut sent = 0u64;
    while sent < messages {
        if matches!(publication.offer(&buffer), Ok(OfferResult::Position(_))) {
            sent += 1;
        } else {
            std::hint::spin_loop();
        }
    }
    let elapsed = start.elapsed();
    consumer.join().expect("consumer thread");
    assert_eq!(received.load(Ordering::Acquire), messages);
    messages as f64 / elapsed.as_secs_f64()
}

/// C baseline for a host (`benches/baseline/<host>.toml`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Baseline {
    pub ping_pong_p99_ns: u64,
    pub throughput_msgs_per_sec: f64,
}

/// Path of the baseline for `host`.
pub fn baseline_path(host: &str) -> PathBuf {
    workspace_root()
        .join("benches")
        .join("baseline")
        .join(format!("{host}.toml"))
}

fn toml_value<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.lines().find_map(|l| {
        let (k, v) = l.split_once('=')?;
        (k.trim() == key).then(|| v.trim())
    })
}

impl Baseline {
    /// Loads the baseline of the current host, if committed.
    pub fn load_for_host() -> Option<Self> {
        Self::load(&baseline_path(&host_name()))
    }

    pub fn load(path: &Path) -> Option<Self> {
        let text = std::fs::read_to_string(path).ok()?;
        Some(Self {
            ping_pong_p99_ns: toml_value(&text, "ping_pong_p99_ns")?.parse().ok()?,
            throughput_msgs_per_sec: toml_value(&text, "throughput_msgs_per_sec")?.parse().ok()?,
        })
    }

    pub fn to_toml(&self, host: &str) -> String {
        format!(
            "# C baseline measured with the upstream 1.53.0 C driver and samples (cping/cpong,\n\
             # streaming_exclusive_publisher/rate_subscriber), IPC, 32-byte messages, DEDICATED with\n\
             # busy-spin sender/receiver and backoff conductor, best of three runs.\n\
             host = \"{host}\"\n\
             ping_pong_p99_ns = {}\n\
             throughput_msgs_per_sec = {:.0}\n",
            self.ping_pong_p99_ns, self.throughput_msgs_per_sec
        )
    }
}

/// Checks a p99 against the baseline (Req 27.2).
pub fn check_latency(latency: &Latency, baseline: &Baseline) -> Result<f64, String> {
    let ratio = latency.p99_ns as f64 / baseline.ping_pong_p99_ns.max(1) as f64;
    if ratio <= MAX_P99_RATIO {
        Ok(ratio)
    } else {
        Err(format!(
            "p99 {} ns is {:.0}% of the C baseline {} ns (limit {:.0}%)",
            latency.p99_ns,
            ratio * 100.0,
            baseline.ping_pong_p99_ns,
            MAX_P99_RATIO * 100.0
        ))
    }
}

/// Checks a throughput against the baseline (Req 27.3).
pub fn check_throughput(msgs_per_sec: f64, baseline: &Baseline) -> Result<f64, String> {
    let ratio = msgs_per_sec / baseline.throughput_msgs_per_sec.max(1.0);
    if ratio >= MIN_THROUGHPUT_RATIO {
        Ok(ratio)
    } else {
        Err(format!(
            "throughput {msgs_per_sec:.0} msgs/s is {:.0}% of the C baseline {:.0} msgs/s (minimum {:.0}%)",
            ratio * 100.0,
            baseline.throughput_msgs_per_sec,
            MIN_THROUGHPUT_RATIO * 100.0
        ))
    }
}

/// Writes a result file under `target/bench-results/`.
pub fn write_result(name: &str, contents: &str) {
    let dir = workspace_root().join("target").join("bench-results");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(dir.join(format!("{name}.toml")), contents);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_and_gate() {
        let latency = Latency::from_samples((1..=1000).collect());
        assert_eq!(latency.p50_ns, 501);
        assert_eq!(latency.p99_ns, 991);
        assert_eq!(latency.max_ns, 1000);
        let baseline = Baseline {
            ping_pong_p99_ns: 900,
            throughput_msgs_per_sec: 1e7,
        };
        assert!(check_latency(&latency, &baseline).is_ok());
        assert!(check_latency(
            &Latency {
                p99_ns: 1200,
                ..latency
            },
            &baseline
        )
        .is_err());
        assert!(check_throughput(8.1e6, &baseline).is_ok());
        assert!(check_throughput(7.9e6, &baseline).is_err());
        let dir = std::env::temp_dir().join(format!("aeron-bench-baseline-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("h.toml");
        std::fs::write(&path, baseline.to_toml("h")).unwrap();
        assert_eq!(Baseline::load(&path), Some(baseline));
        let _ = std::fs::remove_dir_all(dir);
    }
}
