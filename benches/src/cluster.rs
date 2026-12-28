//! Cluster benchmark: commands echoed by a 3-member [`ClusterNode`] cluster on this host.
//!
//! A command goes from an `AeronCluster` client over UDP to the leader, is replicated and
//! committed, is echoed by the service and comes back over UDP. The client and all members run
//! in this process and share its CPUs, so results describe the host as much as the code.
//!
//! [`Load`] decides when commands are sent: [`Load::Window`] measures round trips (window 1 is
//! ping-pong) or the highest throughput (large window); [`Load::Rate`] measures latency under a
//! fixed load, from the time a command was due, so a stall counts for every command it delayed
//! (no coordinated omission).

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster::election::Role;
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::{CloseReason, EventCode};

#[path = "../../test-support/free_port.rs"]
mod ports;

/// Shortest payload: the command's sequence number.
pub const MIN_PAYLOAD_LENGTH: usize = 8;
/// Longest payload that fits one fragment of the default MTU behind the session header.
pub const MAX_PAYLOAD_LENGTH: usize = 1_300;
/// A run fails when no echo arrives for this long.
const STALL_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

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

struct Echo;

impl ClusteredService for Echo {
    fn on_start(&mut self, _c: &mut dyn Cluster, _s: Option<&[u8]>) {}
    fn on_session_open(&mut self, _c: &mut dyn Cluster, _s: &ClientSession, _t: i64) {}
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        _s: &ClientSession,
        _t: i64,
        _r: CloseReason,
    ) {
    }
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _t: i64,
        payload: &[u8],
    ) {
        if let Some(s) = session {
            cluster.offer(s.id, payload);
        }
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, _id: i64, _t: i64) {}
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

/// A new 3-member cluster and a media driver for its clients. Everything is deleted on drop.
pub struct BenchCluster {
    nodes: Vec<ClusterNode>,
    driver: MediaDriver,
    ingress_endpoints: String,
    base_dir: PathBuf,
}

impl BenchCluster {
    /// Starts the members, with the defaults of [`ClusterNodeConfig`], and waits for a leader.
    pub fn launch() -> Result<Self, String> {
        let base_dir =
            std::env::temp_dir().join(format!("aeron-bench-cluster-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base_dir);
        let mut members = Vec::new();
        let mut ingress = Vec::new();
        for id in 0..3 {
            let p: Vec<String> = (0..5)
                .map(|_| format!("localhost:{}", ports::free_port()))
                .collect();
            members.push(format!("{id},{}", p.join(",")));
            ingress.push(format!("{id}={}", p[0]));
        }
        let mut props = Properties::new();
        props
            .set(
                prop::AERON_DIR,
                base_dir.join("client").to_str().ok_or("temp dir")?,
            )
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "backoff")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true");
        let config = DriverConfig::from_properties(&props).map_err(|e| e.to_string())?;
        let driver = MediaDriver::launch(config).map_err(|e| e.to_string())?;
        let mut cluster = Self {
            nodes: Vec::new(),
            driver,
            ingress_endpoints: ingress.join(","),
            base_dir,
        };
        for id in 0..3 {
            cluster
                .nodes
                .push(ClusterNode::launch(ClusterNodeConfig::new(
                    id,
                    &members.join("|"),
                    &cluster.base_dir.join(format!("member-{id}")),
                    Arc::new(|_, _| Box::new(Echo) as Box<dyn ClusteredService>),
                )));
        }
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        while !cluster.nodes.iter().any(|n| {
            let s = n.status();
            s.role == Some(Role::Leader) && s.election_state.is_none()
        }) {
            if Instant::now() >= deadline {
                return Err(format!("no leader: {}", cluster.errors()));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(cluster)
    }

    fn errors(&self) -> String {
        let errors = self.nodes.iter().map(|n| (n.member_id(), n.status()));
        errors
            .map(|(id, s)| format!("member {id}: {:?} {:?}", s.role, s.errors))
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Connects a client and drives `run`. Fails when the leader changes, or an echo is lost or
    /// out of order: such a run does not measure the steady state.
    pub fn run(&self, run: Run) -> Result<Report, String> {
        let mut ctx = Context::new(self.base_dir.join("client"));
        ctx.idle_sleep = Duration::from_millis(1);
        let aeron = Aeron::connect(ctx).map_err(|e| e.to_string())?;
        let ctx = AeronClusterContext {
            ingress_endpoints: Some(self.ingress_endpoints.clone()),
            message_timeout: CONNECT_TIMEOUT,
            ..Default::default()
        };
        let mut client = AeronCluster::connect(&aeron, ctx).map_err(|e| e.to_string())?;
        let report = drive(&mut client, run).map_err(|e| format!("{e} ({})", self.errors()));
        client.close();
        report
    }
}

impl Drop for BenchCluster {
    fn drop(&mut self) {
        self.nodes.clear();
        self.driver.close();
        let _ = std::fs::remove_dir_all(&self.base_dir);
    }
}

/// Matches echoes to the commands sent, which come back in order.
struct Echoes {
    /// Start time of each unanswered command, oldest first.
    unanswered: VecDeque<Instant>,
    received: usize,
    warmup: usize,
    warmed_up_at: Instant,
    last_at: Instant,
    samples: Vec<u64>,
    error: Option<String>,
}

impl EgressListener for Echoes {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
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

    fn on_session_event(
        &mut self,
        _correlation_id: i64,
        _session: i64,
        _term: i64,
        _leader: i32,
        code: EventCode,
        detail: &str,
    ) {
        self.error
            .get_or_insert(format!("session event {code:?}: {detail}"));
    }

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        self.error.get_or_insert(format!(
            "member {leader} became leader in term {term} during the run"
        ));
    }
}

fn drive(client: &mut AeronCluster<'_>, run: Run) -> Result<Report, String> {
    assert!((MIN_PAYLOAD_LENGTH..=MAX_PAYLOAD_LENGTH).contains(&run.payload_length));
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
        while sent < total {
            let now = Instant::now();
            let start = match run.load {
                Load::Window(window) if echoes.unanswered.len() < window => {
                    *blocked_since.get_or_insert(now)
                }
                Load::Rate(rate) => begin + Duration::from_secs_f64(sent as f64 / rate),
                Load::Window(_) => break,
            };
            if start > now {
                break;
            }
            payload[..MIN_PAYLOAD_LENGTH].copy_from_slice(&(sent as u64).to_le_bytes());
            let result = client.offer(&payload).map_err(|e| e.to_string())?;
            if !result.is_success() {
                break;
            }
            blocked_since = None;
            echoes.unanswered.push_back(start);
            sent += 1;
        }
        let work = client.poll_egress(&mut echoes);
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
            std::thread::yield_now();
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

    #[test]
    fn commands_are_echoed_under_every_load() {
        let cluster = BenchCluster::launch().unwrap();
        for load in [Load::Window(1), Load::Window(32), Load::Rate(500.0)] {
            let run = Run {
                load,
                warmup: 10,
                commands: 100,
                payload_length: 32,
            };
            let report = cluster.run(run).unwrap();
            assert_eq!(report.latency.count(), 100);
            assert!(report.commands_per_sec > 0.0);
        }
    }
}
