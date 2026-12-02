//! Phase 3 interop scenarios against upstream Aeron 1.53.0 (Req 22.7, 26.7, 28.3), for the
//! combinations that exist so far: the Rust Cluster_Client against a 3-member Java cluster.
//! - 10,000 echo request/response pairs with matching content;
//! - stopping the leader elects a new leader within 3 election timeouts and ingress continues;
//! - a stopped member restarts from its persisted state and the cluster keeps working.
//!
//! Java-client-with-Rust-cluster and Rust-member scenarios need the networked Rust cluster
//! node (task 26.3).
//!
//! Run with `cargo test -p aeron-interop --test phase3 -- --ignored --test-threads=1`.
//! Process logs are written to `target/interop-logs/<scenario>/`.

use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_interop::payload;
use aeron_interop::process::scratch_dir;
use aeron_interop::{JavaMain, UpstreamProcess};

const MEMBERS: usize = 3;
const ECHOES: i64 = 10_000;
/// Election and leader heartbeat timeouts of the Java members.
const ELECTION_TIMEOUT: Duration = Duration::from_secs(2);
const CONNECT_DEADLINE: Duration = Duration::from_secs(120);

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Message length for echo `i` (8..=1000 bytes).
fn length(i: i64) -> usize {
    8 + ((i * 31) % 993) as usize
}

struct Member {
    dir: PathBuf,
    archive_port: u16,
    log_control_port: u16,
    process: Option<UpstreamProcess>,
}

/// A 3-member Java cluster with echo services.
struct JavaCluster {
    scenario: String,
    members_spec: String,
    ingress_endpoints: String,
    members: Vec<Member>,
}

impl JavaCluster {
    fn start(scenario: &str) -> Self {
        let mut specs = Vec::new();
        let mut ingress = Vec::new();
        let mut members = Vec::new();
        for id in 0..MEMBERS {
            let p: Vec<u16> = (0..5).map(|_| free_port()).collect();
            specs.push(format!(
                "{id},localhost:{},localhost:{},localhost:{},localhost:{},localhost:{}",
                p[0], p[1], p[2], p[3], p[4]
            ));
            ingress.push(format!("{id}=localhost:{}", p[0]));
            members.push(Member {
                dir: scratch_dir(scenario, &format!("java-member-{id}")),
                archive_port: p[4],
                log_control_port: free_port(),
                process: None,
            });
        }
        let mut cluster = Self {
            scenario: scenario.to_string(),
            members_spec: specs.join("|"),
            ingress_endpoints: ingress.join(","),
            members,
        };
        for id in 0..MEMBERS {
            cluster.start_member(id, true);
        }
        cluster
    }

    fn start_member(&mut self, id: usize, fresh: bool) {
        let timeout = format!("{}ms", ELECTION_TIMEOUT.as_millis());
        let m = &self.members[id];
        let process = UpstreamProcess::java(
            &self.scenario,
            &format!("java-member-{id}{}", if fresh { "" } else { "-restart" }),
            &JavaMain::helper("InteropClusterNode.java"),
            &[
                ("aeron.cluster.election.timeout", timeout.clone()),
                ("aeron.cluster.leader.heartbeat.timeout", timeout),
                ("aeron.cluster.session.timeout", "30s".into()),
                ("aeron.print.configuration", "false".into()),
            ],
            &[
                id.to_string(),
                self.members_spec.clone(),
                m.dir.display().to_string(),
                m.archive_port.to_string(),
                m.log_control_port.to_string(),
                fresh.to_string(),
            ],
        )
        .expect("java member starts");
        self.members[id].process = Some(process);
    }

    fn stop_member(&mut self, id: usize) {
        if let Some(mut p) = self.members[id].process.take() {
            p.kill();
        }
    }
}

fn rust_driver(scenario: &str) -> (MediaDriver, PathBuf) {
    let dir = scratch_dir(scenario, "rust");
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().unwrap())
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
        .set(prop::TERM_BUFFER_LENGTH, "64k")
        .set(prop::IPC_TERM_BUFFER_LENGTH, "64k");
    let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    (driver, dir)
}

fn rust_client(dir: &Path) -> Aeron {
    let mut ctx = Context::new(dir);
    ctx.idle_sleep = Duration::from_millis(1);
    ctx.driver_timeout = Duration::from_secs(10);
    Aeron::connect(ctx).unwrap()
}

/// Connects, retrying while the Java cluster starts and elects its first leader.
fn connect<'a>(aeron: &'a Aeron, cluster: &JavaCluster) -> AeronCluster<'a> {
    let deadline = Instant::now() + CONNECT_DEADLINE;
    loop {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(cluster.ingress_endpoints.clone()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(10),
            keep_alive_interval: Duration::from_millis(500),
            ..Default::default()
        };
        match AeronCluster::connect(aeron, ctx) {
            Ok(c) => return c,
            Err(e) if Instant::now() < deadline => {
                eprintln!("connect retry: {e}");
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(e) => panic!("could not connect to the Java cluster: {e}"),
        }
    }
}

#[derive(Default)]
struct Echoes {
    received: Vec<Vec<u8>>,
    new_leaders: Vec<(Instant, i64, i32)>,
}

impl EgressListener for Echoes {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        self.received.push(payload.to_vec());
    }
    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        self.new_leaders.push((Instant::now(), term, leader));
    }
}

/// Sends echoes `from..to` with up to `window` outstanding and checks every response in order.
fn echo_range(client: &mut AeronCluster<'_>, echoes: &mut Echoes, from: i64, to: i64) {
    let window = 64;
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut next = from;
    let mut checked = from;
    echoes.received.clear();
    while checked < to {
        assert!(Instant::now() < deadline, "echoes stalled at {checked}");
        while next < to && next - checked < window {
            let message = payload::message(next, length(next));
            if client.offer(&message).unwrap().is_success() {
                next += 1;
            } else {
                break;
            }
        }
        client.poll_egress(echoes);
        for bytes in echoes.received.drain(..) {
            payload::check(checked, &bytes).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(bytes.len(), length(checked));
            checked += 1;
        }
        if next - checked >= window {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

/// Sends `message` until its echo comes back (ingress may be lost across a leader change).
fn echo_until_answered(client: &mut AeronCluster<'_>, echoes: &mut Echoes, index: i64) {
    let message = payload::message(index, length(index));
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = Instant::now() - Duration::from_secs(10);
    loop {
        assert!(Instant::now() < deadline, "no echo for {index}");
        if last.elapsed() > Duration::from_millis(500) {
            let _ = client.offer(&message);
            last = Instant::now();
        }
        client.poll_egress(echoes);
        if echoes.received.contains(&message) {
            echoes.received.clear();
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
#[ignore = "interop: needs Java and the upstream Aeron jar"]
fn rust_client_echoes_with_java_cluster() {
    let scenario = "phase3-rust-client-java-cluster";
    let cluster = JavaCluster::start(scenario);
    let (_driver, dir) = rust_driver(scenario);
    let aeron = rust_client(&dir);
    let mut client = connect(&aeron, &cluster);
    assert!(client.leader_member_id() >= 0);
    let mut echoes = Echoes::default();
    let start = Instant::now();
    echo_range(&mut client, &mut echoes, 0, ECHOES);
    eprintln!("{ECHOES} echo pairs in {:?}", start.elapsed());
    client.close();
}

#[test]
#[ignore = "interop: needs Java and the upstream Aeron jar"]
fn java_cluster_leader_stop_and_member_restart() {
    let scenario = "phase3-java-cluster-failover";
    let mut cluster = JavaCluster::start(scenario);
    let (_driver, dir) = rust_driver(scenario);
    let aeron = rust_client(&dir);
    let mut client = connect(&aeron, &cluster);
    let mut echoes = Echoes::default();
    echo_range(&mut client, &mut echoes, 0, 100);

    // Stop the leader: a new leader within 3 election timeouts, ingress continues (Req 22.7).
    let old_leader = client.leader_member_id();
    let old_term = client.leadership_term_id();
    let stopped = Instant::now();
    cluster.stop_member(old_leader as usize);
    let limit = ELECTION_TIMEOUT * 3;
    while echoes.new_leaders.is_empty() {
        assert!(
            stopped.elapsed() < limit + Duration::from_secs(5),
            "no NewLeaderEvent after the leader stopped"
        );
        client.poll_egress(&mut echoes);
        std::thread::sleep(Duration::from_millis(1));
    }
    let (at, term, leader) = echoes.new_leaders[0];
    let failover = at.duration_since(stopped);
    eprintln!("new leader {leader} in term {term} after {failover:?}");
    assert!(failover <= limit, "failover took {failover:?} > {limit:?}");
    assert_ne!(leader, old_leader);
    assert!(term > old_term);
    echo_until_answered(&mut client, &mut echoes, 1_000);
    echo_range(&mut client, &mut echoes, 1_001, 1_100);

    // Restart the stopped member from its archive and cluster directories (Req 28.3), then
    // stop the current leader: the restarted member must be part of the new quorum.
    // A killed member's archive and cluster mark files stay "active" until their liveness
    // timeout (the 10 s driver timeout) passes; upstream refuses to start before that.
    let restart_at = stopped + Duration::from_secs(12);
    while Instant::now() < restart_at {
        client.poll_egress(&mut echoes);
        std::thread::sleep(Duration::from_millis(10));
    }
    cluster.start_member(old_leader as usize, false);
    // Let it rejoin and catch up, keeping the session alive meanwhile.
    let rejoin_at = Instant::now() + ELECTION_TIMEOUT * 3;
    while Instant::now() < rejoin_at {
        client.poll_egress(&mut echoes);
        std::thread::sleep(Duration::from_millis(10));
    }
    echo_range(&mut client, &mut echoes, 1_100, 1_200);
    echoes.new_leaders.clear();
    let second = client.leader_member_id();
    cluster.stop_member(second as usize);
    let stopped = Instant::now();
    while echoes.new_leaders.is_empty() {
        assert!(
            stopped.elapsed() < limit + Duration::from_secs(10),
            "no NewLeaderEvent after the second leader stopped"
        );
        client.poll_egress(&mut echoes);
        std::thread::sleep(Duration::from_millis(1));
    }
    let (_, _, third) = echoes.new_leaders[0];
    assert_ne!(third, second);
    echo_until_answered(&mut client, &mut echoes, 2_000);
    echo_range(&mut client, &mut echoes, 2_001, 2_100);
    client.close();
}
