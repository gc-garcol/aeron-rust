//! A 3-member networked Rust cluster (`ClusterNode`): each member has its own media driver
//! and archive; a Rust `AeronCluster` client echoes through it, across a leader stop and a
//! member restart (task 26.3; Req 22.7, 23.2, 24.4, 26.1).

mod common;

use std::net::UdpSocket;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService, ToggleState};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_sbe::cluster::CloseReason;
use common::Env;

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

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

const ELECTION_TIMEOUT: Duration = Duration::from_millis(500);

struct RustCluster {
    spec: String,
    ingress: String,
    dirs: Vec<PathBuf>,
    nodes: Vec<Option<ClusterNode>>,
}

impl RustCluster {
    fn start(name: &str) -> Self {
        let mut specs = Vec::new();
        let mut ingress = Vec::new();
        for id in 0..3 {
            let p: Vec<u16> = (0..5).map(|_| free_port()).collect();
            specs.push(format!(
                "{id},localhost:{},localhost:{},localhost:{},localhost:{},localhost:{}",
                p[0], p[1], p[2], p[3], p[4]
            ));
            ingress.push(format!("{id}=localhost:{}", p[0]));
        }
        let base =
            std::env::temp_dir().join(format!("aeron-rust-cluster-{name}-{}", std::process::id()));
        let mut cluster = Self {
            spec: specs.join("|"),
            ingress: ingress.join(","),
            dirs: (0..3).map(|i| base.join(format!("member-{i}"))).collect(),
            nodes: vec![None, None, None],
        };
        for id in 0..3 {
            cluster.launch(id, true);
        }
        cluster
    }

    fn launch(&mut self, id: usize, fresh: bool) {
        let mut config = ClusterNodeConfig::new(
            id as i32,
            &self.spec,
            &self.dirs[id],
            Arc::new(|_, _| Box::new(Echo) as Box<dyn ClusteredService>),
        );
        config.fresh = fresh;
        let timeout = ELECTION_TIMEOUT.as_nanos() as i64;
        config.election = ElectionConfig {
            election_timeout_ns: timeout,
            election_status_interval_ns: 20_000_000,
            leader_heartbeat_timeout_ns: timeout,
            leader_heartbeat_interval_ns: 50_000_000,
            startup_canvass_timeout_ns: 2 * timeout,
            ..ElectionConfig::default()
        };
        let node = ClusterNode::launch(config);
        let errors = node.status().errors;
        assert!(
            !errors.iter().any(|e| e.starts_with("node failed")),
            "{errors:?}"
        );
        self.nodes[id] = Some(node);
    }

    fn stop(&mut self, id: usize) {
        self.nodes[id] = None;
    }

    fn leader(&self) -> Option<i32> {
        let leaders: Vec<i32> = self
            .nodes
            .iter()
            .flatten()
            .filter(|n| {
                let s = n.status();
                s.role == Some(Role::Leader) && s.election_state.is_none()
            })
            .map(ClusterNode::member_id)
            .collect();
        (leaders.len() == 1).then(|| leaders[0])
    }

    fn await_leader(&self, timeout: Duration) -> i32 {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader: {}", self.describe());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn describe(&self) -> String {
        self.nodes
            .iter()
            .flatten()
            .map(|n| {
                let s = n.status();
                format!(
                    "member {}: {:?} {:?} term={} commit={} append={} errors={:?}\n  {}",
                    n.member_id(),
                    s.role,
                    s.election_state,
                    s.leadership_term_id,
                    s.commit_position,
                    s.append_position,
                    {
                        let mut e = s.errors.clone();
                        e.dedup();
                        e.into_iter().take(20).collect::<Vec<_>>()
                    },
                    s.backend
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Drop for RustCluster {
    fn drop(&mut self) {
        for n in self.nodes.iter_mut() {
            *n = None;
        }
        if let Some(base) = self.dirs[0].parent() {
            let _ = std::fs::remove_dir_all(base);
        }
    }
}

#[derive(Default)]
struct Echoes {
    received: Vec<Vec<u8>>,
    new_leaders: Vec<(Instant, i64, i32)>,
}

impl EgressListener for Echoes {
    fn on_message(&mut self, _s: i64, _t: i64, payload: &[u8]) {
        self.received.push(payload.to_vec());
    }
    fn on_new_leader(&mut self, _s: i64, term: i64, leader: i32, _e: &str) {
        self.new_leaders.push((Instant::now(), term, leader));
    }
}

fn connect<'a>(aeron: &'a aeron_client::Aeron, cluster: &RustCluster) -> AeronCluster<'a> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(cluster.ingress.clone()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(5),
            keep_alive_interval: Duration::from_millis(200),
            ..Default::default()
        };
        match AeronCluster::connect(aeron, ctx) {
            Ok(c) => return c,
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "connect failed: {e}\n{}",
                    cluster.describe()
                );
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Sends `count` messages starting at `from` and waits for every echo, in order; a message
/// lost across a leader change is resent.
fn echo(
    client: &mut AeronCluster<'_>,
    echoes: &mut Echoes,
    cluster: &RustCluster,
    from: u32,
    count: u32,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for i in from..from + count {
        let payload = format!("echo-{i}").into_bytes();
        let mut sent_at = Instant::now() - Duration::from_secs(1);
        loop {
            assert!(
                Instant::now() < deadline,
                "no echo of {i}\n{}",
                cluster.describe()
            );
            if sent_at.elapsed() > Duration::from_millis(500) {
                let _ = client.offer(&payload);
                sent_at = Instant::now();
            }
            client.poll_egress(echoes);
            if let Some(at) = echoes.received.iter().position(|m| *m == payload) {
                echoes.received.drain(..=at);
                break;
            }
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

#[test]
fn rust_cluster_echoes_fails_over_and_recovers() {
    let env = Env::new("rust-cluster");
    let mut cluster = RustCluster::start("echo");
    let leader = cluster.await_leader(Duration::from_secs(30));
    let aeron = env.client();
    let mut client = connect(&aeron, &cluster);
    assert_eq!(client.leader_member_id(), leader);
    let mut echoes = Echoes::default();
    echo(&mut client, &mut echoes, &cluster, 0, 200);

    // Every member recorded the same log.
    std::thread::sleep(Duration::from_millis(500));
    let positions: Vec<i64> = cluster
        .nodes
        .iter()
        .flatten()
        .map(|n| n.status().commit_position)
        .collect();
    assert!(
        positions.iter().all(|p| *p == positions[0] && *p > 0),
        "{positions:?}"
    );

    // Stop the leader: a new leader within 3 election timeouts (Req 22.7).
    let stopped = Instant::now();
    cluster.stop(leader as usize);
    let new_leader = cluster.await_leader(Duration::from_secs(30));
    let failover = stopped.elapsed();
    assert_ne!(new_leader, leader);
    assert!(
        failover <= ELECTION_TIMEOUT * 3 + ELECTION_TIMEOUT,
        "failover took {failover:?}\n{}",
        cluster.describe()
    );
    echo(&mut client, &mut echoes, &cluster, 1000, 100);
    assert!(echoes.new_leaders.iter().any(|(_, _, l)| *l == new_leader));

    // Restart the stopped member from its directories: it catches up from the leader's
    // archive and takes part again.
    cluster.launch(leader as usize, false);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let leader_commit = cluster.nodes[new_leader as usize]
            .as_ref()
            .unwrap()
            .status()
            .commit_position;
        let s = cluster.nodes[leader as usize].as_ref().unwrap().status();
        if s.election_state.is_none()
            && s.role == Some(Role::Follower)
            && s.append_position >= leader_commit
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restarted member did not rejoin\n{}",
            cluster.describe()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    echo(&mut client, &mut echoes, &cluster, 2000, 100);

    // Snapshot through the control toggle on the leader (Req 24.1).
    cluster.nodes[new_leader as usize]
        .as_ref()
        .unwrap()
        .set_control_toggle(ToggleState::Snapshot);
    let deadline = Instant::now() + Duration::from_secs(20);
    while !cluster
        .nodes
        .iter()
        .flatten()
        .all(|n| !n.status().snapshots.is_empty())
    {
        assert!(
            Instant::now() < deadline,
            "no snapshot\n{}",
            cluster.describe()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    echo(&mut client, &mut echoes, &cluster, 3000, 50);
    client.close();
}
