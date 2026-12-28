//! Dashboards of a real 3-member cluster, asked over HTTP.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_dashboard::{Dashboard, DashboardConfig};
use aeron_sbe::cluster::CloseReason;
use ports::free_port;

struct Nothing;

impl ClusteredService for Nothing {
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
        _c: &mut dyn Cluster,
        _s: Option<&ClientSession>,
        _t: i64,
        _p: &[u8],
    ) {
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, _id: i64, _t: i64) {}
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

struct TestCluster {
    base: PathBuf,
    /// `None` for a member that was stopped.
    members: Vec<Option<(Dashboard, ClusterNode)>>,
    addresses: Vec<String>,
}

impl TestCluster {
    fn start(name: &str, allow_snapshot: bool) -> Self {
        let base = std::env::temp_dir().join(format!("dashboard-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let specs: Vec<String> = (0..3)
            .map(|id| {
                let p: Vec<String> = (0..5)
                    .map(|_| format!("localhost:{}", free_port()))
                    .collect();
                format!("{id},{}", p.join(","))
            })
            .collect();
        let addresses: Vec<String> = (0..3)
            .map(|_| format!("127.0.0.1:{}", free_port()))
            .collect();
        let dashboards: Vec<String> = addresses
            .iter()
            .enumerate()
            .map(|(id, a)| format!("{id}={a}"))
            .collect();
        let members = (0..3)
            .map(|id| {
                let mut config = ClusterNodeConfig::new(
                    id as i32,
                    &specs.join("|"),
                    &base.join(format!("member-{id}")),
                    Arc::new(|_, _| Box::new(Nothing) as Box<dyn ClusteredService>),
                );
                config.election = ElectionConfig {
                    election_timeout_ns: 500_000_000,
                    leader_heartbeat_timeout_ns: 500_000_000,
                    leader_heartbeat_interval_ns: 50_000_000,
                    startup_canvass_timeout_ns: 1_000_000_000,
                    ..ElectionConfig::default()
                };
                let node = ClusterNode::launch(config);
                let config = DashboardConfig {
                    name: "Test \"cluster\"".into(),
                    allow_snapshot,
                    ..DashboardConfig::new(&addresses[id], &dashboards.join(","))
                };
                Some((Dashboard::launch(&node, config).unwrap(), node))
            })
            .collect();
        let cluster = Self {
            base,
            members,
            addresses,
        };
        cluster.await_leader();
        cluster
    }

    fn await_leader(&self) -> usize {
        let mut leader = None;
        await_true("a leader", || {
            leader = self.members.iter().flatten().find_map(|(_, n)| {
                let s = n.status();
                (s.role == Some(Role::Leader) && s.election_state.is_none())
                    .then_some(n.member_id() as usize)
            });
            leader.is_some()
        });
        leader.unwrap()
    }

    /// Asks the dashboard of member `id` as a browser would; returns the head and the body.
    fn ask(&self, id: usize, request: &str, headers: &[&str]) -> (String, String) {
        let host = format!("Host: {}", self.addresses[id]);
        self.ask_with(id, request, &[&[host.as_str()], headers].concat())
    }

    fn ask_with(&self, id: usize, request: &str, headers: &[&str]) -> (String, String) {
        let mut stream = TcpStream::connect(&self.addresses[id]).unwrap();
        let head = format!("{request} HTTP/1.1\r\n{}\r\n\r\n", headers.join("\r\n"));
        stream.write_all(head.as_bytes()).unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").expect("an HTTP answer");
        (head.into(), body.into())
    }

    fn snapshots(&self, id: usize) -> usize {
        let (_, node) = self.members[id].as_ref().unwrap();
        node.details().snapshots.len()
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.members.clear();
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn await_true(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn every_member_shows_all_members() {
    let mut cluster = TestCluster::start("all", false);
    let (head, page) = cluster.ask(0, "GET /", &[]);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(head.contains("Content-Security-Policy: default-src 'none'"));
    assert!(page.starts_with("<!doctype html>"));

    let (_, json) = cluster.ask(1, "GET /api/cluster", &[]);
    assert!(json.contains("\"name\":\"Test \\\"cluster\\\"\""), "{json}");
    assert!(json.contains(&cluster.addresses[2]), "{json}");
    assert!(json.contains("\"allowSnapshot\":false"), "{json}");

    let leader = cluster.await_leader();
    for asked in 0..3 {
        for id in 0..3 {
            let state = if id == leader { "Leader" } else { "Follower" };
            await_true("state of a member", || {
                let (head, json) = cluster.ask(asked, &format!("GET /api/member/{id}"), &[]);
                head.starts_with("HTTP/1.1 200 OK")
                    && json.contains(&format!("\"member\":{id},\"state\":\"{state}\""))
                    && json.contains("\"kind\":\"role\"")
                    && !json.contains("\"samples\":[]")
            });
        }
    }

    // The page of a stopped member may go on with another one; other sites may not read it.
    let gone = (leader + 1) % 3;
    let asked = (leader + 2) % 3;
    cluster.members[gone] = None;
    let (head, _) = cluster.ask(asked, &format!("GET /api/member/{gone}"), &[]);
    assert!(head.starts_with("HTTP/1.1 502"), "{head}");
    let port = cluster.addresses[gone].rsplit_once(':').unwrap().1;
    let origin = format!("Origin: http://localhost:{port}");
    let (head, _) = cluster.ask(asked, "GET /api/member", &[&origin]);
    let allowed = format!("Access-Control-Allow-Origin: http://localhost:{port}");
    assert!(head.contains(&allowed), "{head}");
    let (head, _) = cluster.ask(asked, "GET /api/member", &["Origin: http://evil.example"]);
    assert!(!head.contains("Access-Control"), "{head}");
}

#[test]
fn foreign_hosts_and_unknown_requests_are_refused() {
    let cluster = TestCluster::start("refused", false);
    let code = |request, host| {
        let (head, _) = cluster.ask_with(0, request, &[host]);
        head[9..12].to_string()
    };
    assert_eq!(code("GET /api/member", "Host: localhost:9999"), "200");
    assert_eq!(code("GET /api/member", "Host: evil.example"), "403");
    assert_eq!(code("GET /api/member", "X: y"), "403");
    assert_eq!(code("GET /api/member/7", "Host: localhost"), "404");
    assert_eq!(code("GET /etc/passwd", "Host: localhost"), "404");
    assert_eq!(code("PUT /api/member", "Host: localhost"), "405");
}

#[test]
fn a_snapshot_is_taken_only_when_allowed_and_asked_by_the_page() {
    const PAGE: &str = "X-Aeron-Dashboard: page";
    let code = |c: &TestCluster, id, headers: &[&str]| {
        let (head, _) = c.ask(id, "POST /api/snapshot", headers);
        head[9..12].to_string()
    };
    {
        let cluster = TestCluster::start("no-snapshot", false);
        assert_eq!(code(&cluster, cluster.await_leader(), &[PAGE]), "403");
    }
    let cluster = TestCluster::start("snapshot", true);
    let leader = cluster.await_leader();
    // Another site cannot send the header.
    assert_eq!(code(&cluster, leader, &[]), "403");
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(cluster.snapshots(leader), 0);
    // A follower passes it on to the leader.
    assert_eq!(code(&cluster, (leader + 1) % 3, &[PAGE]), "202");
    await_true("snapshot on every member", || {
        (0..3).all(|id| cluster.snapshots(id) == 1)
    });
}
