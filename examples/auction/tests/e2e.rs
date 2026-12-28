//! A real 3-member cluster and gateway on localhost, used over HTTP and WebSocket.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterBackupConfig, ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClusteredService, ToggleState};
use auction_example::gateway::{BridgeConfig, Gateway, Links};
use auction_example::service::AuctionService;
use auction_example::standby::Standby;
use ports::free_port;
use serde_json::{json, Value};

const TIMEOUT: Duration = Duration::from_secs(30);

fn wait_for<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(t) = f() {
            return t;
        }
        assert!(Instant::now() < deadline, "timeout: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

struct Cluster {
    dir: PathBuf,
    members: String,
    ingress: String,
    nodes: Vec<Option<ClusterNode>>,
}

impl Cluster {
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!("auction-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut members = Vec::new();
        let mut ingress = Vec::new();
        for id in 0..3 {
            let ports: Vec<u16> = (0..5).map(|_| free_port()).collect();
            let list: String = ports.iter().map(|p| format!(",localhost:{p}")).collect();
            members.push(format!("{id}{list}"));
            ingress.push(format!("{id}=localhost:{}", ports[0]));
        }
        let mut cluster = Self {
            dir,
            members: members.join("|"),
            ingress: ingress.join(","),
            nodes: vec![None, None, None],
        };
        for id in 0..3 {
            cluster.launch(id);
        }
        cluster
    }

    fn launch(&mut self, id: usize) {
        let mut config = ClusterNodeConfig::new(
            id as i32,
            &self.members,
            &self.dir.join(format!("member-{id}")),
            Arc::new(|member, _| {
                Box::new(AuctionService::new(member)) as Box<dyn ClusteredService>
            }),
        );
        config.fresh = false;
        config.election = ElectionConfig {
            election_timeout_ns: 500_000_000,
            leader_heartbeat_timeout_ns: 500_000_000,
            leader_heartbeat_interval_ns: 50_000_000,
            startup_canvass_timeout_ns: 1_000_000_000,
            ..ElectionConfig::default()
        };
        self.nodes[id] = Some(ClusterNode::launch(config));
    }

    fn leader(&self) -> usize {
        wait_for("a leader", || {
            self.nodes.iter().position(|n| {
                n.as_ref().is_some_and(|n| {
                    let s = n.status();
                    s.role == Some(Role::Leader) && s.election_state.is_none()
                })
            })
        })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.nodes.clear();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn http(port: u16, method: &str, path: &str, body: Option<Value>) -> (u16, String, Value) {
    let body = body.map_or(String::new(), |b| b.to_string());
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (
        head[9..12].parse().unwrap(),
        head.to_string(),
        serde_json::from_str(body).unwrap_or(Value::Null),
    )
}

/// Reads one text message: the gateway sends unfragmented, unmasked frames.
fn read_text(stream: &mut TcpStream) -> Value {
    loop {
        let mut head = [0u8; 2];
        stream.read_exact(&mut head).unwrap();
        let length = match head[1] {
            126 => {
                let mut b = [0u8; 2];
                stream.read_exact(&mut b).unwrap();
                u64::from(u16::from_be_bytes(b))
            }
            127 => {
                let mut b = [0u8; 8];
                stream.read_exact(&mut b).unwrap();
                u64::from_be_bytes(b)
            }
            n => u64::from(n),
        };
        let mut body = vec![0u8; length as usize];
        stream.read_exact(&mut body).unwrap();
        if head[0] == 0x81 {
            return serde_json::from_slice(&body).unwrap();
        }
    }
}

fn open_ws(port: u16, origin: &str) -> (TcpStream, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let head = format!(
        "GET /ws HTTP/1.1\r\nHost: localhost\r\nOrigin: {origin}\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).unwrap();
        head.push(byte[0]);
    }
    (stream, String::from_utf8(head).unwrap())
}

#[test]
fn an_auction_survives_failovers_a_restart_and_the_loss_of_the_cluster() {
    let mut cluster = Cluster::start();
    let standby_ports: Vec<String> = (0..5)
        .map(|_| format!("localhost:{}", free_port()))
        .collect();
    let gateway = Gateway::launch(
        BridgeConfig {
            ingress_endpoints: cluster.ingress.clone(),
            standby_endpoints: Some(format!("0={}", standby_ports[0])),
            host: "localhost".into(),
        },
        Links::default(),
    );
    let port = free_port();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let router = gateway.router();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind(("127.0.0.1", port)))
        .unwrap();
    runtime.spawn(async move { axum::serve(listener, router).await });
    let healthy = || (http(port, "GET", "/api/health", None).0 == 200).then_some(());
    wait_for("the gateway", healthy);

    // A browser of another site gets nothing.
    let (_, head) = open_ws(port, "http://evil.example");
    assert!(head.starts_with("HTTP/1.1 403"), "{head}");
    let (mut ws, head) = open_ws(port, "http://localhost");
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert_eq!(read_text(&mut ws)["type"], "snapshot");

    let item = |duration: i64| {
        json!({
            "seller": "sam", "title": "Vase", "category": "art",
            "start_price": 1_000, "min_increment": 100, "duration_secs": duration,
        })
    };
    let (status, _, created) = http(port, "POST", "/api/auctions", Some(item(600)));
    assert_eq!((status, &created["id"]), (201, &json!(1)));
    let place = |id: i64, bidder: &str, amount: i64| {
        let path = format!("/api/auctions/{id}/bids");
        http(
            port,
            "POST",
            &path,
            Some(json!({ "bidder": bidder, "amount": amount })),
        )
    };
    assert_eq!(place(1, "bea", 1_000).0, 201);
    let (status, _, refused) = place(1, "cat", 1_050);
    assert_eq!((status, &refused["error"]), (409, &json!("bid_too_low")));
    assert_eq!(refused["min_next_bid"], 1_100);
    assert_eq!(place(9, "cat", 1_050).0, 404);
    assert_eq!(place(1, "sam", 5_000).0, 403);
    assert_eq!(http(port, "POST", "/api/auctions", Some(item(1))).0, 400);

    // The browser was told, in order.
    let mut kinds = Vec::new();
    while kinds.len() < 2 {
        let events = read_text(&mut ws)["events"].as_array().unwrap().clone();
        kinds.extend(
            events
                .iter()
                .map(|e| e["kind"].as_str().unwrap().to_string()),
        );
    }
    assert_eq!(kinds, ["created", "bid"]);

    // An auction that ends by its timer while there is another leader.
    assert_eq!(http(port, "POST", "/api/auctions", Some(item(10))).0, 201);
    assert_eq!(place(2, "bea", 1_000).0, 201);

    // One snapshot, so that the restarted member needs both it and the log.
    let leader = cluster.leader();
    let node = cluster.nodes[leader].as_ref().unwrap();
    node.set_control_toggle(ToggleState::Snapshot);
    wait_for("a snapshot on every member", || {
        let nodes = cluster.nodes.iter().flatten();
        nodes
            .map(|n| n.status().snapshots.len())
            .all(|n| n > 0)
            .then_some(())
    });

    cluster.nodes[leader] = None;
    let new_leader = cluster.leader();
    assert_ne!(new_leader, leader);
    // Commands during the election may get no reply; the amount makes it safe to try again.
    wait_for("a bid with the new leader", || {
        matches!(place(1, "cat", 2_000), (201, _, _) | (409, _, _)).then_some(())
    });
    let auction = |id: i64| http(port, "GET", &format!("/api/auctions/{id}"), None).2;
    wait_for("the bid", || (auction(1)["price"] == 2_000).then_some(()));
    let seen = auction(1);
    assert_eq!(
        (&seen["leader"], &seen["bid_count"]),
        (&json!("cat"), &json!(2))
    );
    wait_for("the end", || (auction(2)["status"] == "sold").then_some(()));

    // The old leader comes back and has to serve once the others are gone.
    cluster.launch(leader);
    wait_for("the member to catch up", || {
        let commit = |id: usize| cluster.nodes[id].as_ref().unwrap().status().commit_position;
        (commit(leader) > 0 && commit(leader) >= commit(new_leader)).then_some(())
    });
    cluster.nodes[new_leader] = None;
    cluster.leader();
    wait_for("a bid with the third leader", || {
        matches!(place(1, "bea", 3_000), (201, _, _) | (409, _, _)).then_some(())
    });
    wait_for("the bid", || (auction(1)["price"] == 3_000).then_some(()));
    assert_eq!(auction(1)["bid_count"], 3);
    assert_eq!(auction(2)["status"], "sold");

    // The standby copies the cluster, starting from the snapshot, and has the same state.
    let members: Vec<&str> = cluster.members.split('|').collect();
    let consensus: Vec<&str> = members
        .iter()
        .map(|m| m.split(',').nth(2).unwrap())
        .collect();
    let mut config = ClusterBackupConfig::new(
        &consensus.join(","),
        &cluster.dir.join("standby"),
        &standby_ports[1],
        &standby_ports[3],
    );
    config.cool_down_interval = Duration::from_millis(200);
    let standby = Standby::launch(config);
    let price = |s: &Standby| s.read(|e| e.auctions.get(1).map(|a| a.min_next_bid()));
    wait_for("the standby", || {
        (price(&standby) == Some(3_100)).then_some(())
    });
    assert_eq!(place(1, "cat", 4_000).0, 201);
    wait_for("the standby to follow", || {
        (price(&standby) == Some(4_100)).then_some(())
    });
    assert_eq!(standby.progress().error, None);

    // The cluster is lost. The gateway finds the standby once that took over.
    cluster.nodes.clear();
    wait_for("the standby to notice", || {
        (!standby.is_following()).then_some(())
    });
    let mut config = ClusterNodeConfig::new(
        0,
        &format!("0,{}", standby_ports.join(",")),
        &cluster.dir,
        Arc::new(|member, _| Box::new(AuctionService::new(member)) as Box<dyn ClusteredService>),
    );
    config.election.startup_canvass_timeout_ns = 1_000_000_000;
    let promoted = standby.promote(config);
    wait_for("the gateway on the standby", || {
        let health = http(port, "GET", "/api/health", None);
        (health.0 == 200 && health.2["standby"] == true).then_some(())
    });
    assert_eq!(auction(1)["price"], 4_000);
    assert_eq!(place(1, "bea", 5_000).0, 201);
    assert_eq!(auction(1)["bid_count"], 5);
    drop(gateway);
    drop(promoted);
}
