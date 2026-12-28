//! The RFQ service on a real 3-member cluster with a standby, which takes over.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aeron_client::{Aeron, Context};
use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{BackupState, ClusterBackupConfig, ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClusteredService, ToggleState};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use backup_example::standby::Standby;
use ports::free_port;
use rfq_example::admin::{self, AdminCommand, CorrelationIds};
use rfq_example::domain::RfqEngine;
use rfq_example::protocol::Message;
use rfq_example::service::RfqService;

const TIMEOUT: Duration = Duration::from_secs(30);

fn await_true(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `(member spec, ingress endpoint)` of member `id` on free ports.
fn member(id: i32) -> (String, String) {
    let p: Vec<String> = (0..5)
        .map(|_| format!("localhost:{}", free_port()))
        .collect();
    (format!("{id},{}", p.join(",")), format!("{id}={}", p[0]))
}

fn node_config(id: i32, members: &str, dir: PathBuf) -> ClusterNodeConfig {
    let mut config = ClusterNodeConfig::new(
        id,
        members,
        &dir,
        Arc::new(|member, _| Box::new(RfqService::new(member)) as Box<dyn ClusteredService>),
    );
    config.election = ElectionConfig {
        election_timeout_ns: 500_000_000,
        election_status_interval_ns: 20_000_000,
        leader_heartbeat_timeout_ns: 500_000_000,
        leader_heartbeat_interval_ns: 50_000_000,
        startup_canvass_timeout_ns: 1_000_000_000,
        ..ElectionConfig::default()
    };
    config
}

fn is_leader(node: &ClusterNode) -> bool {
    let s = node.status();
    s.role == Some(Role::Leader) && s.election_state.is_none()
}

/// What a client received, as `rfq_admin` prints it.
#[derive(Default)]
struct Inbox(Vec<String>);

impl EgressListener for Inbox {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        let message = Message::decode(payload).expect("egress decodes");
        self.0.push(admin::describe(&message));
    }
}

/// Runs `rfq_admin` lines, each as a user, and waits for a line starting with the answer.
fn run(aeron: &Aeron, ingress: &str, script: &[(i32, &str, &str)]) {
    let mut client = None;
    await_true("connected", || {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(ingress.to_string()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        client = AeronCluster::connect(aeron, ctx).ok();
        client.is_some()
    });
    let mut client = client.expect("connected");
    let mut ids = CorrelationIds::with_seed(7, 0);
    for (user, line, answer) in script {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let command = admin::parse_line(line, *user, now.as_millis() as i64, ids.next_id());
        let AdminCommand::Send(message) = command.unwrap() else {
            panic!("{line} is not a command")
        };
        let bytes = message.to_bytes().unwrap();
        let mut inbox = Inbox::default();
        await_true(line, || {
            client.poll_egress(&mut inbox);
            matches!(client.offer(&bytes), Ok(r) if r.is_success())
        });
        await_true(&format!("'{answer}' after '{line}'"), || {
            client.poll_egress(&mut inbox);
            inbox.0.iter().any(|m| m.contains(answer))
        });
    }
    client.close();
}

fn state_of(engine: &RfqEngine, id: i32) -> Option<&'static str> {
    engine.rfq(id).map(|r| r.state().name())
}

#[test]
fn a_standby_follows_the_cluster_and_takes_over() {
    let base = std::env::temp_dir().join(format!("rfq-standby-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, base.join("client").to_str().unwrap())
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true");
    let mut driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    let aeron = Aeron::connect(Context::new(base.join("client"))).unwrap();

    let members: Vec<(String, String)> = (0..3).map(member).collect();
    let specs: Vec<&str> = members.iter().map(|m| m.0.as_str()).collect();
    let ingress: Vec<&str> = members.iter().map(|m| m.1.as_str()).collect();
    let (spec, ingress) = (specs.join("|"), ingress.join(","));
    let nodes: Vec<ClusterNode> = (0..3)
        .map(|id| ClusterNode::launch(node_config(id, &spec, base.join(format!("member-{id}")))))
        .collect();
    let script = [
        (500, "instrument-add AAA 10", "add instrument: SUCCESS"),
        (500, "rfq-create AAA 100 buy 3600", "RFQ 1 created"),
        (501, "rfq-quote 1 99", "RFQ 1 quoted at 99"),
    ];
    run(&aeron, &ingress, &script);
    // The standby starts from this snapshot and the log after it.
    let leader = nodes.iter().find(|n| is_leader(n)).expect("a leader");
    leader.set_control_toggle(ToggleState::Snapshot);
    await_true("snapshot", || !leader.status().snapshots.is_empty());
    let script = [(500, "rfq-create AAA 200 sell 3600", "RFQ 2 created")];
    run(&aeron, &ingress, &script);

    let endpoints: Vec<&str> = specs.iter().map(|m| m.split(',').nth(2).unwrap()).collect();
    let mut config = ClusterBackupConfig::new(
        &endpoints.join(","),
        &base.join("standby"),
        "localhost:0",
        &format!("localhost:{}", free_port()),
    );
    config.cool_down_interval = Duration::from_millis(200);
    let standby = Standby::launch(config);
    await_true("standby has both RFQs", || {
        standby.read(|e| state_of(e, 1) == Some("QUOTED") && state_of(e, 2) == Some("CREATED"))
    });
    let script = [(500, "rfq-cancel 2", "RFQ 2 canceled")];
    run(&aeron, &ingress, &script);
    await_true("standby follows", || {
        standby.read(|e| state_of(e, 2) == Some("CANCELED"))
    });
    assert!(standby.is_following());
    assert_eq!(standby.progress().error, None);
    assert!(standby.progress().log_position > 0);

    // The cluster is lost.
    drop(nodes);
    await_true("standby notices", || {
        standby.status().state != BackupState::BackingUp
    });
    let (spec, ingress) = member(0);
    let node = standby.promote(node_config(0, &spec, PathBuf::new()));
    await_true("standby leads", || is_leader(&node));
    let script = [
        (500, "rfq-accept 1", "RFQ 1 accepted at 99"),
        (500, "rfq-create AAA 300 buy", "RFQ 3 created"),
    ];
    run(&aeron, &ingress, &script);
    drop(node);
    drop(aeron);
    driver.close();
    let _ = std::fs::remove_dir_all(&base);
}
