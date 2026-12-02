//! Sends messages to the example cluster and prints the echoes.
//!
//! Start the cluster first (see `aeron-cluster/examples/cluster_node.rs`), then:
//!
//! ```sh
//! cargo run -p aeron-cluster-client --example cluster_client
//! ```

use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

/// Ingress endpoints of the example cluster members.
const INGRESS_ENDPOINTS: &str = "0=localhost:20110,1=localhost:20120,2=localhost:20130";

struct Printer {
    received: usize,
}

impl EgressListener for Printer {
    fn on_message(&mut self, session_id: i64, _timestamp: i64, payload: &[u8]) {
        self.received += 1;
        println!(
            "session {session_id} <- {}",
            String::from_utf8_lossy(payload)
        );
    }

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        println!("new leader {leader} in term {term}");
    }
}

fn main() {
    // The client needs a media driver; this one is embedded in the process.
    let aeron_dir =
        std::env::temp_dir().join(format!("aeron-cluster-client-{}", std::process::id()));
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().unwrap())
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED");
    let mut driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    let aeron = Aeron::connect(Context::new(&aeron_dir)).unwrap();

    let ctx = AeronClusterContext {
        ingress_channel: "aeron:udp?term-length=64k".into(),
        ingress_endpoints: Some(INGRESS_ENDPOINTS.into()),
        egress_channel: "aeron:udp?endpoint=localhost:0".into(),
        message_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let mut cluster = AeronCluster::connect(&aeron, ctx).expect("connect to the cluster");
    println!(
        "connected: session {} leader {}",
        cluster.cluster_session_id(),
        cluster.leader_member_id()
    );

    let mut printer = Printer { received: 0 };
    let count = 10;
    for i in 0..count {
        let message = format!("hello {i}");
        while !cluster.offer(message.as_bytes()).unwrap().is_success() {
            cluster.poll_egress(&mut printer);
        }
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while printer.received < count && Instant::now() < deadline {
        if cluster.poll_egress(&mut printer) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    cluster.close();
    driver.close();
}
