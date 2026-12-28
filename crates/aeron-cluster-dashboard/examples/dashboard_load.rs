//! Clients that keep the cluster of `dashboard_node` busy, more and less over each minute.
//!
//! ```sh
//! cargo run -p aeron-cluster-dashboard --example dashboard_load -- 3   # clients, 3 by default
//! ```

use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

const INGRESS_ENDPOINTS: &str = "0=localhost:20310,1=localhost:20320,2=localhost:20330";
/// Of each client.
const MAX_MESSAGES_PER_SECOND: f64 = 200.0;

struct Ignore;

impl EgressListener for Ignore {
    fn on_message(&mut self, _session_id: i64, _timestamp: i64, _payload: &[u8]) {}

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        println!("new leader {leader} in term {term}");
    }
}

fn connect(aeron: &Aeron) -> AeronCluster<'_> {
    loop {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(INGRESS_ENDPOINTS.into()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(10),
            ..Default::default()
        };
        match AeronCluster::connect(aeron, ctx) {
            Ok(client) => {
                println!("connected: session {}", client.cluster_session_id());
                return client;
            }
            Err(e) => eprintln!("cannot connect, trying again: {e}"),
        }
    }
}

fn main() {
    let clients: usize = std::env::args()
        .nth(1)
        .map_or(3, |a| a.parse().expect("usage: dashboard_load [clients]"));
    let aeron_dir = std::env::temp_dir().join(format!("dashboard-load-{}", std::process::id()));
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().unwrap())
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED");
    let _driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    let aeron = Aeron::connect(Context::new(&aeron_dir)).unwrap();

    let mut sessions: Vec<AeronCluster<'_>> = (0..clients).map(|_| connect(&aeron)).collect();
    let start = Instant::now();
    loop {
        let minute = start.elapsed().as_secs_f64() / 60.0 * std::f64::consts::TAU;
        let rate = MAX_MESSAGES_PER_SECOND * (0.6 + 0.4 * minute.sin());
        for session in &mut sessions {
            session.poll_egress(&mut Ignore);
            // A message lost while the members elect a leader is not sent again.
            let sent = session.offer(&[7; 256]);
            if sent.is_err() || session.is_closed() {
                *session = connect(&aeron);
            }
        }
        std::thread::sleep(Duration::from_secs_f64(1.0 / rate));
    }
}
