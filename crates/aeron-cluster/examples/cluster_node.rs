//! One member of a local 3-member cluster running an echo service.
//!
//! ```sh
//! cargo run -p aeron-cluster --example cluster_node -- 0   # in three terminals: 0, 1, 2
//! cargo run -p aeron-cluster-client --example cluster_client
//! ```
//!
//! Each member runs its own media driver and archive under `target/cluster-example/member-<id>`.

use std::sync::Arc;
use std::time::Duration;

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_sbe::cluster::CloseReason;

/// `id,ingress,consensus,log,catchup,archive` per member (upstream format).
pub const CLUSTER_MEMBERS: &str = "\
0,localhost:20110,localhost:20111,localhost:20112,localhost:20113,localhost:20114|\
1,localhost:20120,localhost:20121,localhost:20122,localhost:20123,localhost:20124|\
2,localhost:20130,localhost:20131,localhost:20132,localhost:20133,localhost:20134";

/// The application: replicated on every member, it sees the same messages in the same order.
struct EchoService;

impl ClusteredService for EchoService {
    fn on_start(&mut self, _cluster: &mut dyn Cluster, _snapshot: Option<&[u8]>) {}

    fn on_session_open(&mut self, _cluster: &mut dyn Cluster, session: &ClientSession, _t: i64) {
        println!("session {} opened", session.id);
    }

    fn on_session_close(
        &mut self,
        _cluster: &mut dyn Cluster,
        session: &ClientSession,
        _t: i64,
        reason: CloseReason,
    ) {
        println!("session {} closed: {reason:?}", session.id);
    }

    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _timestamp: i64,
        payload: &[u8],
    ) {
        // Only the leader sends egress; on followers `offer` is a no-op.
        if let Some(session) = session {
            cluster.offer(session.id, payload);
        }
    }

    fn on_timer_event(&mut self, _cluster: &mut dyn Cluster, _correlation_id: i64, _t: i64) {}

    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }

    fn on_role_change(&mut self, role: Role) {
        println!("role: {role:?}");
    }

    fn on_terminate(&mut self, _cluster: &mut dyn Cluster) {}
}

fn main() {
    let member_id: i32 = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .expect("usage: cluster_node <member id 0..=2>");
    let base_dir =
        std::path::Path::new("target/cluster-example").join(format!("member-{member_id}"));

    let mut config = ClusterNodeConfig::new(
        member_id,
        CLUSTER_MEMBERS,
        &base_dir,
        Arc::new(|_member, _service_id| Box::new(EchoService) as Box<dyn ClusteredService>),
    );
    // Keep the member's log and snapshots across restarts.
    config.fresh = false;
    config.election = ElectionConfig {
        election_timeout_ns: 1_000_000_000,
        leader_heartbeat_timeout_ns: 2_000_000_000,
        startup_canvass_timeout_ns: 5_000_000_000,
        ..ElectionConfig::default()
    };

    let node = ClusterNode::launch(config);
    loop {
        let s = node.status();
        println!(
            "member {member_id}: {:?} term={} leader={:?} commit={} sessions={}",
            s.role, s.leadership_term_id, s.leader_member_id, s.commit_position, s.sessions
        );
        for e in s.errors.iter().rev().take(1) {
            println!("  last error: {e}");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}
