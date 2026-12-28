//! One member of a local 3-member cluster with a dashboard.
//!
//! ```sh
//! cargo run -p aeron-cluster-dashboard --example dashboard_node -- 0   # in three terminals: 0, 1, 2
//! cargo run -p aeron-cluster-dashboard --example dashboard_load        # optional: clients that send
//! cargo run -p aeron-cluster-dashboard --example dashboard_backup      # optional: a backup
//! ```
//!
//! Open <http://localhost:20319>; members 1 and 2 serve the same page on ports 20329 and 20339.
//! Each member keeps its files under `target/dashboard-example/member-<id>`.

use std::sync::Arc;
use std::time::Duration;

use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_dashboard::{Dashboard, DashboardConfig};
use aeron_sbe::cluster::CloseReason;

/// `id,ingress,consensus,log,catchup,archive` per member (upstream format).
const CLUSTER_MEMBERS: &str = "\
0,localhost:20310,localhost:20311,localhost:20312,localhost:20313,localhost:20314|\
1,localhost:20320,localhost:20321,localhost:20322,localhost:20323,localhost:20324|\
2,localhost:20330,localhost:20331,localhost:20332,localhost:20333,localhost:20334";
/// The dashboard of each member.
const DASHBOARDS: &str = "0=localhost:20319,1=localhost:20329,2=localhost:20339";
/// What `dashboard_backup` serves.
const BACKUPS: &str = "backup=localhost:20349";

/// Counts messages and answers with the count.
#[derive(Default)]
struct Counter(u64);

impl ClusteredService for Counter {
    fn on_start(&mut self, _cluster: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        self.0 = snapshot
            .and_then(|s| s.try_into().ok())
            .map_or(0, u64::from_le_bytes);
    }

    fn on_session_open(&mut self, _cluster: &mut dyn Cluster, _s: &ClientSession, _t: i64) {}

    fn on_session_close(
        &mut self,
        _cluster: &mut dyn Cluster,
        _session: &ClientSession,
        _t: i64,
        _reason: CloseReason,
    ) {
    }

    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _t: i64,
        _payload: &[u8],
    ) {
        self.0 += 1;
        if let Some(session) = session {
            cluster.offer(session.id, &self.0.to_le_bytes());
        }
    }

    fn on_timer_event(&mut self, _cluster: &mut dyn Cluster, _correlation_id: i64, _t: i64) {}

    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        self.0.to_le_bytes().to_vec()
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
        .filter(|id| (0..=2).contains(id))
        .expect("usage: dashboard_node <member id 0..=2>");
    let base_dir =
        std::path::Path::new("target/dashboard-example").join(format!("member-{member_id}"));
    let mut config = ClusterNodeConfig::new(
        member_id,
        CLUSTER_MEMBERS,
        &base_dir,
        Arc::new(|_member, _service_id| Box::<Counter>::default() as Box<dyn ClusteredService>),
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

    let bind = format!("127.0.0.1:{}", 20319 + 10 * member_id);
    let dashboard = Dashboard::launch(
        &node,
        DashboardConfig {
            name: "Counter cluster".into(),
            backups: BACKUPS.into(),
            allow_snapshot: true,
            ..DashboardConfig::new(&bind, DASHBOARDS)
        },
    )
    .expect("the dashboard starts");
    println!(
        "member {member_id} started; dashboard: http://localhost:{}",
        dashboard.address().port()
    );
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
