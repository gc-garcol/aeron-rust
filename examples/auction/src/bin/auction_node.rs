//! One member of the auction cluster: `auction_node <0-2>`.
//!
//! Keeps its files in `target/auction-example/member-<id>` (`AUCTION_DIR` for another place) across
//! restarts. Its dashboard is on `http://localhost:204<id+1>9`.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::ClusteredService;
use aeron_cluster_dashboard::{Dashboard, DashboardConfig};
use auction_example::addresses::{member_id, port, Addresses};
use auction_example::process::{data_dir, election_config, observe_member, stop_signal};
use auction_example::service::AuctionService;
use auction_example::telemetry;

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let member = member_id(std::env::args().nth(1)).ok_or("usage: auction_node <0-2>")?;
    let addresses = Addresses::from_env()?;
    let _telemetry = telemetry::init("auction-node", &format!("node-{member}"))?;

    let mut config = ClusterNodeConfig::new(
        member,
        &addresses.cluster_members(),
        &data_dir(&format!("member-{member}")),
        Arc::new(|member, _| Box::new(AuctionService::new(member)) as Box<dyn ClusteredService>),
    );
    config.fresh = false;
    config.replication_channel = format!("aeron:udp?endpoint={}:0", addresses.host(member));
    config.election = election_config();
    let node = ClusterNode::launch(config);
    observe_member(&node.monitor());

    let host = std::env::var("AUCTION_BIND").unwrap_or_else(|_| "127.0.0.1".into());
    let bind = format!("{host}:{}", port(member, 9));
    let mut config = DashboardConfig::new(&bind, &addresses.dashboards());
    config.name = "Auction cluster".into();
    config.allow_snapshot = true;
    // The member works without it.
    let dashboard = Dashboard::launch(&node, config)
        .inspect_err(|e| tracing::warn!("no dashboard on {bind}: {e}"));
    let dashboard_port = port(member, 9);
    tracing::info!(
        member,
        "started; dashboard on http://localhost:{dashboard_port}"
    );

    let stop = stop_signal()?;
    let mut last = None;
    while !stop.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(100));
        let error = node.status().errors.pop();
        if error != last {
            if let Some(e) = &error {
                tracing::warn!(member, "cluster: {e}");
            }
            last = error;
        }
    }
    tracing::info!(member, "stopping");
    drop(dashboard);
    drop(node);
    Ok(())
}
