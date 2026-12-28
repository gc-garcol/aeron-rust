//! A standby for the local RFQ cluster, in `target/rfq-example/standby`.
//!
//! ```sh
//! # with the three rfq_node members running, from the repository root:
//! cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_standby
//! ```
//!
//! It shows the RFQs of the cluster as they change. When the cluster is lost, type `promote`: the
//! standby becomes a cluster of one member, with the RFQs, for clients to connect to:
//!
//! ```sh
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500 --endpoints 0=localhost:20250
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::ClusteredService;
use backup_example::console::Console;
use backup_example::standby::Standby;
use backup_example::{
    describe, election_config, standby_config, standby_dir, STANDBY_INGRESS_ENDPOINTS,
    STANDBY_MEMBERS,
};
use rfq_example::service::RfqService;

const TICK: Duration = Duration::from_millis(100);
const STATUS_INTERVAL: Duration = Duration::from_secs(2);

fn main() {
    let console = Console::default();
    let standby = Standby::launch(standby_config());
    println!("rfq standby started; commands: rfqs, promote, exit");
    if follow(&standby, &console) {
        serve(standby, &console);
    }
}

/// Runs as a standby; returns whether to take over.
fn follow(standby: &Standby, console: &Console) -> bool {
    let mut next_status = Instant::now();
    loop {
        if Instant::now() >= next_status {
            let (status, progress) = (standby.status(), standby.progress());
            let (instruments, rfqs) = standby.read(|e| (e.instruments().len(), e.rfqs().count()));
            println!(
                "standby: {} | service at {}: {instruments} instruments, {rfqs} rfqs",
                describe(&status),
                progress.log_position
            );
            if let Some(e) = progress.error.as_ref().or(status.errors.last()) {
                println!("  last error: {e}");
            }
            next_status = Instant::now() + STATUS_INTERVAL;
        }
        match console.next(TICK).as_deref() {
            Some("rfqs") => standby.read(|engine| {
                for r in engine.rfqs() {
                    println!(
                        "RFQ {}: {:?} {} {} price={} {}",
                        r.id(),
                        r.side(),
                        r.quantity(),
                        r.cusip(),
                        r.price(),
                        r.state().name()
                    );
                }
            }),
            Some("promote") if standby.is_following() => println!(
                "the cluster is still running: stop it first, or type 'promote force' if only \
                 this machine still reaches it"
            ),
            Some("promote" | "promote force") => return true,
            Some("exit") => return false,
            None | Some("") => {}
            Some(other) => println!("unknown command '{other}'; commands: rfqs, promote, exit"),
        }
    }
}

/// Runs as the only member of a new cluster.
fn serve(standby: Standby, console: &Console) {
    let config = ClusterNodeConfig::new(
        0,
        STANDBY_MEMBERS,
        &standby_dir(),
        Arc::new(|member, _| Box::new(RfqService::new(member)) as Box<dyn ClusteredService>),
    );
    let node: ClusterNode = standby.promote(ClusterNodeConfig {
        election: election_config(),
        ..config
    });
    println!("took over; clients: rfq_admin --endpoints {STANDBY_INGRESS_ENDPOINTS}");
    let mut next_status = Instant::now();
    while console.next(TICK).as_deref() != Some("exit") {
        if Instant::now() >= next_status {
            let s = node.status();
            println!(
                "member 0: {:?} term={} commit={} sessions={}",
                s.role, s.leadership_term_id, s.commit_position, s.sessions
            );
            if let Some(e) = s.errors.last() {
                println!("  last error: {e}");
            }
            next_status = Instant::now() + STATUS_INTERVAL;
        }
    }
}
