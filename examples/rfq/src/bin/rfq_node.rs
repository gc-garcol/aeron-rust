//! One member of the local 3-member RFQ cluster.
//!
//! ```sh
//! # three terminals, from the repository root:
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 0
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 2
//! ```
//!
//! Each member keeps its log and snapshots under `target/rfq-example/member-<id>` across
//! restarts. Type `snapshot` in the leader's terminal to take a cluster snapshot.
//! Its status is served as JSON on `http://localhost:202<id>9/status`.

use std::io::BufRead;
use std::sync::mpsc::{self, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aeron_cluster::election::ElectionConfig;
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClusteredService, ToggleState};
use rfq_example::dashboard::{dashboard_port, serve, status_json};
use rfq_example::local_cluster::{member_dir, parse_member_id, CLUSTER_MEMBERS};
use rfq_example::service::RfqService;

fn main() {
    let arg = std::env::args().nth(1);
    let member_id = match parse_member_id(arg.as_deref()) {
        Ok(id) => id,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };

    let mut config = ClusterNodeConfig::new(
        member_id,
        CLUSTER_MEMBERS,
        &member_dir(member_id),
        Arc::new(|member, _service_id| {
            Box::new(RfqService::new(member)) as Box<dyn ClusteredService>
        }),
    );
    // Keep the member's log and snapshots across restarts (Req 16.2).
    config.fresh = false;
    config.election = ElectionConfig {
        election_timeout_ns: 1_000_000_000,
        leader_heartbeat_timeout_ns: 2_000_000_000,
        startup_canvass_timeout_ns: 5_000_000_000,
        ..ElectionConfig::default()
    };
    let node = ClusterNode::launch(config);
    println!("rfq member {member_id} started; commands: snapshot, exit");

    let served = Arc::new(Mutex::new(status_json(member_id, &node.status())));
    match serve(dashboard_port(member_id), Arc::clone(&served)) {
        Ok(address) => println!("status: http://localhost:{}/status", address.port()),
        // The member works without it.
        Err(e) => eprintln!("no status page on port {}: {e}", dashboard_port(member_id)),
    }

    let (lines, input) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if lines.send(line).is_err() {
                break;
            }
        }
    });

    let mut next_status = Instant::now();
    let mut next_served = Instant::now();
    loop {
        if Instant::now() >= next_served {
            *served.lock().expect("status lock") = status_json(member_id, &node.status());
            next_served = Instant::now() + Duration::from_millis(200);
        }
        if Instant::now() >= next_status {
            let s = node.status();
            println!(
                "member {member_id}: {:?} term={} leader={:?} commit={} sessions={} snapshots={}",
                s.role,
                s.leadership_term_id,
                s.leader_member_id,
                s.commit_position,
                s.sessions,
                s.snapshots.len()
            );
            if let Some(e) = s.errors.last() {
                println!("  last error: {e}");
            }
            next_status = Instant::now() + Duration::from_secs(2);
        }
        match input.try_recv() {
            Ok(line) => match line.trim() {
                // Effective on the leader, which snapshots every member at the same position.
                "snapshot" => {
                    node.set_control_toggle(ToggleState::Snapshot);
                    println!("snapshot requested");
                }
                "exit" => break,
                "" => {}
                other => println!("unknown command '{other}'; commands: snapshot, exit"),
            },
            Err(TryRecvError::Empty) => std::thread::sleep(Duration::from_millis(50)),
            // stdin closed (e.g. running in the background): keep serving.
            Err(TryRecvError::Disconnected) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
    drop(node);
}
