//! Interactive RFQ client: sends commands as one user and prints replies and broadcasts.
//!
//! Start the cluster first (see `rfq_node`), then one admin per user, e.g. in two terminals:
//!
//! ```sh
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 501
//! ```
//!
//! Then, for example: `instrument-add AAA 10` and `rfq-create AAA 100 buy` as 500,
//! `rfq-quote 1 99` as 501, `rfq-accept 1` as 500. Type `help` for every command.

use std::io::BufRead;
use std::sync::mpsc::{self, TryRecvError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use rfq_example::admin::{self, AdminCommand, CorrelationIds};
use rfq_example::protocol::Message;

/// Prints every egress message on one line.
struct Printer;

impl EgressListener for Printer {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        match Message::decode(payload) {
            Ok(m) => println!("< {}", admin::describe(&m)),
            Err(e) => println!("< undecodable egress: {e}"),
        }
    }

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        println!("< new leader: member {leader} (term {term})");
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn send(cluster: &mut AeronCluster<'_>, bytes: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match cluster.offer(bytes) {
            Ok(r) if r.is_success() => return,
            Ok(_) if Instant::now() < deadline => {
                cluster.poll_egress(&mut Printer);
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(r) => {
                println!("! not sent: {r:?}");
                return;
            }
            Err(e) => {
                println!("! not sent: {e}");
                return;
            }
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let env_user = std::env::var("USER_ID").ok();
    let opts = match admin::parse_args(&args, env_user.as_deref()) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{e}\n{}", admin::ADMIN_USAGE);
            std::process::exit(2);
        }
    };

    // The client needs a media driver; this one is embedded in the process.
    let aeron_dir = std::env::temp_dir().join(format!("rfq-admin-{}", std::process::id()));
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().expect("utf-8 temp dir"))
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED");
    let mut driver = MediaDriver::launch(DriverConfig::from_properties(&props).expect("config"))
        .expect("media driver");
    let aeron = Aeron::connect(Context::new(&aeron_dir)).expect("aeron client");
    let ctx = AeronClusterContext {
        ingress_channel: "aeron:udp?term-length=64k".into(),
        ingress_endpoints: Some(opts.ingress_endpoints.clone()),
        egress_channel: "aeron:udp?endpoint=localhost:0".into(),
        message_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let mut cluster = match AeronCluster::connect(&aeron, ctx) {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "cannot connect to the RFQ cluster at {}: {e}",
                opts.ingress_endpoints
            );
            driver.close();
            std::process::exit(1);
        }
    };
    println!(
        "user {} connected (session {}, leader {}); type 'help' for commands",
        opts.user_id,
        cluster.cluster_session_id(),
        cluster.leader_member_id()
    );

    // A thread only reads lines, so egress and keep-alives keep flowing while we wait.
    let (lines, input) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if lines.send(line).is_err() {
                break;
            }
        }
    });

    let mut ids = CorrelationIds::new();
    loop {
        let work = cluster.poll_egress(&mut Printer);
        if cluster.is_closed() {
            println!("! the cluster closed the session");
            break;
        }
        match input.try_recv() {
            Ok(line) => match admin::parse_line(&line, opts.user_id, now_ms(), ids.next_id()) {
                Ok(AdminCommand::Send(m)) => match m.to_bytes() {
                    Ok(bytes) => send(&mut cluster, &bytes),
                    Err(e) => println!("! {e}"),
                },
                Ok(AdminCommand::Help) => println!("{}", admin::USAGE),
                Ok(AdminCommand::Exit) => break,
                Ok(AdminCommand::Empty) => {}
                Err(e) => println!("! {e}"),
            },
            Err(TryRecvError::Disconnected) => break,
            Err(TryRecvError::Empty) => {
                if work == 0 {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
    cluster.close();
    driver.close();
}
