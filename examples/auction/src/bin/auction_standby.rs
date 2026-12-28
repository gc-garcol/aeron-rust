//! Follows the auction cluster and takes over when told to. Files in
//! `target/auction-example/standby`.
//!
//! ```sh
//! curl localhost:20459/status
//! curl -X POST localhost:20459/promote              # refuses while the cluster still runs
//! curl -X POST "localhost:20459/promote?force=true"
//! ```

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};

use aeron_cluster::election::Role;
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::ClusteredService;
use auction_example::addresses::{Addresses, STANDBY_HTTP_PORT};
use auction_example::domain::Engine;
use auction_example::gateway::stopped;
use auction_example::process::{
    backup_dashboard, data_dir, election_config, observe_backup, observe_member,
};
use auction_example::service::AuctionService;
use auction_example::standby::Standby;
use auction_example::telemetry;
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

enum Mode {
    Following(Standby),
    Promoted(ClusterNode),
    /// Between the two.
    Promoting,
}

#[derive(Clone)]
struct App {
    mode: Arc<Mutex<Mode>>,
    addresses: Addresses,
}

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let addresses = Addresses::from_env()?;
    let ip: IpAddr = std::env::var("AUCTION_BIND")
        .unwrap_or_else(|_| "127.0.0.1".into())
        .parse()
        .map_err(|e| format!("AUCTION_BIND: {e}"))?;
    let _telemetry = telemetry::init("auction-standby", "standby")?;
    let standby = Standby::launch(addresses.standby(&data_dir("standby")));
    // Stays when the standby takes over, and then says that it stopped copying.
    let _dashboard = standby
        .serve_dashboard(backup_dashboard(&addresses.standby_dashboard()))
        .inspect_err(|e| tracing::warn!("not on the dashboard: {e}"));
    let mode = Arc::new(Mutex::new(Mode::Following(standby)));
    let for_metrics = Arc::clone(&mode);
    observe_backup(move || match &*for_metrics.lock().expect("mode lock") {
        Mode::Following(s) => s.status(),
        _ => Default::default(),
    });
    let app = App {
        mode: Arc::clone(&mode),
        addresses,
    };
    let router = Router::new()
        .route("/status", get(status))
        .route("/promote", post(promote))
        .with_state(app);
    let result = tokio::runtime::Runtime::new()
        .map_err(|e| e.to_string())?
        .block_on(async {
            let address = SocketAddr::new(ip, STANDBY_HTTP_PORT);
            let listener = tokio::net::TcpListener::bind(address).await?;
            tracing::info!("standby started; http://localhost:{STANDBY_HTTP_PORT}/status");
            tokio::select! {
                result = async { axum::serve(listener, router).await } => result,
                () = stopped() => Ok(()),
            }
        })
        .map_err(|e| format!("http: {e}"));
    tracing::info!("stopping");
    // Closes the backup or the member.
    *mode.lock().expect("mode lock") = Mode::Promoting;
    result
}

async fn status(State(app): State<App>) -> Json<Value> {
    Json(match &*app.mode.lock().expect("mode lock") {
        Mode::Following(s) => {
            let (status, progress) = (s.status(), s.progress());
            let count = |e: &Engine| (e.auctions.open(), e.auctions.len());
            let (open, all) = s.read(count);
            json!({
                "mode": "following",
                "following": s.is_following(),
                "source_member": status.source_member_id,
                "log_position": status.live_log_position,
                "applied_position": progress.log_position,
                "auctions": all,
                "open_auctions": open,
                "error": progress.error.or(status.errors.last().cloned()),
            })
        }
        Mode::Promoted(node) => {
            let s = node.status();
            json!({
                "mode": "promoted",
                "leading": s.role == Some(Role::Leader) && s.election_state.is_none(),
                "log_position": s.commit_position,
                "sessions": s.sessions,
                "error": s.errors.last(),
            })
        }
        Mode::Promoting => json!({ "mode": "promoting" }),
    })
}

#[derive(Deserialize)]
struct Promote {
    #[serde(default)]
    force: bool,
}

async fn promote(
    State(app): State<App>,
    Query(q): Query<Promote>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    let refuse = |status, text: &str| (status, Json(json!({ "error": text })));
    // Any web page may post to localhost, but not without an Origin.
    if headers.contains_key(header::ORIGIN) {
        return refuse(StatusCode::FORBIDDEN, "not from a web page");
    }
    let standby = {
        let mut mode = app.mode.lock().expect("mode lock");
        match &*mode {
            Mode::Following(s) if s.is_following() && !q.force => {
                return refuse(
                    StatusCode::CONFLICT,
                    "the cluster is still running: stop it first, or use ?force=true if only \
                     this machine still reaches it",
                );
            }
            // Not a copy but an empty cluster, which clients would take for the lost one.
            Mode::Following(s) if s.progress().log_position == 0 => {
                return refuse(StatusCode::CONFLICT, "nothing was copied yet");
            }
            Mode::Following(_) => {}
            _ => return refuse(StatusCode::CONFLICT, "already promoted"),
        }
        match std::mem::replace(&mut *mode, Mode::Promoting) {
            Mode::Following(s) => s,
            _ => unreachable!("checked above"),
        }
    };
    tracing::warn!("taking over");
    let started = tokio::task::spawn_blocking(move || {
        let mut config = ClusterNodeConfig::new(
            0,
            &app.addresses.standby_member(),
            &data_dir("standby"),
            Arc::new(|member, _| {
                Box::new(AuctionService::new(member)) as Box<dyn ClusteredService>
            }),
        );
        config.election = election_config();
        config.replication_channel =
            format!("aeron:udp?endpoint={}:0", app.addresses.standby_host());
        let node = standby.promote(config);
        observe_member(&node.monitor());
        *app.mode.lock().expect("mode lock") = Mode::Promoted(node);
    })
    .await;
    match started {
        Ok(()) => (StatusCode::OK, Json(json!({ "mode": "promoted" }))),
        Err(e) => refuse(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}
