//! A web dashboard for the members of an Aeron cluster.
//!
//! Each member serves the dashboard next to its [`ClusterNode`] and keeps the history of its own
//! last 15 minutes. The page shows all members: the one that serves it reads the others.
//!
//! ```no_run
//! # fn node() -> aeron_cluster::node::ClusterNode { unimplemented!() }
//! use aeron_cluster_dashboard::{Dashboard, DashboardConfig};
//!
//! let node = node();
//! let config = DashboardConfig::new(
//!     "127.0.0.1:20319",
//!     "0=localhost:20319,1=localhost:20329,2=localhost:20339",
//! );
//! let dashboard = Dashboard::launch(&node, config)?;
//! println!("http://{}", dashboard.address());
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! Backups and standbys are processes of their own: each serves its state with a
//! [`BackupDashboard`], and the page shows those named in [`DashboardConfig::backups`].
//!
//! There is no login and no encryption. Whoever reaches the port sees the cluster, its clients'
//! channels and its errors, so listen on localhost or on a network you trust. The dashboard only
//! reads, unless [`DashboardConfig::allow_snapshot`] is set.
//!
//! | Request | Answer |
//! |---------|--------|
//! | `GET /` | The page |
//! | `GET /api/cluster` | Name, members and their dashboards |
//! | `GET /api/member` | This member |
//! | `GET /api/member/<id>` | That member, read from its dashboard |
//! | `GET /api/backup/<name>` | That backup, read from its [`BackupDashboard`] |
//! | `POST /api/snapshot` | Takes a cluster snapshot, when allowed |

mod backup;
mod history;
mod http;
mod json;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use aeron_cluster::node::{ClusterNode, NodeMonitor};

pub use backup::{BackupDashboard, BackupDashboardConfig, ServiceProgress, ServiceProgressSource};

use history::History;
use http::Server;

/// How often the member is looked at.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone)]
pub struct DashboardConfig {
    /// Shown as the title.
    pub name: String,
    /// Address to listen on; port 0 picks a free one.
    pub bind: String,
    /// `id=host:port,...`: the dashboard of every member, this one included, as the other members
    /// and browsers reach it.
    pub members: String,
    /// `name=host:port,...`: the [`BackupDashboard`] of every backup and standby, as the members
    /// reach it. Names are letters, digits, `-` and `_`. Empty when there is none.
    pub backups: String,
    /// Lets the page take a cluster snapshot. Set it on every member.
    pub allow_snapshot: bool,
}

impl DashboardConfig {
    pub fn new(bind: &str, members: &str) -> Self {
        Self {
            name: "Aeron cluster".into(),
            bind: bind.into(),
            members: members.into(),
            backups: String::new(),
            allow_snapshot: false,
        }
    }
}

/// What the threads of a dashboard share.
struct Shared {
    monitor: NodeMonitor,
    name: String,
    members: Vec<(i32, String)>,
    backups: Vec<(String, String)>,
    allow_snapshot: bool,
    address: SocketAddr,
    history: Mutex<History>,
    stop: Arc<AtomicBool>,
}

/// A running dashboard; stops when dropped.
pub struct Dashboard {
    server: Server,
    sampler: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for Dashboard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dashboard")
            .field("address", &self.server.address())
            .finish_non_exhaustive()
    }
}

impl Dashboard {
    /// Serves the dashboard of `node`. Fails when the address is taken, or `members` or
    /// `backups` is not valid.
    pub fn launch(node: &ClusterNode, config: DashboardConfig) -> io::Result<Self> {
        let members = parse_members(&config.members)?;
        let backups = parse_backups(&config.backups)?;
        let stop = Arc::<AtomicBool>::default();
        let listener = std::net::TcpListener::bind(&config.bind)?;
        let monitor = node.monitor();
        let shared = Arc::new(Shared {
            history: Mutex::new(History::new(history::now_ms())),
            monitor,
            name: config.name,
            members,
            backups,
            allow_snapshot: config.allow_snapshot,
            address: listener.local_addr()?,
            stop: Arc::clone(&stop),
        });
        let for_sampler = Arc::clone(&shared);
        let mut dashboard = Self {
            server: Server::launch(listener, stop, shared)?,
            sampler: None,
        };
        let sampler = thread::Builder::new().name("dashboard-sampler".into());
        dashboard.sampler = Some(sampler.spawn(move || sample(&for_sampler))?);
        Ok(dashboard)
    }

    pub fn address(&self) -> SocketAddr {
        self.server.address()
    }

    pub fn close(&mut self) {
        self.server.close();
        if let Some(t) = self.sampler.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Dashboard {
    fn drop(&mut self) {
        self.close();
    }
}

fn sample(shared: &Shared) {
    while !shared.stop.load(Ordering::Acquire) {
        let (status, details) = (shared.monitor.status(), shared.monitor.details());
        shared
            .history
            .lock()
            .expect("history lock")
            .observe(history::now_ms(), &status, &details);
        thread::sleep(SAMPLE_INTERVAL);
    }
}

fn parse_members(members: &str) -> io::Result<Vec<(i32, String)>> {
    parse_addresses(members, |id| id.parse().ok())
}

fn parse_backups(backups: &str) -> io::Result<Vec<(String, String)>> {
    if backups.trim().is_empty() {
        return Ok(Vec::new());
    }
    // The name ends up in URLs.
    let is_name = |c: char| c.is_ascii_alphanumeric() || "-_".contains(c);
    parse_addresses(backups, |name| {
        (!name.is_empty() && name.chars().all(is_name)).then(|| name.to_string())
    })
}

/// Parses `key=host:port,...`.
fn parse_addresses<K>(list: &str, key: impl Fn(&str) -> Option<K>) -> io::Result<Vec<(K, String)>> {
    list.split(',')
        .map(|entry| {
            let parsed = entry
                .trim()
                .split_once('=')
                .and_then(|(k, address)| Some((key(k)?, parse_address(address)?)));
            parsed.ok_or_else(|| {
                let text = format!("dashboard address '{entry}' is not name=host:port");
                io::Error::new(io::ErrorKind::InvalidInput, text)
            })
        })
        .collect()
}

fn parse_address(address: &str) -> Option<String> {
    let (host, port) = address.rsplit_once(':')?;
    port.parse::<u16>().ok()?;
    // The address ends up in URLs and headers.
    let is_host = |c: char| c.is_ascii_alphanumeric() || "-._[]:".contains(c);
    (!host.is_empty() && host.chars().all(is_host)).then(|| address.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn members_are_parsed() {
        assert_eq!(
            parse_members("0=localhost:1, 1=Host-1.example:2").unwrap(),
            [(0, "localhost:1".into()), (1, "host-1.example:2".into())]
        );
        for bad in [
            "",
            "0",
            "0=host",
            "x=host:1",
            "0=:1",
            "0=h:99999",
            "0=a b:1",
        ] {
            assert!(parse_members(bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn backups_are_optional_and_have_simple_names() {
        assert_eq!(parse_backups("").unwrap(), []);
        assert_eq!(
            parse_backups("backup=b:1, stand-by_2=S:2").unwrap(),
            [
                ("backup".to_string(), "b:1".to_string()),
                ("stand-by_2".into(), "s:2".into())
            ]
        );
        for bad in ["b", "=h:1", "a/b=h:1", "b=h"] {
            assert!(parse_backups(bad).is_err(), "{bad}");
        }
    }
}
