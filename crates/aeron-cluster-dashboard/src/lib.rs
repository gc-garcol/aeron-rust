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
//! | `POST /api/snapshot` | Takes a cluster snapshot, when allowed |

mod history;
mod http;
mod json;

use std::io;
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use aeron_cluster::node::{ClusterNode, NodeMonitor};

use history::History;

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
    /// Lets the page take a cluster snapshot. Set it on every member.
    pub allow_snapshot: bool,
}

impl DashboardConfig {
    pub fn new(bind: &str, members: &str) -> Self {
        Self {
            name: "Aeron cluster".into(),
            bind: bind.into(),
            members: members.into(),
            allow_snapshot: false,
        }
    }
}

/// What the threads of a dashboard share.
struct Shared {
    monitor: NodeMonitor,
    name: String,
    members: Vec<(i32, String)>,
    allow_snapshot: bool,
    address: SocketAddr,
    history: Mutex<History>,
    stop: AtomicBool,
}

/// A running dashboard; stops when dropped.
pub struct Dashboard {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for Dashboard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dashboard")
            .field("address", &self.shared.address)
            .finish_non_exhaustive()
    }
}

impl Dashboard {
    /// Serves the dashboard of `node`. Fails when the address is taken or `members` is not valid.
    pub fn launch(node: &ClusterNode, config: DashboardConfig) -> io::Result<Self> {
        let members = parse_members(&config.members)?;
        let listener = std::net::TcpListener::bind(&config.bind)?;
        let monitor = node.monitor();
        let shared = Arc::new(Shared {
            history: Mutex::new(History::new(history::now_ms())),
            monitor,
            name: config.name,
            members,
            allow_snapshot: config.allow_snapshot,
            address: listener.local_addr()?,
            stop: AtomicBool::new(false),
        });
        let (sampler, server) = (Arc::clone(&shared), Arc::clone(&shared));
        let threads = vec![
            thread::Builder::new()
                .name("dashboard-sampler".into())
                .spawn(move || sample(&sampler))?,
            thread::Builder::new()
                .name("dashboard-server".into())
                .spawn(move || http::serve(&listener, &server))?,
        ];
        Ok(Self { shared, threads })
    }

    pub fn address(&self) -> SocketAddr {
        self.shared.address
    }

    pub fn close(&mut self) {
        self.shared.stop.store(true, Ordering::Release);
        // Wakes the server, which waits for a connection.
        let mut address = self.shared.address;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        let _ = TcpStream::connect_timeout(&address, Duration::from_secs(1));
        for t in self.threads.drain(..) {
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
    let invalid = |m: &str| {
        let text = format!("dashboard member '{m}' is not id=host:port");
        io::Error::new(io::ErrorKind::InvalidInput, text)
    };
    members
        .split(',')
        .map(|m| {
            let (id, address) = m.trim().split_once('=').ok_or_else(|| invalid(m))?;
            let (host, port) = address.rsplit_once(':').ok_or_else(|| invalid(m))?;
            // The address ends up in URLs and headers.
            let is_host = !host.is_empty()
                && host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-._[]:".contains(c));
            match (id.parse(), port.parse::<u16>()) {
                (Ok(id), Ok(_)) if is_host => Ok((id, address.to_ascii_lowercase())),
                _ => Err(invalid(m)),
            }
        })
        .collect()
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
}
