//! What a backup or a standby serves for the dashboards of the members.

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;

use aeron_cluster::node::{BackupMonitor, ClusterBackup};

use crate::history::now_ms;
use crate::http::{is_local, is_same, Request, Response, Server, Site};
use crate::json::Object;
use crate::parse_address;

/// How far the service of a standby is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServiceProgress {
    /// The service applied the copied log up to here.
    pub log_position: i64,
    /// Why it does not go on, if so.
    pub error: Option<String>,
}

/// Reads the progress of a standby's service.
pub type ServiceProgressSource = Arc<dyn Fn() -> ServiceProgress + Send + Sync>;

#[derive(Clone)]
pub struct BackupDashboardConfig {
    /// Address to listen on; port 0 picks a free one.
    pub bind: String,
    /// `host:port` as the members reach it; what they have in
    /// [`DashboardConfig::backups`](crate::DashboardConfig::backups).
    pub address: String,
    /// Set for a standby, which applies the copied log to a service. `None` for a backup, which
    /// only stores it.
    pub service: Option<ServiceProgressSource>,
}

impl std::fmt::Debug for BackupDashboardConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupDashboardConfig")
            .field("bind", &self.bind)
            .field("address", &self.address)
            .field("is_standby", &self.service.is_some())
            .finish()
    }
}

impl BackupDashboardConfig {
    /// For a backup.
    pub fn new(bind: &str, address: &str) -> Self {
        Self {
            bind: bind.into(),
            address: address.into(),
            service: None,
        }
    }
}

struct BackupSite {
    monitor: BackupMonitor,
    service: Option<ServiceProgressSource>,
    address: String,
    bound: SocketAddr,
}

/// Serves the state of a backup or a standby to the dashboards of the members; stops when
/// dropped. It has no page of its own.
pub struct BackupDashboard {
    server: Server,
}

impl std::fmt::Debug for BackupDashboard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupDashboard")
            .field("address", &self.server.address())
            .finish_non_exhaustive()
    }
}

impl BackupDashboard {
    /// Fails when the address to listen on is taken or `address` is not `host:port`.
    pub fn launch(backup: &ClusterBackup, config: BackupDashboardConfig) -> io::Result<Self> {
        let address = parse_address(&config.address).ok_or_else(|| {
            let text = format!("backup address '{}' is not host:port", config.address);
            io::Error::new(io::ErrorKind::InvalidInput, text)
        })?;
        let listener = TcpListener::bind(&config.bind)?;
        let site = Arc::new(BackupSite {
            monitor: backup.monitor(),
            service: config.service,
            address,
            bound: listener.local_addr()?,
        });
        let server = Server::launch(listener, Arc::default(), site)?;
        Ok(Self { server })
    }

    pub fn address(&self) -> SocketAddr {
        self.server.address()
    }

    pub fn close(&mut self) {
        self.server.close();
    }
}

impl Site for BackupSite {
    fn respond(&self, request: &Request<'_>) -> Response {
        let is_this = |h| is_local(h, self.bound) || is_same(h, &self.address);
        if !request.header("Host").is_some_and(is_this) {
            return Response::error("403 Forbidden", "not an address of this backup");
        }
        match (request.method, request.path) {
            ("GET", "/api/backup") => Response::json(self.json()),
            ("GET", _) => Response::error("404 Not Found", "the members serve the page"),
            _ => Response::error("405 Method Not Allowed", "method not allowed"),
        }
    }
}

impl BackupSite {
    fn json(&self) -> String {
        let status = self.monitor.status();
        let snapshots = status.snapshots.iter().map(|(term, position)| {
            Object::new()
                .number("term", *term)
                .number("position", *position)
                .end()
        });
        let errors = status.error_records.iter().map(|e| {
            Object::new()
                .number("time", e.time_ms)
                .number("count", e.count)
                .string("message", &e.message)
                .end()
        });
        let service = self.service.as_ref().map_or("null".into(), |progress| {
            let progress = progress();
            let service = Object::new().number("position", progress.log_position);
            match &progress.error {
                Some(e) => service.string("error", e),
                None => service.raw("error", "null"),
            }
            .end()
        });
        Object::new()
            .number("now", now_ms())
            .number("started", status.started_ms)
            .number("updated", status.updated_ms)
            .variant("state", Some(status.state))
            .optional("source", status.source_member_id)
            .optional("leader", status.leader_member_id)
            .optional("term", status.leadership_term_id)
            .number("position", status.live_log_position)
            .raw("service", &service)
            .array("snapshots", snapshots)
            .array("errors", errors)
            .number("errorCount", status.error_count)
            .end()
    }
}
