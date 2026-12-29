//! Cluster benchmark: commands echoed by a 3-member [`ClusterNode`] cluster on this host.
//!
//! A command goes from an `AeronCluster` client over UDP to the leader, is replicated and
//! committed, is echoed by the service and comes back over UDP.
//!
//! [`BenchCluster`] runs the client and all members in this process, [`ClusterProcesses`] each
//! member in its own. They share the CPUs of the host, so results describe the host as much as
//! the code.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster::election::Role;
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::{CloseReason, EventCode};

use crate::drive::{drive, Echoes, Port, Report, Run};
use crate::ports::free_port;
use crate::process::Process;

/// Longest payload that fits one fragment of the default MTU behind the session header.
pub const MAX_PAYLOAD_LENGTH: usize = 1_300;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

struct Echo;

impl ClusteredService for Echo {
    fn on_start(&mut self, _c: &mut dyn Cluster, _s: Option<&[u8]>) {}
    fn on_session_open(&mut self, _c: &mut dyn Cluster, _s: &ClientSession, _t: i64) {}
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        _s: &ClientSession,
        _t: i64,
        _r: CloseReason,
    ) {
    }
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _t: i64,
        payload: &[u8],
    ) {
        if let Some(s) = session {
            cluster.offer(s.id, payload);
        }
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, _id: i64, _t: i64) {}
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

/// A new 3-member cluster and a media driver for its clients. Everything is deleted on drop.
pub struct BenchCluster {
    nodes: Vec<ClusterNode>,
    driver: MediaDriver,
    ingress_endpoints: String,
    base_dir: PathBuf,
}

impl BenchCluster {
    /// Starts the members, with the defaults of [`ClusterNodeConfig`], and waits for a leader.
    pub fn launch() -> Result<Self, String> {
        let base_dir =
            std::env::temp_dir().join(format!("aeron-bench-cluster-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base_dir);
        let (members, ingress_endpoints) = addresses();
        let mut props = Properties::new();
        props
            .set(
                prop::AERON_DIR,
                base_dir.join("client").to_str().ok_or("temp dir")?,
            )
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "backoff")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true");
        let config = DriverConfig::from_properties(&props).map_err(|e| e.to_string())?;
        let driver = MediaDriver::launch(config).map_err(|e| e.to_string())?;
        let mut cluster = Self {
            nodes: Vec::new(),
            driver,
            ingress_endpoints,
            base_dir,
        };
        for id in 0..3 {
            cluster
                .nodes
                .push(ClusterNode::launch(ClusterNodeConfig::new(
                    id,
                    &members,
                    &cluster.base_dir.join(format!("member-{id}")),
                    Arc::new(|_, _| Box::new(Echo) as Box<dyn ClusteredService>),
                )));
        }
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        while !cluster.nodes.iter().any(|n| {
            let s = n.status();
            s.role == Some(Role::Leader) && s.election_state.is_none()
        }) {
            if Instant::now() >= deadline {
                return Err(format!("no leader: {}", cluster.errors()));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(cluster)
    }

    fn errors(&self) -> String {
        let errors = self.nodes.iter().map(|n| (n.member_id(), n.status()));
        errors
            .map(|(id, s)| format!("member {id}: {:?} {:?}", s.role, s.errors))
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Connects a client and drives `run`. Fails when the leader changes, or an echo is lost or
    /// out of order: such a run does not measure the steady state.
    pub fn run(&self, run: Run) -> Result<Report, String> {
        let mut ctx = Context::new(self.base_dir.join("client"));
        ctx.idle_sleep = Duration::from_millis(1);
        let aeron = Aeron::connect(ctx).map_err(|e| e.to_string())?;
        let ctx = AeronClusterContext {
            ingress_endpoints: Some(self.ingress_endpoints.clone()),
            message_timeout: CONNECT_TIMEOUT,
            ..Default::default()
        };
        let client = AeronCluster::connect(&aeron, ctx).map_err(|e| e.to_string())?;
        let mut port = ClusterPort(client);
        let report = drive(&mut port, run).map_err(|e| format!("{e} ({})", self.errors()));
        port.0.close();
        report
    }
}

impl Drop for BenchCluster {
    fn drop(&mut self) {
        self.nodes.clear();
        self.driver.close();
        let _ = std::fs::remove_dir_all(&self.base_dir);
    }
}

struct ClusterPort<'a>(AeronCluster<'a>);

impl Port for ClusterPort<'_> {
    fn offer(&mut self, payload: &[u8]) -> Result<bool, String> {
        let result = self.0.offer(payload).map_err(|e| e.to_string())?;
        Ok(result.is_success())
    }

    fn poll(&mut self, echoes: &mut Echoes) -> usize {
        self.0.poll_egress(echoes)
    }

    fn idle(&mut self) {
        std::thread::yield_now();
    }
}

impl EgressListener for Echoes {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        self.on_echo(payload);
    }

    fn on_session_event(
        &mut self,
        _correlation_id: i64,
        _session: i64,
        _term: i64,
        _leader: i32,
        code: EventCode,
        detail: &str,
    ) {
        self.fail(format!("session event {code:?}: {detail}"));
    }

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        self.fail(format!(
            "member {leader} became leader in term {term} during the run"
        ));
    }
}

/// How the members of [`ClusterProcesses`] are configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    /// The defaults of [`ClusterNodeConfig`]: idle threads sleep.
    Default,
    /// Idle threads yield instead of sleeping, and the driver has larger buffers. Meant for hosts
    /// with a core for each of the three threads of a member.
    LowLatency,
}

impl Profile {
    pub const ALL: [Profile; 2] = [Profile::Default, Profile::LowLatency];

    pub fn name(self) -> &'static str {
        match self {
            Profile::Default => "default",
            Profile::LowLatency => "low-latency",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.name() == name)
    }

    fn apply(self, config: &mut ClusterNodeConfig) {
        if self == Profile::LowLatency {
            config.idle_sleep = Duration::ZERO;
            config.archive_idle_sleep = Duration::ZERO;
            config.driver_properties = [
                (prop::SHARED_IDLE_STRATEGY, "yield"),
                (prop::TERM_BUFFER_LENGTH, "1m"),
                (prop::IPC_TERM_BUFFER_LENGTH, "1m"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .to_vec();
        }
    }
}

/// Runs a member until the process that started this one ends it.
pub fn run_member(id: i32, members: &str, dir: &Path, profile: Profile) {
    let mut config = ClusterNodeConfig::new(
        id,
        members,
        dir,
        Arc::new(|_, _| Box::new(Echo) as Box<dyn ClusteredService>),
    );
    profile.apply(&mut config);
    let node = ClusterNode::launch(config);
    crate::process::ready();
    crate::process::wait_for_stop();
    for error in node.status().errors {
        eprintln!("member {id}: {error}");
    }
}

/// A new 3-member cluster with a process for each member, and one for the media driver of the
/// client. Everything is deleted on drop.
pub struct ClusterProcesses {
    members: Vec<Process>,
    driver: Option<Process>,
    ingress_endpoints: String,
    base_dir: PathBuf,
}

impl ClusterProcesses {
    pub fn launch(profile: Profile) -> Result<Self, String> {
        let base_dir = std::env::temp_dir().join(format!(
            "aeron-bench-cluster-{}-{}",
            profile.name(),
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base_dir);
        let (members, ingress_endpoints) = addresses();
        let mut cluster = Self {
            members: Vec::new(),
            driver: None,
            ingress_endpoints,
            base_dir,
        };
        let idle = match profile {
            Profile::Default => "backoff",
            Profile::LowLatency => "yield",
        };
        let client_dir = cluster.base_dir.join("client");
        cluster.driver = Some(Process::driver(&client_dir, "SHARED", idle)?);
        for id in 0..3 {
            let dir = cluster.base_dir.join(format!("member-{id}"));
            cluster.members.push(Process::start(&[
                "member",
                &id.to_string(),
                &members,
                &dir.to_string_lossy(),
                profile.name(),
            ])?);
        }
        for member in &mut cluster.members {
            member.wait_ready()?;
        }
        Ok(cluster)
    }

    /// Like [`BenchCluster::run`]. Also returns the CPUs the members kept busy, on Linux.
    pub fn run(&self, run: Run) -> Result<(Report, Option<f64>), String> {
        let cpu = || {
            self.members
                .iter()
                .map(Process::cpu_seconds)
                .sum::<Option<f64>>()
        };
        let mut ctx = Context::new(self.base_dir.join("client"));
        ctx.idle_sleep = Duration::from_millis(1);
        let aeron = Aeron::connect(ctx).map_err(|e| e.to_string())?;
        let ctx = AeronClusterContext {
            ingress_endpoints: Some(self.ingress_endpoints.clone()),
            message_timeout: CONNECT_TIMEOUT,
            ..Default::default()
        };
        let client = AeronCluster::connect(&aeron, ctx).map_err(|e| e.to_string())?;
        let mut port = ClusterPort(client);
        let (begin, cpu_begin) = (Instant::now(), cpu());
        let report = drive(&mut port, run);
        let (elapsed, cpu_end) = (begin.elapsed().as_secs_f64(), cpu());
        port.0.close();
        let cpus = cpu_begin.zip(cpu_end).map(|(a, b)| (b - a) / elapsed);
        Ok((report?, cpus))
    }
}

impl Drop for ClusterProcesses {
    fn drop(&mut self) {
        self.members.clear();
        self.driver = None;
        let _ = std::fs::remove_dir_all(&self.base_dir);
    }
}

/// `(cluster members, ingress endpoints)` of three members on free ports.
fn addresses() -> (String, String) {
    let mut members = Vec::new();
    let mut ingress = Vec::new();
    for id in 0..3 {
        let p: Vec<String> = (0..5)
            .map(|_| format!("localhost:{}", free_port()))
            .collect();
        members.push(format!("{id},{}", p.join(",")));
        ingress.push(format!("{id}={}", p[0]));
    }
    (members.join("|"), ingress.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drive::Load;

    #[test]
    fn commands_are_echoed_under_every_load() {
        let cluster = BenchCluster::launch().unwrap();
        for load in [Load::Window(1), Load::Window(32), Load::Rate(500.0)] {
            let run = Run {
                load,
                warmup: 10,
                commands: 100,
                payload_length: 32,
            };
            let report = cluster.run(run).unwrap();
            assert_eq!(report.latency.count(), 100);
            assert!(report.commands_per_sec > 0.0);
        }
    }
}
