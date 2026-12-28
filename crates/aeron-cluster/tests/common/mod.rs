//! A 3-member cluster in the test process, with a client.

// Each test file uses a part of it.
#![allow(dead_code)]

#[path = "../../../../test-support/free_port.rs"]
mod ports;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::CloseReason;
pub use ports::free_port;

/// The tests start whole clusters; run them one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

pub const ELECTION_TIMEOUT: Duration = Duration::from_millis(500);
pub const STEP_TIMEOUT: Duration = Duration::from_secs(30);

/// Payloads each member's service holds, in order: from its snapshot and received since.
pub type Received = Arc<Mutex<HashMap<i32, Vec<Vec<u8>>>>>;

/// Stores every session message it is given.
pub struct RecordingService {
    pub member_id: i32,
    pub received: Received,
}

impl ClusteredService for RecordingService {
    fn on_start(&mut self, _cluster: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        let messages = snapshot.unwrap_or_default().split(|b| *b == b'\n');
        self.received.lock().unwrap().insert(
            self.member_id,
            messages
                .filter(|m| !m.is_empty())
                .map(<[u8]>::to_vec)
                .collect(),
        );
    }

    fn on_session_open(&mut self, _cluster: &mut dyn Cluster, _session: &ClientSession, _t: i64) {}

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
        _cluster: &mut dyn Cluster,
        _session: Option<&ClientSession>,
        _timestamp: i64,
        payload: &[u8],
    ) {
        self.received
            .lock()
            .unwrap()
            .entry(self.member_id)
            .or_default()
            .push(payload.to_vec());
    }

    fn on_timer_event(&mut self, _cluster: &mut dyn Cluster, _correlation_id: i64, _t: i64) {}

    /// The messages, which are text, one per line.
    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        self.received.lock().unwrap()[&self.member_id].join(&b'\n')
    }

    fn on_role_change(&mut self, _role: Role) {}

    fn on_terminate(&mut self, _cluster: &mut dyn Cluster) {}
}

/// The client's embedded media driver and the members' directories.
pub struct Env {
    pub driver: MediaDriver,
    pub base: PathBuf,
}

impl Env {
    pub fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "aeron-cluster-restart-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let mut props = Properties::new();
        props
            .set(
                prop::AERON_DIR,
                base.join("client-driver").to_str().unwrap(),
            )
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
            .set(prop::TERM_BUFFER_LENGTH, "64k")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
            .set(prop::PUBLICATION_LINGER_TIMEOUT, "100ms");
        let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
        Self { driver, base }
    }

    pub fn aeron(&self) -> Aeron {
        let mut ctx = Context::new(self.base.join("client-driver"));
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).unwrap()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        self.driver.close();
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

/// Three members on free localhost ports, each running a [`RecordingService`].
pub struct TestCluster {
    pub spec: String,
    pub ingress: String,
    pub dirs: Vec<PathBuf>,
    pub nodes: Vec<Option<ClusterNode>>,
    pub received: Received,
}

impl TestCluster {
    /// Launches three new members.
    pub fn start(env: &Env) -> Self {
        let mut cluster = Self::new(env, "member");
        for id in 0..3 {
            cluster.launch(id, true);
        }
        cluster
    }

    /// Members in the directories `<name>-<id>`, not launched yet.
    pub fn new(env: &Env, name: &str) -> Self {
        let mut specs = Vec::new();
        let mut ingress = Vec::new();
        for id in 0..3 {
            let p: Vec<u16> = (0..5).map(|_| free_port()).collect();
            specs.push(format!(
                "{id},localhost:{},localhost:{},localhost:{},localhost:{},localhost:{}",
                p[0], p[1], p[2], p[3], p[4]
            ));
            ingress.push(format!("{id}=localhost:{}", p[0]));
        }
        Self {
            spec: specs.join("|"),
            ingress: ingress.join(","),
            dirs: (0..3)
                .map(|i| env.base.join(format!("{name}-{i}")))
                .collect(),
            nodes: vec![None, None, None],
            received: Received::default(),
        }
    }

    /// Launches member `id`; `fresh` deletes its directories first.
    pub fn launch(&mut self, id: usize, fresh: bool) {
        self.received.lock().unwrap().remove(&(id as i32));
        let received = Arc::clone(&self.received);
        let mut config = ClusterNodeConfig::new(
            id as i32,
            &self.spec,
            &self.dirs[id],
            Arc::new(move |member_id, _| {
                Box::new(RecordingService {
                    member_id,
                    received: Arc::clone(&received),
                }) as Box<dyn ClusteredService>
            }),
        );
        config.fresh = fresh;
        let timeout = ELECTION_TIMEOUT.as_nanos() as i64;
        config.election = ElectionConfig {
            election_timeout_ns: timeout,
            election_status_interval_ns: 20_000_000,
            leader_heartbeat_timeout_ns: timeout,
            leader_heartbeat_interval_ns: 50_000_000,
            startup_canvass_timeout_ns: 2 * timeout,
            ..ElectionConfig::default()
        };
        self.nodes[id] = Some(ClusterNode::launch(config));
    }

    pub fn stop(&mut self, id: usize) {
        self.nodes[id] = None;
    }

    pub fn leader(&self) -> Option<i32> {
        let leaders: Vec<i32> = self
            .nodes
            .iter()
            .flatten()
            .filter(|n| {
                let s = n.status();
                s.role == Some(Role::Leader) && s.election_state.is_none()
            })
            .map(ClusterNode::member_id)
            .collect();
        (leaders.len() == 1).then(|| leaders[0])
    }

    pub fn await_leader(&self) -> i32 {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader\n{}", self.describe());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn received(&self, member_id: i32) -> Vec<Vec<u8>> {
        self.received
            .lock()
            .unwrap()
            .get(&member_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Waits until at least `members` services received exactly `expected`.
    pub fn await_received(&self, expected: &[Vec<u8>], members: usize) {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let done = (0..3).filter(|id| self.received(*id) == expected).count();
            if done >= members {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{done} of {members} members received {} messages; got {:?}\n{}",
                expected.len(),
                (0..3).map(|id| self.received(id).len()).collect::<Vec<_>>(),
                self.describe()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn describe(&self) -> String {
        self.nodes
            .iter()
            .flatten()
            .map(|n| {
                let s = n.status();
                let mut errors = s.errors.clone();
                errors.dedup();
                format!(
                    "member {}: {:?} {:?} term={} commit={} errors={:?}",
                    n.member_id(),
                    s.role,
                    s.election_state,
                    s.leadership_term_id,
                    s.commit_position,
                    errors.into_iter().take(10).collect::<Vec<_>>()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

pub struct Ignore;

impl EgressListener for Ignore {
    fn on_message(&mut self, _session: i64, _timestamp: i64, _payload: &[u8]) {}
}

pub fn connect<'a>(aeron: &'a Aeron, cluster: &TestCluster) -> AeronCluster<'a> {
    let deadline = Instant::now() + STEP_TIMEOUT;
    loop {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(cluster.ingress.clone()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(5),
            keep_alive_interval: Duration::from_millis(200),
            ..Default::default()
        };
        match AeronCluster::connect(aeron, ctx) {
            Ok(client) => return client,
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "connect failed: {e}\n{}",
                    cluster.describe()
                );
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

pub fn message(i: usize) -> Vec<u8> {
    format!("message-{i}").into_bytes()
}

/// Sends messages `range` through `client`.
pub fn send(client: &mut AeronCluster<'_>, cluster: &TestCluster, range: std::ops::Range<usize>) {
    for i in range {
        let payload = message(i);
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            match client.offer(&payload) {
                Ok(r) if r.is_success() => break,
                _ => {
                    assert!(
                        Instant::now() < deadline,
                        "cannot send message {i} with {client:?}\n{}",
                        cluster.describe()
                    );
                    client.poll_egress(&mut Ignore);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
}
