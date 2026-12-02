//! A 3-member cluster restarted after an unclean shutdown: the log recordings have no stop
//! position, as when every member was killed (archive-unclean-stop-recovery, Req 4).

use std::collections::HashMap;
use std::net::UdpSocket;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aeron_archive::catalog::DEFAULT_CAPACITY;
use aeron_archive::Catalog;
use aeron_client::{Aeron, Context};
use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig, LOG_STREAM_ID};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::CloseReason;

/// The tests start whole clusters; run them one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const ELECTION_TIMEOUT: Duration = Duration::from_millis(500);
const STEP_TIMEOUT: Duration = Duration::from_secs(30);

/// A free localhost UDP port below the ephemeral range, so that sockets bound to port 0
/// (egress, replication) can never be handed one of the members' ports.
fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    const FIRST: u32 = 21_000;
    const COUNT: u32 = 20_000;
    if NEXT.load(Ordering::Relaxed) == 0 {
        let seed = std::process::id().wrapping_mul(7919)
            ^ SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0);
        let _ = NEXT.compare_exchange(0, 1 + seed % COUNT, Ordering::Relaxed, Ordering::Relaxed);
    }
    loop {
        let port = (FIRST + NEXT.fetch_add(1, Ordering::Relaxed) % COUNT) as u16;
        if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// Payloads each member's service received, in order, since that member last launched.
type Received = Arc<Mutex<HashMap<i32, Vec<Vec<u8>>>>>;

/// Stores every session message it is given.
struct RecordingService {
    member_id: i32,
    received: Received,
}

impl ClusteredService for RecordingService {
    fn on_start(&mut self, _cluster: &mut dyn Cluster, _snapshot: Option<&[u8]>) {}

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

    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }

    fn on_role_change(&mut self, _role: Role) {}

    fn on_terminate(&mut self, _cluster: &mut dyn Cluster) {}
}

/// The client's embedded media driver and the members' directories.
struct Env {
    driver: MediaDriver,
    base: PathBuf,
}

impl Env {
    fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "aeron-cluster-unclean-{name}-{}",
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

    fn aeron(&self) -> Aeron {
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
struct TestCluster {
    spec: String,
    ingress: String,
    dirs: Vec<PathBuf>,
    nodes: Vec<Option<ClusterNode>>,
    received: Received,
}

impl TestCluster {
    fn start(env: &Env) -> Self {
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
        let mut cluster = Self {
            spec: specs.join("|"),
            ingress: ingress.join(","),
            dirs: (0..3)
                .map(|i| env.base.join(format!("member-{i}")))
                .collect(),
            nodes: vec![None, None, None],
            received: Received::default(),
        };
        for id in 0..3 {
            cluster.launch(id, true);
        }
        cluster
    }

    /// Launches member `id`; `fresh` deletes its directories first.
    fn launch(&mut self, id: usize, fresh: bool) {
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

    fn stop_all(&mut self) {
        for node in self.nodes.iter_mut() {
            *node = None;
        }
    }

    /// Simulates every member being killed: with the members stopped, their log recordings
    /// lose their stop position. Returns how many recordings were changed.
    fn force_log_recordings_unstopped(&self) -> usize {
        assert!(
            self.nodes.iter().all(Option::is_none),
            "members still running"
        );
        let mut changed = 0;
        for dir in &self.dirs {
            let archive_dir = dir.join("archive");
            let mut catalog = Catalog::open(&archive_dir, DEFAULT_CAPACITY, None, 0).unwrap();
            let ids: Vec<i64> = catalog
                .recordings_from(0)
                .filter(|d| d.stream_id == LOG_STREAM_ID)
                .map(|d| d.recording_id)
                .collect();
            for id in ids {
                catalog.extend(id).unwrap();
                changed += 1;
            }
        }
        changed
    }

    fn leader(&self) -> Option<i32> {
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

    fn await_leader(&self) -> i32 {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader\n{}", self.describe());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Every error any running member reported.
    fn errors(&self) -> Vec<String> {
        self.nodes
            .iter()
            .flatten()
            .flat_map(|n| n.status().errors)
            .collect()
    }

    fn received(&self, member_id: i32) -> Vec<Vec<u8>> {
        self.received
            .lock()
            .unwrap()
            .get(&member_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Waits until at least `members` services received exactly `expected`.
    fn await_received(&self, expected: &[Vec<u8>], members: usize) {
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

    fn describe(&self) -> String {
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

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.stop_all();
    }
}

struct Ignore;

impl EgressListener for Ignore {
    fn on_message(&mut self, _session: i64, _timestamp: i64, _payload: &[u8]) {}
}

fn connect<'a>(aeron: &'a Aeron, cluster: &TestCluster) -> AeronCluster<'a> {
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

fn message(i: usize) -> Vec<u8> {
    format!("message-{i}").into_bytes()
}

/// Sends messages `range` through `client`.
fn send(client: &mut AeronCluster<'_>, range: std::ops::Range<usize>) {
    for i in range {
        let payload = message(i);
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            match client.offer(&payload) {
                Ok(r) if r.is_success() => break,
                _ => {
                    assert!(Instant::now() < deadline, "cannot send message {i}");
                    client.poll_egress(&mut Ignore);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
}

#[test]
fn fresh_cluster_delivers_ingress_to_every_member() {
    let _serial = serial();
    let env = Env::new("fresh");
    let cluster = TestCluster::start(&env);
    cluster.await_leader();
    let aeron = env.aeron();
    let mut client = connect(&aeron, &cluster);
    send(&mut client, 0..10);
    let expected: Vec<Vec<u8>> = (0..10).map(message).collect();
    cluster.await_received(&expected, 3);
    client.close();
    assert_eq!(
        cluster.errors(),
        Vec::<String>::new(),
        "{}",
        cluster.describe()
    );

    // The unclean-shutdown helper finds each member's log recording.
    let mut cluster = cluster;
    cluster.stop_all();
    assert!(cluster.force_log_recordings_unstopped() >= 3);
}

/// The errors the RFQ example reported when restarted after its members were killed.
const REPORTED_ERRORS: [&str; 2] = [
    "log recording did not start",
    "cannot replicate to active recording",
];

#[test]
fn cluster_recovers_after_unclean_shutdown() {
    let _serial = serial();
    let env = Env::new("restart");
    let mut cluster = TestCluster::start(&env);
    cluster.await_leader();
    let aeron = env.aeron();
    let (k, m) = (50, 30);
    let before: Vec<Vec<u8>> = (0..k).map(message).collect();
    {
        let mut client = connect(&aeron, &cluster);
        send(&mut client, 0..k);
        cluster.await_received(&before, 3);
        client.close();
    }

    // Every member is killed: its log recording is left without a stop position.
    cluster.stop_all();
    assert!(cluster.force_log_recordings_unstopped() >= 3);
    for id in 0..3 {
        cluster.launch(id, false);
    }
    cluster.await_leader();
    // Every service replays the log it had.
    cluster.await_received(&before, 3);

    // The cluster takes new messages: they are committed and delivered on a majority.
    let mut client = connect(&aeron, &cluster);
    send(&mut client, k..k + m);
    let all: Vec<Vec<u8>> = (0..k + m).map(message).collect();
    cluster.await_received(&all, 2);
    client.close();

    let reported: Vec<String> = cluster
        .errors()
        .into_iter()
        .filter(|e| REPORTED_ERRORS.iter().any(|r| e.contains(r)))
        .collect();
    assert!(reported.is_empty(), "{reported:?}\n{}", cluster.describe());
}
