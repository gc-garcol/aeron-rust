//! Test harness: an embedded Rust driver and a 3-member cluster whose consensus modules run on
//! the deterministic simulation, served to real clients over Aeron UDP ingress and egress.
#![allow(dead_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use aeron_archive::{Authenticator, SessionProxy};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, Publication, Subscription};
use aeron_cluster::election::Role;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_cluster_client::channel_with_endpoint;
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::{CloseReason, SessionMessageHeader};

pub const INGRESS_CHANNEL: &str = "aeron:udp?term-length=64k";

pub struct Env {
    pub driver: MediaDriver,
    pub aeron_dir: PathBuf,
}

impl Env {
    pub fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "aeron-cluster-client-test-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let aeron_dir = base.join("driver");
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, aeron_dir.to_str().unwrap())
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
            .set(prop::TERM_BUFFER_LENGTH, "64k")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
            .set(prop::PUBLICATION_LINGER_TIMEOUT, "100ms")
            .set(prop::CONDUCTOR_BUFFER_LENGTH, "1049344")
            .set(prop::COUNTERS_VALUES_BUFFER_LENGTH, "1m");
        let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
        Self { driver, aeron_dir }
    }

    pub fn client(&self) -> Aeron {
        client(&self.aeron_dir)
    }
}

fn client(aeron_dir: &Path) -> Aeron {
    let mut ctx = Context::new(aeron_dir);
    ctx.idle_sleep = Duration::from_millis(1);
    Aeron::connect(ctx).unwrap()
}

impl Drop for Env {
    fn drop(&mut self) {
        self.driver.close();
        if let Some(base) = self.aeron_dir.parent() {
            let _ = std::fs::remove_dir_all(base);
        }
    }
}

/// Echoes every session message back to its session.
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

/// Rejects every session.
struct RejectAll;

impl Authenticator for RejectAll {
    fn on_connect_request(&mut self, _: i64, _: &[u8], _: i64) {}
    fn on_challenge_response(&mut self, _: i64, _: &[u8], _: i64) {}
    fn on_connected_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        session.reject();
    }
    fn on_challenged_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        session.reject();
    }
}

enum Command {
    CrashLeader,
}

/// A running cluster: members `0..3` take ingress on `localhost:<base_port + id>`.
pub struct TestCluster {
    stop: Arc<AtomicBool>,
    leader: Arc<AtomicI32>,
    commands: mpsc::Sender<Command>,
    handle: Option<JoinHandle<()>>,
    pub base_port: u16,
}

impl TestCluster {
    pub fn start(env: &Env, base_port: u16, reject: bool) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let leader = Arc::new(AtomicI32::new(-1));
        let (commands, rx) = mpsc::channel();
        let aeron_dir = env.aeron_dir.clone();
        let (s, l) = (Arc::clone(&stop), Arc::clone(&leader));
        let handle = thread::spawn(move || run(&aeron_dir, base_port, reject, &s, &l, &rx));
        let cluster = Self {
            stop,
            leader,
            commands,
            handle: Some(handle),
            base_port,
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while cluster.leader() < 0 {
            assert!(Instant::now() < deadline, "no leader elected");
            thread::sleep(Duration::from_millis(5));
        }
        cluster
    }

    /// `id=localhost:port,...` for the client context.
    pub fn ingress_endpoints(&self) -> String {
        (0..3)
            .map(|i| format!("{i}=localhost:{}", self.base_port + i))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// The current stable leader, or -1.
    pub fn leader(&self) -> i32 {
        self.leader.load(Ordering::Acquire)
    }

    pub fn crash_leader(&self) {
        self.commands.send(Command::CrashLeader).unwrap();
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn poll_bytes(subscription: &Subscription) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| got.push(b.to_vec()));
    subscription.poll(|b, h| assembler.on_fragment(b, h), 20);
    drop(assembler);
    got
}

/// Egress publications by `(channel, stream id)`.
struct Responder<'a> {
    aeron: &'a Aeron,
    publications: HashMap<(String, i32), Publication>,
}

impl Responder<'_> {
    fn send(&mut self, channel: &str, stream_id: i32, bytes: &[u8]) {
        let key = (channel.to_string(), stream_id);
        if !self.publications.contains_key(&key) {
            let Ok(p) = self.aeron.add_publication(channel, stream_id) else {
                return;
            };
            self.publications.insert(key.clone(), p);
        }
        let p = &self.publications[&key];
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if p.is_connected() && matches!(p.offer(bytes), Ok(r) if r.is_success()) {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
}

fn run(
    aeron_dir: &Path,
    base_port: u16,
    reject: bool,
    stop: &AtomicBool,
    leader: &AtomicI32,
    commands: &mpsc::Receiver<Command>,
) {
    let aeron = client(aeron_dir);
    let mut sim = Simulation::with_services(SimulationConfig::default(), 1, |_, _| Box::new(Echo));
    let endpoints: Vec<String> = (0..3)
        .map(|i| format!("localhost:{}", base_port + i))
        .collect();
    sim.set_ingress_endpoints(&endpoints.iter().map(String::as_str).collect::<Vec<_>>());
    let ingress: Vec<Subscription> = endpoints
        .iter()
        .map(|e| {
            aeron
                .add_subscription(&channel_with_endpoint(INGRESS_CHANNEL, e), 101)
                .unwrap()
        })
        .collect();
    let mut responder = Responder {
        aeron: &aeron,
        publications: HashMap::new(),
    };
    let mut authenticated = [false; 3];
    while !stop.load(Ordering::Acquire) {
        if let Ok(Command::CrashLeader) = commands.try_recv() {
            let l = leader.swap(-1, Ordering::AcqRel);
            if l >= 0 {
                sim.crash(l);
            }
        }
        for (id, sub) in ingress.iter().enumerate() {
            let bytes = poll_bytes(sub);
            let now = sim.now_ns();
            if let Some(node) = sim.node_mut(id as i32) {
                if reject && !authenticated[id] {
                    node.set_authenticator(Box::new(RejectAll));
                    authenticated[id] = true;
                }
                for b in bytes {
                    let _ = node.on_ingress(&b, now);
                }
            }
        }
        sim.step();
        for id in 0..3 {
            let Some(node) = sim.node_mut(id) else {
                continue;
            };
            for e in node.take_egress() {
                responder.send(&e.response_channel, e.response_stream_id, &e.bytes);
            }
        }
        for (member, e) in std::mem::take(&mut sim.egress) {
            let Some(node) = sim.node(member) else {
                continue;
            };
            let Some(s) = node.cluster_state().sessions.get(&e.cluster_session_id) else {
                continue;
            };
            let mut bytes = Vec::new();
            SessionMessageHeader {
                leadership_term_id: node.leadership_term_id(),
                cluster_session_id: e.cluster_session_id,
                timestamp: sim.now_ns() / 1_000_000,
            }
            .encode(&mut bytes)
            .unwrap();
            bytes.extend_from_slice(&e.payload);
            let (channel, stream) = (s.response_channel.clone(), s.response_stream_id);
            responder.send(&channel, stream, &bytes);
        }
        let stable = sim.has_stable_leader().then(|| sim.stable_leaders()[0].0);
        leader.store(stable.unwrap_or(-1), Ordering::Release);
        thread::sleep(Duration::from_millis(1));
    }
}
