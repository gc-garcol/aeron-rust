//! A networked cluster member (`ClusteredMediaDriver` + `ClusteredServiceContainer` at
//! 1.53.0, task 26.3): a media driver, the member's archive, the consensus module on an
//! [`AeronLogBackend`] and the member's clustered services, in one process.
//!
//! [`ClusterNode::launch`] starts the member on its own thread. Consensus messages go over
//! [`AeronConsensusTransport`], clients connect to the member's ingress endpoint and receive
//! egress on their response channels (Req 22.2, 23.1, 26.1-26.5).

pub mod backend;

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use aeron_archive::context::AuthenticatorSupplier;
use aeron_archive::{Archive, ArchiveContext};
use aeron_archive_client::{AeronArchive, ArchiveClientContext};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, Publication, Subscription};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::cluster::SessionMessageHeader;

pub use backend::{AeronLogBackend, BackendConfig, LOG_STREAM_ID};

use crate::cluster_member::{ClusterMember, NULL_VALUE};
use crate::consensus::{
    AeronConsensusAdapter, AeronConsensusTransport, CONSENSUS_STREAM_ID_DEFAULT,
};
use crate::consensus_module::{
    ClusterEvent, ConsensusModuleConfig, ConsensusModuleCore, IngressError, LogBackend,
    SESSION_TIMEOUT_DEFAULT_NS,
};
use crate::election::{ElectionConfig, ElectionState, Role};
use crate::service::{ClusteredService, ClusteredServiceContainer};
use crate::snapshot::ToggleState;

/// Creates the service `service_id` of member `member_id`.
pub type NodeServiceFactory = Arc<dyn Fn(i32, i32) -> Box<dyn ClusteredService> + Send + Sync>;

/// `AeronCluster.Configuration.INGRESS_STREAM_ID_DEFAULT`.
pub const INGRESS_STREAM_ID: i32 = 101;

/// Member configuration (`ConsensusModule.Context` and friends, subset).
#[derive(Clone)]
pub struct ClusterNodeConfig {
    pub member_id: i32,
    /// Upstream format: `id,ingress,consensus,log,catchup,archive|...`.
    pub cluster_members: String,
    /// Holds `aeron/`, `archive/` and `cluster/`.
    pub base_dir: PathBuf,
    /// Deletes `base_dir` first (a new member); otherwise recovers from it.
    pub fresh: bool,
    pub election: ElectionConfig,
    pub session_timeout_ns: i64,
    pub service_count: usize,
    pub service_factory: NodeServiceFactory,
    /// Term length of a new log recording. The leader can only resend the last half term, so a
    /// small term makes a follower that falls behind for a moment lose the log (upstream: 64m).
    pub log_term_length: usize,
    pub consensus_channel: String,
    pub replication_channel: String,
    pub authenticator_supplier: Option<AuthenticatorSupplier>,
}

impl std::fmt::Debug for ClusterNodeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNodeConfig")
            .field("member_id", &self.member_id)
            .field("cluster_members", &self.cluster_members)
            .field("base_dir", &self.base_dir)
            .field("fresh", &self.fresh)
            .finish_non_exhaustive()
    }
}

impl ClusterNodeConfig {
    /// A member with upstream timeouts, one service and local replication channels.
    pub fn new(
        member_id: i32,
        cluster_members: &str,
        base_dir: &Path,
        service_factory: NodeServiceFactory,
    ) -> Self {
        Self {
            member_id,
            cluster_members: cluster_members.to_string(),
            base_dir: base_dir.to_path_buf(),
            fresh: true,
            election: ElectionConfig::default(),
            session_timeout_ns: SESSION_TIMEOUT_DEFAULT_NS,
            service_count: 1,
            service_factory,
            log_term_length: 1024 * 1024,
            consensus_channel: "aeron:udp?term-length=64k".into(),
            replication_channel: "aeron:udp?endpoint=localhost:0".into(),
            authenticator_supplier: None,
        }
    }
}

/// What a running member reports.
#[derive(Debug, Clone, Default)]
pub struct NodeStatus {
    pub started: bool,
    pub role: Option<Role>,
    pub election_state: Option<ElectionState>,
    pub leadership_term_id: i64,
    pub leader_member_id: Option<i32>,
    pub commit_position: i64,
    pub append_position: i64,
    pub sessions: usize,
    pub snapshots: Vec<(i64, i64)>,
    pub errors: Vec<String>,
    /// The log backend's state, for diagnostics.
    pub backend: String,
}

/// Commands to a running member.
#[derive(Debug, Clone, Copy)]
enum Command {
    Toggle(ToggleState),
}

/// A running member; stops when dropped.
pub struct ClusterNode {
    member_id: i32,
    stop: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    status: Arc<Mutex<NodeStatus>>,
    commands: Arc<Mutex<VecDeque<Command>>>,
    handle: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNode")
            .field("member_id", &self.member_id)
            .finish_non_exhaustive()
    }
}

impl ClusterNode {
    /// Starts the member on a new thread; returns once its driver, archive and consensus
    /// module are up (or failed, see [`status`](Self::status)).
    pub fn launch(config: ClusterNodeConfig) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let paused = Arc::new(AtomicBool::new(false));
        let status = Arc::new(Mutex::new(NodeStatus::default()));
        let commands = Arc::new(Mutex::new(VecDeque::new()));
        let member_id = config.member_id;
        let (s, p, st, c) = (
            Arc::clone(&stop),
            Arc::clone(&paused),
            Arc::clone(&status),
            Arc::clone(&commands),
        );
        let handle = thread::Builder::new()
            .name(format!("cluster-node-{member_id}"))
            .spawn(move || {
                if let Err(e) = run(&config, &s, &p, &st, &c) {
                    let mut status = st.lock().expect("status lock");
                    status.errors.push(format!("node failed: {e}"));
                    status.started = true;
                }
            })
            .expect("node thread starts");
        let node = Self {
            member_id,
            stop,
            paused,
            status,
            commands,
            handle: Some(handle),
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        while !node.status().started && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        node
    }

    pub fn member_id(&self) -> i32 {
        self.member_id
    }

    pub fn status(&self) -> NodeStatus {
        self.status.lock().expect("status lock").clone()
    }

    /// Stops the member's agent without closing anything: it neither sends nor receives,
    /// as if partitioned from the cluster, until [`resume`](Self::resume).
    pub fn pause(&self) {
        self.paused.store(true, Ordering::Release);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::Release);
    }

    /// Sets the cluster control toggle (e.g. SNAPSHOT).
    pub fn set_control_toggle(&self, state: ToggleState) {
        self.commands
            .lock()
            .expect("commands lock")
            .push_back(Command::Toggle(state));
    }

    /// Stops the member; its directories stay for a restart.
    pub fn close(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.paused.store(false, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ClusterNode {
    fn drop(&mut self) {
        self.close();
    }
}

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Egress publications by `(channel, stream id)`, with sends retried until connected.
struct Egress<'a> {
    aeron: &'a Aeron,
    publications: HashMap<(String, i32), Publication>,
    pending: VecDeque<(String, i32, Vec<u8>, Instant)>,
}

impl Egress<'_> {
    fn send(&mut self, channel: &str, stream_id: i32, bytes: Vec<u8>) {
        self.pending.push_back((
            channel.to_string(),
            stream_id,
            bytes,
            Instant::now() + Duration::from_secs(5),
        ));
    }

    fn flush(&mut self) -> usize {
        let mut work = 0;
        let mut retry = VecDeque::new();
        while let Some((channel, stream, bytes, deadline)) = self.pending.pop_front() {
            let key = (channel.clone(), stream);
            if !self.publications.contains_key(&key) {
                match self.aeron.add_publication(&channel, stream) {
                    Ok(p) => {
                        self.publications.insert(key.clone(), p);
                    }
                    Err(_) => continue,
                }
            }
            let p = &self.publications[&key];
            let sent = p.is_connected() && matches!(p.offer(&bytes), Ok(r) if r.is_success());
            if sent {
                work += 1;
            } else if Instant::now() < deadline {
                // Keep egress in order: retry this and everything after it next cycle.
                retry.push_back((channel, stream, bytes, deadline));
                retry.append(&mut self.pending);
                break;
            }
        }
        self.pending = retry;
        work
    }
}

fn poll_bytes(subscription: &Subscription, limit: usize) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| got.push(b.to_vec()));
    subscription.poll(|b, h| assembler.on_fragment(b, h), limit);
    drop(assembler);
    got
}

fn launch_driver(aeron_dir: &Path) -> Result<MediaDriver, String> {
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().ok_or("aeron dir")?)
        // The member owns its driver, so a stale directory from a stopped member is removed.
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
        .set(prop::TERM_BUFFER_LENGTH, "64k")
        .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
        .set(prop::PUBLICATION_LINGER_TIMEOUT, "100ms")
        // The log goes to every member: the slowest live follower paces it, as upstream's cluster
        // nodes configure. With the default (max) the leader's own recording would, and a
        // follower a window behind could never recover the data overwritten meanwhile.
        .set(
            prop::MULTICAST_FLOW_CONTROL_STRATEGY,
            "io.aeron.driver.MinMulticastFlowControl",
        )
        .set(prop::CONDUCTOR_BUFFER_LENGTH, "1049344")
        .set(prop::COUNTERS_VALUES_BUFFER_LENGTH, "1m");
    let config = DriverConfig::from_properties(&props).map_err(|e| e.to_string())?;
    MediaDriver::launch(config).map_err(|e| e.to_string())
}

fn run(
    config: &ClusterNodeConfig,
    stop: &AtomicBool,
    paused: &AtomicBool,
    status: &Mutex<NodeStatus>,
    commands: &Mutex<VecDeque<Command>>,
) -> Result<(), String> {
    if config.fresh {
        let _ = std::fs::remove_dir_all(&config.base_dir);
    }
    let aeron_dir = config.base_dir.join("aeron");
    let archive_dir = config.base_dir.join("archive");
    let cluster_dir = config.base_dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).map_err(|e| e.to_string())?;
    let mut members = ClusterMember::parse(&config.cluster_members).map_err(|e| e.0)?;
    let this_member = members
        .iter()
        .find(|m| m.id == config.member_id)
        .cloned()
        .ok_or("member not in cluster members")?;

    let mut driver = launch_driver(&aeron_dir)?;
    let mut archive_ctx = ArchiveContext::new(&archive_dir, &aeron_dir);
    archive_ctx.control_channel = Some(format!(
        "aeron:udp?endpoint={}",
        this_member.archive_endpoint
    ));
    archive_ctx.replication_channel = config.replication_channel.clone();
    archive_ctx.archive_id = Some(config.member_id as i64);
    archive_ctx.segment_file_length = 16 * 1024 * 1024;
    let mut archive = Archive::launch(archive_ctx).map_err(|e| e.to_string())?;

    let result = (|| -> Result<(), String> {
        let mut ctx = Context::new(&aeron_dir);
        ctx.idle_sleep = Duration::from_millis(1);
        let aeron = Aeron::connect(ctx).map_err(|e| e.to_string())?;
        let archive_client = AeronArchive::connect(&aeron, ArchiveClientContext::default())
            .map_err(|e| e.to_string())?;
        let mut transport = AeronConsensusTransport::connect(
            &aeron,
            &mut members,
            config.member_id,
            &config.consensus_channel,
            CONSENSUS_STREAM_ID_DEFAULT,
            false,
        )
        .map_err(|e| e.to_string())?;
        let adapter = AeronConsensusAdapter::subscribe(
            &aeron,
            &this_member,
            &config.consensus_channel,
            CONSENSUS_STREAM_ID_DEFAULT,
        )
        .map_err(|e| e.to_string())?;
        let ingress = aeron
            .add_subscription(
                &format!("aeron:udp?endpoint={}", this_member.ingress_endpoint),
                INGRESS_STREAM_ID,
            )
            .map_err(|e| e.to_string())?;
        let backend = AeronLogBackend::new(
            &aeron,
            archive_client,
            BackendConfig {
                member_id: config.member_id,
                members: members.clone(),
                archive_dir: archive_dir.clone(),
                cluster_dir: cluster_dir.clone(),
                log_term_length: config.log_term_length,
                log_mtu: 1408,
                replication_channel: config.replication_channel.clone(),
                archive_control_stream_id: 10,
                file_sync_level: 0,
            },
        )?;
        let (term, base) = backend
            .recording_log()
            .find_last_term()
            .map(|t| (t.leadership_term_id, t.term_base_log_position))
            .unwrap_or((NULL_VALUE, 0));
        let mut core = ConsensusModuleCore::new(
            ConsensusModuleConfig {
                member_id: config.member_id,
                election: config.election,
                service_count: config.service_count,
                session_timeout_ns: config.session_timeout_ns,
            },
            members.clone(),
            backend,
            term,
            base,
            now_ns(),
        );
        if let Some(supplier) = &config.authenticator_supplier {
            core.set_authenticator(supplier());
        }
        let mut services: Vec<ClusteredServiceContainer> = (0..config.service_count as i32)
            .map(|service_id| {
                let mut c = ClusteredServiceContainer::new(
                    config.member_id,
                    service_id,
                    (config.service_factory)(config.member_id, service_id),
                );
                c.start_from(core.recovered_service_snapshot(service_id));
                c
            })
            .collect();
        let mut egress = Egress {
            aeron: &aeron,
            publications: HashMap::new(),
            pending: VecDeque::new(),
        };
        status.lock().expect("status lock").started = true;
        let mut events = Vec::new();
        let mut pending_ingress: VecDeque<Vec<u8>> = VecDeque::new();
        let mut last_status = Instant::now();

        while !stop.load(Ordering::Acquire) {
            if paused.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(5));
                continue;
            }
            let now = now_ns();
            let mut work = 0;
            while let Some(c) = commands.lock().expect("commands lock").pop_front() {
                match c {
                    Command::Toggle(t) => core.backend_mut().set_toggle(t),
                }
            }
            work += core.backend_mut().poll();
            let mut messages = Vec::new();
            work += adapter.poll(50, |m| messages.push(m));
            for m in messages {
                core.on_message(&mut transport, &m, now);
            }
            // Ingress the log cannot take yet stays queued, in order, as upstream stops polling
            // ingress while the log is back pressured.
            if pending_ingress.is_empty() {
                pending_ingress.extend(poll_bytes(&ingress, 50));
            }
            while let Some(bytes) = pending_ingress.front() {
                if let Err(IngressError::BackPressured) = core.on_ingress(bytes, now) {
                    break;
                }
                pending_ingress.pop_front();
                work += 1;
            }
            work += core.do_work(&mut transport, now);

            // Services: committed log, requests back to the module, egress.
            let commit = core.commit_position();
            for c in services.iter_mut() {
                if core.election_state().is_none() {
                    c.set_role(core.role());
                }
                if commit > c.log_position() {
                    let log = core.committed_messages(c.log_position());
                    work += c.on_committed_log(&log, commit);
                }
                for request in c.take_requests() {
                    core.on_service_request(&request, now);
                }
                for e in c.take_egress() {
                    if let Some(s) = core.cluster_state().sessions.get(&e.cluster_session_id) {
                        let mut bytes = Vec::with_capacity(32 + e.payload.len());
                        SessionMessageHeader {
                            leadership_term_id: core.leadership_term_id(),
                            cluster_session_id: e.cluster_session_id,
                            timestamp: now / 1_000_000,
                        }
                        .encode(&mut bytes)
                        .map_err(|e| e.to_string())?;
                        bytes.extend_from_slice(&e.payload);
                        let (channel, stream) = (s.response_channel.clone(), s.response_stream_id);
                        egress.send(&channel, stream, bytes);
                    }
                }
            }
            for e in core.take_egress() {
                egress.send(&e.response_channel, e.response_stream_id, e.bytes);
            }
            work += egress.flush();

            events.extend(core.take_events());
            if last_status.elapsed() >= Duration::from_millis(10) {
                last_status = Instant::now();
                let mut st = status.lock().expect("status lock");
                for e in events.drain(..) {
                    match e {
                        ClusterEvent::ElectionError(m) => st.errors.push(m),
                        ClusterEvent::SnapshotTaken {
                            leadership_term_id,
                            log_position,
                        } => st.snapshots.push((leadership_term_id, log_position)),
                        _ => {}
                    }
                }
                st.errors.extend(core.backend().take_errors());
                st.errors.dedup();
                st.role = Some(core.role());
                st.election_state = core.election_state();
                st.leadership_term_id = core.leadership_term_id();
                st.leader_member_id = core.leader_member_id();
                st.commit_position = core.commit_position();
                st.append_position = core.backend().append_position();
                st.sessions = core.cluster_state().sessions.len();
                st.backend = format!("{:?}", core.backend());
                let n = st.errors.len();
                if n > 1000 {
                    st.errors.drain(..n - 1000);
                }
            }
            if work == 0 {
                thread::sleep(Duration::from_micros(200));
            }
        }
        for c in services.iter_mut() {
            c.terminate();
        }
        core.backend_mut().disconnect_log();
        Ok(())
    })();
    archive.close();
    driver.close();
    result
}
