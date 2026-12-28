//! Deterministic cluster simulation (Req 22.5, 28.3): a seeded scheduler drives N
//! [`ConsensusModuleCore`]s over an in-memory network with random delays (so messages are
//! reordered), random drops and partitions, and an in-memory log/archive per member.
//!
//! Everything is derived from the seed, so a failing schedule replays exactly.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use crate::cluster_member::{ClusterMember, NULL_POSITION, NULL_VALUE};
use crate::consensus::{ConsensusMessage, ConsensusTransport};
use crate::consensus_module::{
    BackupSource, ClusterEvent, ConsensusModuleConfig, ConsensusModuleCore, LogBackend,
};
use crate::election::{ElectionConfig, FollowerJoin, ReplicationStatus, Role, TermEntry};
use crate::recording_log::Snapshot;
use crate::service::{ClusteredService, ClusteredServiceContainer, Egress};
use crate::snapshot::ToggleState;

/// Creates the service with `service_id` for `member_id`.
pub type ServiceFactory = Rc<dyn Fn(i32, i32) -> Box<dyn ClusteredService>>;

/// SplitMix64: small, fast and reproducible.
#[derive(Debug, Clone)]
pub struct SimRng(u64);

impl SimRng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `[0, 1)`.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Uniform in `[lo, hi]`.
    pub fn range(&mut self, lo: i64, hi: i64) -> i64 {
        if hi <= lo {
            return lo;
        }
        lo + (self.next_u64() % (hi - lo + 1) as u64) as i64
    }
}

/// A log entry: `length` bytes at `position` appended in `leadership_term_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub position: i64,
    pub length: i64,
    pub leadership_term_id: i64,
    pub payload: Vec<u8>,
}

/// The leader's log publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LogPublication {
    session_id: i32,
}

/// Persistent state of a member: survives crashes (archive, recording log, node state file).
#[derive(Debug, Clone, Default)]
pub struct MemberStorage {
    pub recording_id: i64,
    pub entries: Vec<LogEntry>,
    pub append_position: i64,
    /// Recording log terms in order.
    pub terms: Vec<TermEntry>,
    pub candidate_term_id: i64,
    /// Recording log snapshot entries in order.
    pub snapshots: Vec<Snapshot>,
    /// Snapshot recordings in the archive: recording id -> fragments.
    pub snapshot_recordings: BTreeMap<i64, Vec<Vec<u8>>>,
}

/// Volatile per-member transport state.
#[derive(Debug, Default)]
struct MemberLinks {
    publication: Option<LogPublication>,
    /// Follower subscription: the log session it follows and whether it joined.
    subscription: Option<(i32, Option<i32>)>,
    /// The subscription's image was closed (see [`Simulation::close_log_image`]).
    image_closed: bool,
    /// The subscription has a catch-up destination: the leader replays its archived log
    /// from this member's position, so the image joins there.
    catchup: bool,
    /// The subscription has the live log destination.
    live: bool,
    /// Leader: followers it replays its log to for catch-up, by replay session id.
    catchup_replays: Vec<(i32, i64)>,
    replay_to: Option<i64>,
    replication: Option<(i32, i64)>,
    /// Cluster control toggle counter (lives in the CnC file, lost on a crash).
    toggle: ToggleState,
}

#[derive(Debug)]
struct InFlight {
    from: i32,
    to: i32,
    bytes: Vec<u8>,
}

/// Shared simulated world.
#[derive(Debug)]
pub struct World {
    pub now_ns: i64,
    rng: SimRng,
    pub config: SimulationConfig,
    storage: HashMap<i32, MemberStorage>,
    links: HashMap<i32, MemberLinks>,
    /// `deliver_at -> messages` (sequence keeps sends at the same time in order).
    in_flight: BTreeMap<(i64, u64), InFlight>,
    seq: u64,
    /// Partition: members in different groups cannot talk; `None` = fully connected.
    partition: Option<Vec<Vec<i32>>>,
    crashed: Vec<i32>,
    next_session_id: i32,
    pub messages_sent: u64,
    pub messages_dropped: u64,
}

impl World {
    /// `true` when `a` and `b` can exchange messages and log data.
    pub fn connected(&self, a: i32, b: i32) -> bool {
        if self.crashed.contains(&a) || self.crashed.contains(&b) {
            return false;
        }
        match &self.partition {
            None => true,
            Some(groups) => groups.iter().any(|g| g.contains(&a) && g.contains(&b)),
        }
    }

    fn send(&mut self, from: i32, to: i32, bytes: &[u8]) {
        self.messages_sent += 1;
        if !self.connected(from, to) || self.rng.next_f64() < self.config.drop_probability {
            self.messages_dropped += 1;
            return;
        }
        let delay = self
            .rng
            .range(self.config.min_delay_ns, self.config.max_delay_ns);
        self.seq += 1;
        self.in_flight.insert(
            (self.now_ns + delay, self.seq),
            InFlight {
                from,
                to,
                bytes: bytes.to_vec(),
            },
        );
    }

    /// Storage of `member` (persistent across crashes).
    pub fn storage(&self, member: i32) -> &MemberStorage {
        &self.storage[&member]
    }

    fn leader_of_session(&self, session_id: i32) -> Option<i32> {
        self.links
            .iter()
            .find(|(_, l)| l.publication.is_some_and(|p| p.session_id == session_id))
            .map(|(id, _)| *id)
    }

    /// Copies `from`'s log after `to`'s append position, up to `limit`.
    fn copy_log(&mut self, from: i32, to: i32, limit: i64) -> usize {
        let start = self.storage[&to].append_position;
        let entries: Vec<LogEntry> = self.storage[&from]
            .entries
            .iter()
            .filter(|e| e.position >= start && e.position + e.length <= limit)
            .cloned()
            .collect();
        let n = entries.len();
        let dst = self.storage.get_mut(&to).expect("member storage");
        for e in entries {
            if e.position == dst.append_position {
                dst.append_position = e.position + e.length;
                dst.entries.push(e);
            }
        }
        n
    }
}

/// The in-memory [`LogBackend`] of one member.
#[derive(Debug, Clone)]
pub struct SimBackend {
    member_id: i32,
    world: Rc<RefCell<World>>,
    rng: SimRng,
}

impl LogBackend for SimBackend {
    fn log_recording_id(&self) -> i64 {
        self.world.borrow().storage[&self.member_id].recording_id
    }
    fn append_position(&self) -> i64 {
        self.world.borrow().storage[&self.member_id].append_position
    }
    fn recovered_commit_position(&self) -> i64 {
        let w = self.world.borrow();
        let s = &w.storage[&self.member_id];
        let term = s
            .terms
            .last()
            .map(|t| t.log_position)
            .filter(|p| *p != NULL_POSITION);
        term.or_else(|| s.snapshots.last().map(|e| e.log_position))
            .unwrap_or(0)
    }
    fn add_log_publication(&mut self, _leadership_term_id: i64, _position: i64) -> i32 {
        let mut w = self.world.borrow_mut();
        w.next_session_id += 1;
        let session_id = w.next_session_id;
        w.links.entry(self.member_id).or_default().publication =
            Some(LogPublication { session_id });
        session_id
    }
    fn disconnect_log(&mut self) {
        let mut w = self.world.borrow_mut();
        let links = w.links.entry(self.member_id).or_default();
        links.publication = None;
        links.subscription = None;
        links.catchup = false;
        links.live = false;
        links.catchup_replays.clear();
    }
    fn append_log(&mut self, message: &[u8]) -> Option<i64> {
        let mut w = self.world.borrow_mut();
        w.links.get(&self.member_id)?.publication?;
        let term = w.storage[&self.member_id]
            .terms
            .last()
            .map(|t| t.leadership_term_id)
            .unwrap_or(NULL_VALUE);
        let s = w.storage.get_mut(&self.member_id)?;
        // A data frame: 32-byte header plus the message, 32-byte aligned.
        let length = (32 + message.len() as i64 + 31) / 32 * 32;
        let position = s.append_position;
        s.entries.push(LogEntry {
            position,
            length,
            leadership_term_id: term,
            payload: message.to_vec(),
        });
        s.append_position = position + length;
        Some(s.append_position)
    }
    fn read_log(&self, from_position: i64, to_position: i64) -> Vec<(i64, Vec<u8>)> {
        self.world.borrow().storage[&self.member_id]
            .entries
            .iter()
            .filter(|e| e.position >= from_position && e.position + e.length <= to_position)
            .map(|e| (e.position + e.length, e.payload.clone()))
            .collect()
    }
    fn start_log_replay(&mut self, _from: i64, to: i64) {
        self.world
            .borrow_mut()
            .links
            .entry(self.member_id)
            .or_default()
            .replay_to = Some(to);
    }
    fn poll_log_replay(&mut self) -> (usize, Option<i64>) {
        let w = self.world.borrow();
        (1, w.links[&self.member_id].replay_to)
    }
    fn stop_log_replay(&mut self) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.replay_to = None;
        }
    }
    fn start_log_replication(&mut self, leader: &ClusterMember, _recording_id: i64, stop: i64) {
        self.world
            .borrow_mut()
            .links
            .entry(self.member_id)
            .or_default()
            .replication = Some((leader.id, stop));
    }
    fn poll_log_replication(&mut self) -> ReplicationStatus {
        let mut w = self.world.borrow_mut();
        let Some((leader, stop)) = w.links[&self.member_id].replication else {
            return ReplicationStatus {
                work: 0,
                position: w.storage[&self.member_id].append_position,
                done: true,
            };
        };
        let work = if w.connected(leader, self.member_id) {
            w.copy_log(leader, self.member_id, stop)
        } else {
            0
        };
        let position = w.storage[&self.member_id].append_position;
        ReplicationStatus {
            work,
            position,
            done: position >= stop,
        }
    }
    fn stop_log_replication(&mut self) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.replication = None;
        }
    }
    fn add_follower_log_subscription(
        &mut self,
        log_session_id: i32,
        catchup: bool,
        _leader: &ClusterMember,
        _leader_recording_id: i64,
    ) {
        let mut w = self.world.borrow_mut();
        let links = w.links.entry(self.member_id).or_default();
        links.subscription = Some((log_session_id, None));
        links.image_closed = false;
        links.catchup = catchup;
        links.live = false;
    }
    fn has_follower_log_subscription(&self) -> bool {
        self.world
            .borrow()
            .links
            .get(&self.member_id)
            .is_some_and(|l| l.subscription.is_some())
    }
    fn close_follower_log_subscription(&mut self) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.subscription = None;
        }
    }
    fn try_join_log_as_follower(&mut self, log_session_id: i32) -> FollowerJoin {
        let mut w = self.world.borrow_mut();
        let Some(leader) = w.leader_of_session(log_session_id) else {
            return FollowerJoin::NoImage;
        };
        if !w.connected(leader, self.member_id) {
            return FollowerJoin::NoImage;
        }
        // A live image joins at the publication's current position; a catch-up image at this
        // member's position, once the leader's archive replay to it has started.
        let catchup = w.links.get(&self.member_id).is_some_and(|l| l.catchup);
        let join_position = if catchup {
            let replaying = w.links[&leader]
                .catchup_replays
                .iter()
                .any(|(f, _)| *f == self.member_id);
            if !replaying {
                return FollowerJoin::NoImage;
            }
            w.storage[&self.member_id].append_position
        } else {
            w.storage[&leader].append_position
        };
        if join_position != w.storage[&self.member_id].append_position {
            return FollowerJoin::Pending { join_position };
        }
        if let Some(l) = w.links.get_mut(&self.member_id) {
            l.subscription = Some((log_session_id, Some(leader)));
        }
        FollowerJoin::Joined { join_position }
    }
    fn poll_follower_log(&mut self) -> usize {
        let mut w = self.world.borrow_mut();
        let Some((_, Some(leader))) = w.links.get(&self.member_id).and_then(|l| l.subscription)
        else {
            return 0;
        };
        if !w.connected(leader, self.member_id) || w.links[&self.member_id].image_closed {
            return 0;
        }
        w.copy_log(leader, self.member_id, i64::MAX)
    }
    fn is_follower_image_closed(&self) -> bool {
        let w = self.world.borrow();
        let Some((session, Some(leader))) =
            w.links.get(&self.member_id).and_then(|l| l.subscription)
        else {
            return false;
        };
        w.links[&self.member_id].image_closed
            || !w.connected(leader, self.member_id)
            || w.leader_of_session(session) != Some(leader)
    }
    fn has_catchup_destination(&self) -> bool {
        self.world
            .borrow()
            .links
            .get(&self.member_id)
            .is_some_and(|l| l.catchup)
    }
    fn remove_catchup_destination(&mut self) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.catchup = false;
        }
    }
    fn has_live_destination(&self) -> bool {
        self.world
            .borrow()
            .links
            .get(&self.member_id)
            .is_some_and(|l| l.live)
    }
    fn add_live_destination(&mut self) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.live = true;
        }
    }
    fn start_catchup_replay(
        &mut self,
        follower_member_id: i32,
        _position: i64,
        _endpoint: &str,
    ) -> i64 {
        let mut w = self.world.borrow_mut();
        w.seq += 1;
        let replay_session_id = w.seq as i64;
        w.links
            .entry(self.member_id)
            .or_default()
            .catchup_replays
            .push((follower_member_id, replay_session_id));
        replay_session_id
    }
    fn stop_catchup_replay(&mut self, follower_member_id: i32, _replay_session_id: i64) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&self.member_id) {
            l.catchup_replays.retain(|(f, _)| *f != follower_member_id);
        }
    }
    fn truncate_log(&mut self, _leadership_term_id: i64, position: i64) {
        let mut w = self.world.borrow_mut();
        let s = w.storage.get_mut(&self.member_id).expect("member storage");
        s.entries.retain(|e| e.position + e.length <= position);
        s.append_position = position;
    }
    fn ensure_recording_log_coherent(
        &mut self,
        _recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        _timestamp: i64,
    ) -> Result<(), String> {
        let mut w = self.world.borrow_mut();
        let terms = &mut w.storage.get_mut(&self.member_id).expect("storage").terms;
        let commit = |terms: &mut Vec<TermEntry>, term: i64, position: i64| {
            if let Some(t) = terms.iter_mut().find(|t| t.leadership_term_id == term) {
                t.log_position = position;
            }
        };
        let append = |terms: &mut Vec<TermEntry>, term: i64, base: i64| {
            if let Some(prev) = terms.iter_mut().find(|t| t.leadership_term_id == term - 1) {
                prev.log_position = base;
            }
            terms.push(TermEntry {
                leadership_term_id: term,
                term_base_log_position: base,
                log_position: NULL_POSITION,
            });
        };
        match terms.last().copied() {
            None => {
                for t in initial_log_leadership_term_id.max(0)..leadership_term_id {
                    append(terms, t, initial_term_base_log_position);
                }
                append(terms, leadership_term_id, term_base_log_position);
            }
            Some(last) if last.leadership_term_id < leadership_term_id => {
                let mut last = last;
                if last.log_position == NULL_POSITION {
                    if term_base_log_position == NULL_VALUE {
                        return Err("prior term was not committed".into());
                    }
                    commit(terms, last.leadership_term_id, term_base_log_position);
                    last.log_position = term_base_log_position;
                }
                for t in last.leadership_term_id + 1..leadership_term_id {
                    append(terms, t, last.log_position);
                }
                append(terms, leadership_term_id, last.log_position);
            }
            Some(_) => {}
        }
        if log_position != NULL_VALUE {
            commit(terms, leadership_term_id, log_position);
        }
        Ok(())
    }
    fn find_term_entry(&self, leadership_term_id: i64) -> Option<TermEntry> {
        self.world.borrow().storage[&self.member_id]
            .terms
            .iter()
            .find(|t| t.leadership_term_id == leadership_term_id)
            .copied()
    }
    fn candidate_term_id(&self) -> i64 {
        self.world.borrow().storage[&self.member_id].candidate_term_id
    }
    fn set_candidate_term_id(&mut self, candidate_term_id: i64) {
        self.world
            .borrow_mut()
            .storage
            .get_mut(&self.member_id)
            .expect("storage")
            .candidate_term_id = candidate_term_id;
    }
    fn random(&mut self) -> f64 {
        self.rng.next_f64()
    }
    fn record_snapshot(&mut self, fragments: &[Vec<u8>]) -> i64 {
        let mut w = self.world.borrow_mut();
        let s = w.storage.get_mut(&self.member_id).expect("storage");
        let recording_id = 1_000_000 + s.snapshot_recordings.len() as i64;
        s.snapshot_recordings
            .insert(recording_id, fragments.to_vec());
        recording_id
    }
    fn read_snapshot(&self, recording_id: i64) -> Option<Vec<Vec<u8>>> {
        self.world.borrow().storage[&self.member_id]
            .snapshot_recordings
            .get(&recording_id)
            .cloned()
    }
    fn append_snapshot_entries(&mut self, entries: &[Snapshot]) -> Result<(), String> {
        let mut w = self.world.borrow_mut();
        let s = w.storage.get_mut(&self.member_id).expect("storage");
        s.snapshots.extend_from_slice(entries);
        Ok(())
    }
    fn snapshot_entries(&self) -> Vec<Snapshot> {
        self.world.borrow().storage[&self.member_id]
            .snapshots
            .clone()
    }
    fn backup_source(&self, log_position: i64, service_count: usize) -> Option<BackupSource> {
        let w = self.world.borrow();
        let s = &w.storage[&self.member_id];
        let last = s.terms.last()?;
        let snapshots = crate::snapshot::latest_snapshot_set(&s.snapshots, service_count, |set| {
            set[0].log_position <= log_position
        });
        Some(BackupSource {
            log_recording_id: s.recording_id,
            leadership_term_id: last.leadership_term_id,
            term_base_log_position: last.term_base_log_position,
            commit_position_counter_id: self.member_id,
            snapshots: snapshots.unwrap_or_default(),
        })
    }
    fn control_toggle(&self) -> ToggleState {
        self.world
            .borrow()
            .links
            .get(&self.member_id)
            .map(|l| l.toggle)
            .unwrap_or_default()
    }
    fn set_control_toggle(&mut self, state: ToggleState) {
        self.world
            .borrow_mut()
            .links
            .entry(self.member_id)
            .or_default()
            .toggle = state;
    }
}

struct Outbox<'a> {
    from: i32,
    world: &'a RefCell<World>,
}

impl ConsensusTransport for Outbox<'_> {
    fn send(&mut self, member_id: i32, bytes: &[u8]) -> bool {
        self.world.borrow_mut().send(self.from, member_id, bytes);
        // UDP: a send succeeds whether or not the datagram arrives.
        true
    }
}

/// Simulation parameters.
#[derive(Debug, Clone, Copy)]
pub struct SimulationConfig {
    pub member_count: usize,
    pub seed: u64,
    pub min_delay_ns: i64,
    pub max_delay_ns: i64,
    pub drop_probability: f64,
    /// Duty cycle period of every member.
    pub step_ns: i64,
    pub election: ElectionConfig,
    pub session_timeout_ns: i64,
}

impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            member_count: 3,
            seed: 1,
            min_delay_ns: 100_000,
            max_delay_ns: 5_000_000,
            drop_probability: 0.0,
            step_ns: 1_000_000,
            session_timeout_ns: crate::consensus_module::SESSION_TIMEOUT_DEFAULT_NS,
            election: ElectionConfig {
                election_timeout_ns: 200_000_000,
                election_status_interval_ns: 20_000_000,
                leader_heartbeat_timeout_ns: 500_000_000,
                leader_heartbeat_interval_ns: 50_000_000,
                startup_canvass_timeout_ns: 400_000_000,
                appointed_leader_id: -1,
                app_version: 0,
            },
        }
    }
}

/// An observation of a member being leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderObservation {
    pub time_ns: i64,
    pub member_id: i32,
    pub leadership_term_id: i64,
}

/// The simulated cluster.
pub struct Simulation {
    pub world: Rc<RefCell<World>>,
    members: Vec<ClusterMember>,
    nodes: Vec<Option<ConsensusModuleCore<SimBackend>>>,
    /// Every completed election per member: `(time, leadership term, role)`.
    pub elections: Vec<Vec<(i64, i64, Role)>>,
    /// Every time a member acted as leader of a term.
    pub leader_observations: Vec<LeaderObservation>,
    /// Commit positions observed per member over time, one list per member lifetime (a
    /// restart recovers the commit position from storage and starts a new list).
    pub commit_history: Vec<Vec<Vec<(i64, i64)>>>,
    pub errors: Vec<(i32, String)>,
    service_factory: Option<(usize, ServiceFactory)>,
    /// Service containers per member, by service id.
    services: Vec<Vec<ClusteredServiceContainer>>,
    /// Egress sent by leaders' services: `(member, egress)`.
    pub egress: Vec<(i32, Egress)>,
    /// Snapshots completed per member: `(leadership term, log position)`.
    pub snapshots_taken: Vec<Vec<(i64, i64)>>,
}

impl std::fmt::Debug for Simulation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Simulation")
            .field("now_ns", &self.world.borrow().now_ns)
            .field("nodes", &self.nodes)
            .finish_non_exhaustive()
    }
}

impl Simulation {
    pub fn new(config: SimulationConfig) -> Self {
        Self::build(config, None)
    }

    /// A cluster whose members each run `service_count` services (service ids `0..n`).
    pub fn with_services(
        config: SimulationConfig,
        service_count: usize,
        factory: impl Fn(i32, i32) -> Box<dyn ClusteredService> + 'static,
    ) -> Self {
        Self::build(config, Some((service_count, Rc::new(factory))))
    }

    fn build(config: SimulationConfig, service_factory: Option<(usize, ServiceFactory)>) -> Self {
        let n = config.member_count;
        let spec = (0..n)
            .map(|i| format!("{i},sim:{i}:1,sim:{i}:2,sim:{i}:3,sim:{i}:4,sim:{i}:5"))
            .collect::<Vec<_>>()
            .join("|");
        let members = ClusterMember::parse(&spec).expect("simulated members");
        let mut storage = HashMap::new();
        let mut links = HashMap::new();
        for i in 0..n as i32 {
            storage.insert(
                i,
                MemberStorage {
                    recording_id: 1000 + i as i64,
                    candidate_term_id: NULL_VALUE,
                    ..MemberStorage::default()
                },
            );
            links.insert(i, MemberLinks::default());
        }
        let world = Rc::new(RefCell::new(World {
            now_ns: 0,
            rng: SimRng::new(config.seed),
            config,
            storage,
            links,
            in_flight: BTreeMap::new(),
            seq: 0,
            partition: None,
            crashed: Vec::new(),
            next_session_id: 0,
            messages_sent: 0,
            messages_dropped: 0,
        }));
        let mut sim = Self {
            world,
            members,
            nodes: (0..n).map(|_| None).collect(),
            elections: vec![Vec::new(); n],
            leader_observations: Vec::new(),
            commit_history: vec![vec![Vec::new()]; n],
            errors: Vec::new(),
            service_factory,
            services: (0..n).map(|_| Vec::new()).collect(),
            egress: Vec::new(),
            snapshots_taken: vec![Vec::new(); n],
        };
        for i in 0..n as i32 {
            sim.start_node(i);
        }
        sim
    }

    fn start_node(&mut self, id: i32) {
        let (seed, now, election, w_session_timeout) = {
            let w = self.world.borrow();
            (
                w.config.seed,
                w.now_ns,
                w.config.election,
                w.config.session_timeout_ns,
            )
        };
        let (term, base) = {
            let w = self.world.borrow();
            w.storage[&id]
                .terms
                .last()
                .map(|t| (t.leadership_term_id, t.term_base_log_position))
                .unwrap_or((NULL_VALUE, 0))
        };
        let backend = SimBackend {
            member_id: id,
            world: Rc::clone(&self.world),
            rng: SimRng::new(seed ^ (0xA5A5_0000 + id as u64 * 7919) ^ now as u64),
        };
        self.nodes[id as usize] = Some(ConsensusModuleCore::new(
            ConsensusModuleConfig {
                member_id: id,
                election,
                service_count: self
                    .service_factory
                    .as_ref()
                    .map(|(count, _)| *count)
                    .unwrap_or(0),
                session_timeout_ns: w_session_timeout,
            },
            self.members.clone(),
            backend,
            term,
            base,
            now,
        ));
        // Services start from the recovered snapshot, if any, and replay the member's log
        // after it (Req 24.4).
        let node = self.nodes[id as usize].as_ref().expect("node just started");
        self.services[id as usize] = match &self.service_factory {
            Some((count, factory)) => (0..*count as i32)
                .map(|service_id| {
                    let mut c =
                        ClusteredServiceContainer::new(id, service_id, factory(id, service_id));
                    c.start_from(node.recovered_service_snapshot(service_id));
                    c
                })
                .collect(),
            None => Vec::new(),
        };
    }

    /// The service containers of `member` (empty while crashed).
    pub fn services(&self, member: i32) -> &[ClusteredServiceContainer] {
        &self.services[member as usize]
    }

    /// Delivers committed log to every service, then hands their requests to the module.
    fn run_services(&mut self, now: i64) {
        for (i, containers) in self.services.iter_mut().enumerate() {
            let Some(node) = self.nodes[i].as_mut() else {
                continue;
            };
            let commit = node.commit_position();
            for c in containers.iter_mut() {
                if node.election_state().is_none() {
                    c.set_role(node.role());
                }
                if commit > c.log_position() {
                    let messages = node.committed_messages(c.log_position());
                    c.on_committed_log(&messages, commit);
                }
                for request in c.take_requests() {
                    node.on_service_request(&request, now);
                }
                self.egress
                    .extend(c.take_egress().into_iter().map(|e| (i as i32, e)));
            }
        }
    }

    /// Leader: opens a client session (SessionOpenEvent); returns its cluster session id.
    pub fn open_session(&mut self, member: i32, response_channel: &str) -> Option<i64> {
        let now = self.now_ns();
        self.nodes[member as usize]
            .as_mut()?
            .open_session(0, 102, response_channel, &[], now)
            .ok()
    }

    /// Sets the members' ingress endpoints (index = member id), e.g. to serve real clients.
    pub fn set_ingress_endpoints(&mut self, endpoints: &[&str]) {
        for (id, endpoint) in endpoints.iter().enumerate() {
            if let Some(m) = self.members.get_mut(id) {
                m.ingress_endpoint = endpoint.to_string();
            }
            for node in self.nodes.iter_mut().flatten() {
                node.set_member_ingress_endpoint(id as i32, endpoint);
            }
        }
    }

    /// Sets `member`'s cluster control toggle (e.g. SNAPSHOT, as `ClusterTool snapshot`).
    pub fn set_control_toggle(&mut self, member: i32, state: ToggleState) {
        self.world
            .borrow_mut()
            .links
            .entry(member)
            .or_default()
            .toggle = state;
    }

    pub fn control_toggle(&self, member: i32) -> ToggleState {
        self.world
            .borrow()
            .links
            .get(&member)
            .map(|l| l.toggle)
            .unwrap_or_default()
    }

    pub fn now_ns(&self) -> i64 {
        self.world.borrow().now_ns
    }

    pub fn node(&self, id: i32) -> Option<&ConsensusModuleCore<SimBackend>> {
        self.nodes[id as usize].as_ref()
    }

    pub fn node_mut(&mut self, id: i32) -> Option<&mut ConsensusModuleCore<SimBackend>> {
        self.nodes[id as usize].as_mut()
    }

    /// Closes the log image of follower `id` for good, as when it lost data that can no longer
    /// be resent; consensus messages still flow.
    pub fn close_log_image(&mut self, id: i32) {
        if let Some(l) = self.world.borrow_mut().links.get_mut(&id) {
            l.image_closed = true;
        }
    }

    /// Splits the cluster into groups that cannot reach each other.
    pub fn partition(&mut self, groups: Vec<Vec<i32>>) {
        self.world.borrow_mut().partition = Some(groups);
    }

    pub fn heal(&mut self) {
        self.world.borrow_mut().partition = None;
    }

    /// Stops a member; its storage survives.
    pub fn crash(&mut self, id: i32) {
        self.nodes[id as usize] = None;
        self.services[id as usize].clear();
        let mut w = self.world.borrow_mut();
        w.crashed.push(id);
        w.links.insert(id, MemberLinks::default());
    }

    /// Restarts a crashed member from its storage.
    pub fn restart(&mut self, id: i32) {
        self.commit_history[id as usize].push(Vec::new());
        self.world.borrow_mut().crashed.retain(|c| *c != id);
        self.start_node(id);
    }

    /// Advances time by one step: every live member runs its duty cycle, then messages due
    /// are delivered.
    pub fn step(&mut self) {
        let step = self.world.borrow().config.step_ns;
        let now = {
            let mut w = self.world.borrow_mut();
            w.now_ns += step;
            w.now_ns
        };
        for id in 0..self.nodes.len() as i32 {
            if let Some(node) = self.nodes[id as usize].as_mut() {
                let mut out = Outbox {
                    from: id,
                    world: &self.world,
                };
                node.do_work(&mut out, now);
            }
        }
        loop {
            let next = {
                let mut w = self.world.borrow_mut();
                match w.in_flight.first_key_value() {
                    Some((&(at, seq), _)) if at <= now => w.in_flight.remove(&(at, seq)),
                    _ => None,
                }
            };
            let Some(m) = next else { break };
            if !self.world.borrow().connected(m.from, m.to) {
                self.world.borrow_mut().messages_dropped += 1;
                continue;
            }
            if let (Some(node), Some(message)) = (
                self.nodes[m.to as usize].as_mut(),
                ConsensusMessage::decode(&m.bytes),
            ) {
                let mut out = Outbox {
                    from: m.to,
                    world: &self.world,
                };
                node.on_message(&mut out, &message, now);
            }
        }
        self.run_services(now);
        self.observe(now);
    }

    fn observe(&mut self, now: i64) {
        for (i, slot) in self.nodes.iter_mut().enumerate() {
            let Some(node) = slot.as_mut() else { continue };
            for event in node.take_events() {
                match event {
                    ClusterEvent::ElectionComplete {
                        leadership_term_id,
                        role,
                        ..
                    } => self.elections[i].push((now, leadership_term_id, role)),
                    ClusterEvent::ElectionError(e) => self.errors.push((i as i32, e)),
                    ClusterEvent::SnapshotTaken {
                        leadership_term_id,
                        log_position,
                    } => self.snapshots_taken[i].push((leadership_term_id, log_position)),
                    ClusterEvent::CommitPosition { .. } | ClusterEvent::ElectionStarted { .. } => {}
                }
            }
            // A leader inside an election acts for the election's term (the module's term id
            // only moves when the election completes).
            if node.role() == Role::Leader {
                let leadership_term_id = node
                    .election()
                    .map(|e| e.leadership_term_id())
                    .unwrap_or_else(|| node.leadership_term_id());
                self.leader_observations.push(LeaderObservation {
                    time_ns: now,
                    member_id: i as i32,
                    leadership_term_id,
                });
            }
            let term = node.leadership_term_id();
            if let Some(lifetime) = self.commit_history[i].last_mut() {
                lifetime.push((term, node.commit_position()));
            }
        }
    }

    pub fn run_for(&mut self, duration_ns: i64) {
        let end = self.now_ns() + duration_ns;
        while self.now_ns() < end {
            self.step();
        }
    }

    /// Runs until `pred` holds or `max_ns` elapses; returns whether it held.
    pub fn run_until(&mut self, max_ns: i64, mut pred: impl FnMut(&Simulation) -> bool) -> bool {
        let end = self.now_ns() + max_ns;
        while self.now_ns() < end {
            if pred(self) {
                return true;
            }
            self.step();
        }
        pred(self)
    }

    /// Members that are leader with no election running.
    pub fn stable_leaders(&self) -> Vec<(i32, i64)> {
        self.nodes
            .iter()
            .flatten()
            .filter(|n| n.role() == Role::Leader && n.election_state().is_none())
            .map(|n| (n.member_id(), n.leadership_term_id()))
            .collect()
    }

    /// `true` when every live member agrees on one leader with no election running.
    pub fn has_stable_leader(&self) -> bool {
        let leaders = self.stable_leaders();
        if leaders.len() != 1 {
            return false;
        }
        let (leader, term) = leaders[0];
        self.nodes.iter().flatten().all(|n| {
            n.election_state().is_none()
                && n.leadership_term_id() == term
                && n.leader_member_id() == Some(leader)
        })
    }

    /// Violations of "at most one leader per leadership term" (Property 17).
    pub fn leaders_per_term(&self) -> BTreeMap<i64, Vec<i32>> {
        let mut by_term: BTreeMap<i64, Vec<i32>> = BTreeMap::new();
        for o in &self.leader_observations {
            let v = by_term.entry(o.leadership_term_id).or_default();
            if !v.contains(&o.member_id) {
                v.push(o.member_id);
            }
        }
        for (i, elections) in self.elections.iter().enumerate() {
            for (_, term, role) in elections {
                if *role == Role::Leader {
                    let v = by_term.entry(*term).or_default();
                    if !v.contains(&(i as i32)) {
                        v.push(i as i32);
                    }
                }
            }
        }
        by_term
    }

    /// Leader ingress: sequences `payload` into the leader's log (Req 23.1).
    pub fn offer_ingress(
        &mut self,
        member: i32,
        cluster_session_id: i64,
        payload: &[u8],
    ) -> Option<i64> {
        let now = self.now_ns();
        self.nodes[member as usize]
            .as_mut()?
            .offer_ingress(cluster_session_id, payload, now)
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rng_is_reproducible() {
        let mut a = SimRng::new(42);
        let mut b = SimRng::new(42);
        for _ in 0..100 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
        let x = SimRng::new(7).next_f64();
        assert!((0.0..1.0).contains(&x));
    }

    #[test]
    fn three_members_elect_a_stable_leader() {
        let mut sim = Simulation::new(SimulationConfig::default());
        assert!(
            sim.run_until(5_000_000_000, Simulation::has_stable_leader),
            "{sim:?}"
        );
        let (leader, term) = sim.stable_leaders()[0];
        assert_eq!(term, 0);
        // Stays stable with heartbeats for a while.
        sim.run_for(2_000_000_000);
        assert_eq!(sim.stable_leaders(), vec![(leader, term)]);
    }

    #[test]
    fn same_seed_same_history() {
        let run = |seed| {
            let mut sim = Simulation::new(SimulationConfig {
                seed,
                ..SimulationConfig::default()
            });
            sim.run_for(3_000_000_000);
            (sim.stable_leaders(), sim.elections.clone())
        };
        assert_eq!(run(9), run(9));
    }

    #[test]
    fn crashed_leader_is_replaced_and_rejoins_as_follower() {
        let mut sim = Simulation::new(SimulationConfig::default());
        assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
        let (leader, term) = sim.stable_leaders()[0];
        sim.crash(leader);
        assert!(
            sim.run_until(10_000_000_000, Simulation::has_stable_leader),
            "{sim:?}"
        );
        let (new_leader, new_term) = sim.stable_leaders()[0];
        assert_ne!(new_leader, leader);
        assert!(new_term > term);
        sim.restart(leader);
        assert!(
            sim.run_until(10_000_000_000, |s| s.has_stable_leader()
                && s.node(leader)
                    .is_some_and(|n| n.leader_member_id() == Some(new_leader))),
            "{sim:?}"
        );
    }

    #[test]
    fn partitions_heal() {
        let mut sim = Simulation::new(SimulationConfig {
            seed: 3,
            ..SimulationConfig::default()
        });
        assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
        let (leader, _) = sim.stable_leaders()[0];
        let others: Vec<i32> = (0..3).filter(|i| *i != leader).collect();
        sim.partition(vec![vec![leader], others]);
        sim.run_for(3_000_000_000);
        sim.heal();
        assert!(
            sim.run_until(10_000_000_000, Simulation::has_stable_leader),
            "{sim:?}"
        );
        for (term, leaders) in sim.leaders_per_term() {
            assert!(leaders.len() <= 1, "term {term}: {leaders:?}");
        }
    }
}
