//! A recording [`Cluster`] for driving `RfqService` without a network, plus a service-level log.

use std::collections::BTreeMap;

use aeron_cluster::election::Role;
use aeron_cluster::{ClientSession, Cluster, ClusteredService, MOCKED_OFFER};
use aeron_sbe::cluster::CloseReason;
use proptest::prelude::*;
use rfq_example::domain::Command;
use rfq_example::protocol::Message;

/// A timer request the service made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimerRequest {
    Schedule(i64, i64),
    Cancel(i64),
}

#[derive(Debug)]
pub struct FakeCluster {
    pub role: Role,
    pub time: i64,
    pub sessions: BTreeMap<i64, ClientSession>,
    /// `(session, bytes)` in offer order (leader only).
    pub offers: Vec<(i64, Vec<u8>)>,
    pub timers: Vec<TimerRequest>,
}

impl FakeCluster {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            time: 0,
            sessions: BTreeMap::new(),
            offers: Vec::new(),
            timers: Vec::new(),
        }
    }

    pub fn leader() -> Self {
        Self::new(Role::Leader)
    }

    pub fn session(id: i64) -> ClientSession {
        ClientSession {
            id,
            response_stream_id: 102,
            response_channel: format!("aeron:udp?endpoint=localhost:{}", 30_000 + id),
            encoded_principal: Vec::new(),
        }
    }

    /// Opens a session and tells the service, as the container does.
    pub fn open(&mut self, service: &mut dyn ClusteredService, id: i64) {
        let s = Self::session(id);
        self.sessions.insert(id, s.clone());
        let t = self.time;
        service.on_session_open(self, &s, t);
    }

    pub fn close(&mut self, service: &mut dyn ClusteredService, id: i64) {
        if let Some(s) = self.sessions.remove(&id) {
            let t = self.time;
            service.on_session_close(self, &s, t, CloseReason::ClientAction);
        }
    }

    /// Delivers a session message from `sender` (`None` if that session is not open).
    pub fn send(&mut self, service: &mut dyn ClusteredService, sender: i64, payload: &[u8]) {
        let s = self.sessions.get(&sender).cloned();
        let t = self.time;
        service.on_session_message(self, s.as_ref(), t, payload);
    }

    pub fn command(&mut self, service: &mut dyn ClusteredService, sender: i64, c: Command) {
        let bytes = command_message(c).to_bytes().unwrap();
        self.send(service, sender, &bytes);
    }

    pub fn timer(&mut self, service: &mut dyn ClusteredService, id: i64) {
        let t = self.time;
        service.on_timer_event(self, id, t);
    }

    /// Decoded offers since the last call.
    pub fn take_offers(&mut self) -> Vec<(i64, Message)> {
        std::mem::take(&mut self.offers)
            .into_iter()
            .map(|(s, b)| (s, Message::decode(&b).unwrap()))
            .collect()
    }
}

impl Cluster for FakeCluster {
    fn member_id(&self) -> i32 {
        0
    }
    fn role(&self) -> Role {
        self.role
    }
    fn service_id(&self) -> i32 {
        0
    }
    fn time(&self) -> i64 {
        self.time
    }
    fn log_position(&self) -> i64 {
        0
    }
    fn schedule_timer(&mut self, correlation_id: i64, deadline: i64) -> bool {
        self.timers
            .push(TimerRequest::Schedule(correlation_id, deadline));
        true
    }
    fn cancel_timer(&mut self, correlation_id: i64) -> bool {
        self.timers.push(TimerRequest::Cancel(correlation_id));
        true
    }
    fn offer(&mut self, cluster_session_id: i64, payload: &[u8]) -> i64 {
        if self.role != Role::Leader {
            return MOCKED_OFFER;
        }
        if !self.sessions.contains_key(&cluster_session_id) {
            return -1;
        }
        self.offers.push((cluster_session_id, payload.to_vec()));
        payload.len() as i64
    }
    fn client_session(&self, cluster_session_id: i64) -> Option<&ClientSession> {
        self.sessions.get(&cluster_session_id)
    }
    fn client_sessions(&self) -> Vec<&ClientSession> {
        self.sessions.values().collect()
    }
    fn close_client_session(&mut self, cluster_session_id: i64) -> bool {
        self.sessions.contains_key(&cluster_session_id)
    }
}

/// The message carrying a command.
pub fn command_message(c: Command) -> Message {
    match c {
        Command::AddInstrument(m) => m.into(),
        Command::SetInstrumentEnabledFlag(m) => m.into(),
        Command::ListInstruments(m) => m.into(),
        Command::CreateRfq(m) => m.into(),
        Command::QuoteRfq(m) => m.into(),
        Command::CancelRfq(m) => m.into(),
        Command::CounterRfq(m) => m.into(),
        Command::AcceptRfq(m) => m.into(),
        Command::RejectRfq(m) => m.into(),
    }
}

/// One entry of the cluster log as the service sees it.
#[derive(Debug, Clone)]
pub enum LogEntry {
    /// A session message; the sender may not be open.
    Message(i64, Vec<u8>),
    Timer(i64),
    Open(i64),
    Close(i64),
    Advance(i64),
}

fn payload() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        10 => super::log::command().prop_map(|c| command_message(c).to_bytes().unwrap()),
        1 => super::gen::message().prop_map(|m| m.to_bytes().unwrap()),
        1 => proptest::collection::vec(any::<u8>(), 0..80),
    ]
}

pub fn entry() -> impl Strategy<Value = LogEntry> {
    prop_oneof![
        14 => (0..5i64, payload()).prop_map(|(s, p)| LogEntry::Message(s, p)),
        2 => prop_oneof![1..=6i64, Just(-1i64)].prop_map(LogEntry::Timer),
        2 => (1..5i64).prop_map(LogEntry::Open),
        1 => (1..5i64).prop_map(LogEntry::Close),
        1 => prop_oneof![(0..5i64).prop_map(|k| k * 1_000), 0..5_000i64].prop_map(LogEntry::Advance),
    ]
}

/// A log that opens sessions 1 and 2 and adds instrument AAA first.
pub fn log() -> impl Strategy<Value = Vec<LogEntry>> {
    proptest::collection::vec(entry(), 0..150).prop_map(|mut v| {
        let seed = super::cmd::add_instrument("AAA", true, 5);
        let mut start = vec![
            LogEntry::Open(1),
            LogEntry::Open(2),
            LogEntry::Message(1, command_message(seed).to_bytes().unwrap()),
        ];
        start.append(&mut v);
        start
    })
}

/// Feeds `entries` to `service` through `cluster`, starting at `super::log::START_MS`.
pub fn drive(service: &mut dyn ClusteredService, cluster: &mut FakeCluster, entries: &[LogEntry]) {
    if cluster.time == 0 {
        cluster.time = super::log::START_MS;
    }
    for e in entries {
        match e {
            LogEntry::Message(s, p) => cluster.send(service, *s, p),
            LogEntry::Timer(id) => cluster.timer(service, *id),
            LogEntry::Open(s) => {
                if !cluster.sessions.contains_key(s) {
                    cluster.open(service, *s);
                }
            }
            LogEntry::Close(s) => cluster.close(service, *s),
            LogEntry::Advance(dt) => cluster.time += dt,
        }
    }
}
