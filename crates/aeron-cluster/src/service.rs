//! Clustered services (`ClusteredService`, `ClusteredServiceAgent` at 1.53.0), Req 25.
//!
//! A [`ClusteredServiceContainer`] consumes the committed cluster log of its member up to the
//! commit position and calls the service; the service talks back through the [`Cluster`]
//! handle: timers and other requests are queued for the consensus module, egress is
//! collected for the member's sessions. Every member runs the same services on the same log,
//! so their state is identical.

use std::collections::BTreeMap;

use aeron_sbe::cluster::{CloseReason, ClusterAction, Message};

use crate::election::Role;
use crate::snapshot::{encode_service_snapshot, ServiceSnapshot};

/// A client session as seen by services (`ClientSession`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientSession {
    pub id: i64,
    pub response_stream_id: i32,
    pub response_channel: String,
    pub encoded_principal: Vec<u8>,
}

/// A request from a service to its consensus module (`ServiceAdapter` messages).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceRequest {
    ScheduleTimer {
        correlation_id: i64,
        deadline: i64,
    },
    CancelTimer {
        correlation_id: i64,
    },
    /// Close a session (`ClientSession.close` → CloseSession).
    CloseSession {
        cluster_session_id: i64,
    },
    /// The service took its snapshot for the SNAPSHOT ClusterActionRequest ending at
    /// `log_position` (`ServiceAck`); the module records `fragments` (Req 24.1).
    SnapshotTaken {
        service_id: i32,
        log_position: i64,
        leadership_term_id: i64,
        fragments: Vec<Vec<u8>>,
    },
}

/// An egress message the leader sends to a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Egress {
    pub service_id: i32,
    pub cluster_session_id: i64,
    pub payload: Vec<u8>,
}

/// `ClientSession.MOCKED_OFFER`: what offer returns on a follower, where egress is dropped.
pub const MOCKED_OFFER: i64 = 1;

/// The cluster as seen by a service while it handles a callback (`Cluster`).
pub trait Cluster {
    fn member_id(&self) -> i32;
    fn role(&self) -> Role;
    fn service_id(&self) -> i32;
    /// Cluster time of the message being processed (ms).
    fn time(&self) -> i64;
    /// Log position after the message being processed.
    fn log_position(&self) -> i64;
    /// Schedules (or reschedules) a timer; it fires as a TimerEvent in the log.
    fn schedule_timer(&mut self, correlation_id: i64, deadline: i64) -> bool;
    fn cancel_timer(&mut self, correlation_id: i64) -> bool;
    /// Sends egress to a session. On a follower nothing is sent and [`MOCKED_OFFER`] is
    /// returned, so the service behaves the same on every member (Req 25.4).
    fn offer(&mut self, cluster_session_id: i64, payload: &[u8]) -> i64;
    fn client_session(&self, cluster_session_id: i64) -> Option<&ClientSession>;
    fn client_sessions(&self) -> Vec<&ClientSession>;
    /// Asks the consensus module to close a session.
    fn close_client_session(&mut self, cluster_session_id: i64) -> bool;
}

/// Business logic replicated by the cluster (`ClusteredService`, Req 25.1).
pub trait ClusteredService {
    /// Called once, after loading `snapshot` (the service's own bytes) if any.
    fn on_start(&mut self, cluster: &mut dyn Cluster, snapshot: Option<&[u8]>);
    fn on_session_open(
        &mut self,
        cluster: &mut dyn Cluster,
        session: &ClientSession,
        timestamp: i64,
    );
    fn on_session_close(
        &mut self,
        cluster: &mut dyn Cluster,
        session: &ClientSession,
        timestamp: i64,
        reason: CloseReason,
    );
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        timestamp: i64,
        payload: &[u8],
    );
    fn on_timer_event(&mut self, cluster: &mut dyn Cluster, correlation_id: i64, timestamp: i64);
    /// Returns the service state to store in a snapshot.
    fn on_take_snapshot(&mut self, cluster: &mut dyn Cluster) -> Vec<u8>;
    fn on_role_change(&mut self, role: Role);
    fn on_terminate(&mut self, cluster: &mut dyn Cluster);
    #[allow(clippy::too_many_arguments)]
    fn on_new_leadership_term_event(
        &mut self,
        _cluster: &mut dyn Cluster,
        _leadership_term_id: i64,
        _log_position: i64,
        _timestamp: i64,
        _term_base_log_position: i64,
        _leader_member_id: i32,
        _log_session_id: i32,
        _app_version: i32,
    ) {
    }
}

/// Per-callback view handed to the service.
struct ClusterView<'a> {
    member_id: i32,
    service_id: i32,
    role: Role,
    time: i64,
    log_position: i64,
    sessions: &'a BTreeMap<i64, ClientSession>,
    requests: &'a mut Vec<ServiceRequest>,
    egress: &'a mut Vec<Egress>,
}

impl Cluster for ClusterView<'_> {
    fn member_id(&self) -> i32 {
        self.member_id
    }
    fn role(&self) -> Role {
        self.role
    }
    fn service_id(&self) -> i32 {
        self.service_id
    }
    fn time(&self) -> i64 {
        self.time
    }
    fn log_position(&self) -> i64 {
        self.log_position
    }
    fn schedule_timer(&mut self, correlation_id: i64, deadline: i64) -> bool {
        self.requests.push(ServiceRequest::ScheduleTimer {
            correlation_id,
            deadline,
        });
        true
    }
    fn cancel_timer(&mut self, correlation_id: i64) -> bool {
        self.requests
            .push(ServiceRequest::CancelTimer { correlation_id });
        true
    }
    fn offer(&mut self, cluster_session_id: i64, payload: &[u8]) -> i64 {
        if self.role != Role::Leader {
            return MOCKED_OFFER;
        }
        if !self.sessions.contains_key(&cluster_session_id) {
            return -1;
        }
        self.egress.push(Egress {
            service_id: self.service_id,
            cluster_session_id,
            payload: payload.to_vec(),
        });
        payload.len() as i64
    }
    fn client_session(&self, cluster_session_id: i64) -> Option<&ClientSession> {
        self.sessions.get(&cluster_session_id)
    }
    fn client_sessions(&self) -> Vec<&ClientSession> {
        self.sessions.values().collect()
    }
    fn close_client_session(&mut self, cluster_session_id: i64) -> bool {
        if !self.sessions.contains_key(&cluster_session_id) {
            return false;
        }
        self.requests
            .push(ServiceRequest::CloseSession { cluster_session_id });
        true
    }
}

/// Hosts one service on one member (`ClusteredServiceContainer` / `ClusteredServiceAgent`).
pub struct ClusteredServiceContainer {
    member_id: i32,
    service_id: i32,
    service: Box<dyn ClusteredService>,
    role: Role,
    /// Log position up to which the log was delivered.
    log_position: i64,
    time: i64,
    sessions: BTreeMap<i64, ClientSession>,
    requests: Vec<ServiceRequest>,
    egress: Vec<Egress>,
    started: bool,
}

impl std::fmt::Debug for ClusteredServiceContainer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusteredServiceContainer")
            .field("member_id", &self.member_id)
            .field("service_id", &self.service_id)
            .field("log_position", &self.log_position)
            .field("sessions", &self.sessions.len())
            .finish_non_exhaustive()
    }
}

impl ClusteredServiceContainer {
    pub fn new(member_id: i32, service_id: i32, service: Box<dyn ClusteredService>) -> Self {
        Self {
            member_id,
            service_id,
            service,
            role: Role::Follower,
            log_position: 0,
            time: 0,
            sessions: BTreeMap::new(),
            requests: Vec::new(),
            egress: Vec::new(),
            started: false,
        }
    }

    pub fn service_id(&self) -> i32 {
        self.service_id
    }
    /// Log position delivered so far.
    pub fn log_position(&self) -> i64 {
        self.log_position
    }
    pub fn sessions(&self) -> &BTreeMap<i64, ClientSession> {
        &self.sessions
    }
    pub fn service(&self) -> &dyn ClusteredService {
        self.service.as_ref()
    }
    pub fn service_mut(&mut self) -> &mut dyn ClusteredService {
        self.service.as_mut()
    }

    fn view(&mut self) -> (ClusterView<'_>, &mut dyn ClusteredService) {
        (
            ClusterView {
                member_id: self.member_id,
                service_id: self.service_id,
                role: self.role,
                time: self.time,
                log_position: self.log_position,
                sessions: &self.sessions,
                requests: &mut self.requests,
                egress: &mut self.egress,
            },
            self.service.as_mut(),
        )
    }

    /// Starts the service from a decoded snapshot, if any (Req 24.4).
    pub fn start_from(&mut self, snapshot: Option<&ServiceSnapshot>) {
        self.start(snapshot.map(|s| (s.data.as_slice(), s.log_position, s.sessions.clone())));
    }

    /// Starts the service, from a snapshot taken at `log_position` if any (Req 24.4).
    pub fn start(&mut self, snapshot: Option<(&[u8], i64, Vec<ClientSession>)>) {
        if self.started {
            return;
        }
        self.started = true;
        let bytes = match snapshot {
            Some((bytes, log_position, sessions)) => {
                self.log_position = log_position;
                self.sessions = sessions.into_iter().map(|s| (s.id, s)).collect();
                Some(bytes)
            }
            None => None,
        };
        let (mut cluster, service) = self.view();
        service.on_start(&mut cluster, bytes);
    }

    /// Delivers committed log messages after the delivered position, never beyond
    /// `commit_position` (Req 25.3); `messages` are `(position after, message)`. Delivery
    /// stops after a SNAPSHOT action so the module snapshots before the service moves on.
    pub fn on_committed_log(&mut self, messages: &[(i64, Vec<u8>)], commit_position: i64) -> usize {
        if !self.started {
            self.start(None);
        }
        let mut delivered = 0;
        for (end, bytes) in messages {
            if *end <= self.log_position || *end > commit_position {
                continue;
            }
            self.log_position = *end;
            let snapshot = self.dispatch(bytes);
            delivered += 1;
            if snapshot {
                break;
            }
        }
        delivered
    }

    /// Returns `true` when the message was a SNAPSHOT action.
    fn dispatch(&mut self, bytes: &[u8]) -> bool {
        let Ok(message) = Message::decode(bytes) else {
            return false;
        };
        match message {
            Message::SessionMessageHeader(h) => {
                self.time = h.timestamp;
                let payload = &bytes[bytes.len().min(32)..];
                let session = self.sessions.get(&h.cluster_session_id).cloned();
                let (mut cluster, service) = self.view();
                service.on_session_message(&mut cluster, session.as_ref(), h.timestamp, payload);
            }
            Message::TimerEvent(e) => {
                self.time = e.timestamp;
                let (mut cluster, service) = self.view();
                service.on_timer_event(&mut cluster, e.correlation_id, e.timestamp);
            }
            Message::SessionOpenEvent(e) => {
                self.time = e.timestamp;
                let session = ClientSession {
                    id: e.cluster_session_id,
                    response_stream_id: e.response_stream_id,
                    response_channel: e.response_channel,
                    encoded_principal: e.encoded_principal,
                };
                self.sessions.insert(session.id, session.clone());
                let (mut cluster, service) = self.view();
                service.on_session_open(&mut cluster, &session, e.timestamp);
            }
            Message::SessionCloseEvent(e) => {
                self.time = e.timestamp;
                if let Some(session) = self.sessions.remove(&e.cluster_session_id) {
                    let (mut cluster, service) = self.view();
                    service.on_session_close(&mut cluster, &session, e.timestamp, e.close_reason);
                }
            }
            Message::NewLeadershipTermEvent(e) => {
                self.time = e.timestamp;
                let (mut cluster, service) = self.view();
                service.on_new_leadership_term_event(
                    &mut cluster,
                    e.leadership_term_id,
                    e.log_position,
                    e.timestamp,
                    e.term_base_log_position,
                    e.leader_member_id,
                    e.log_session_id,
                    e.app_version,
                );
            }
            Message::ClusterActionRequest(a) if a.action == ClusterAction::Snapshot => {
                self.time = a.timestamp;
                let data = self.take_snapshot();
                let snapshot = ServiceSnapshot {
                    log_position: self.log_position,
                    leadership_term_id: a.leadership_term_id,
                    sessions: self.sessions.values().cloned().collect(),
                    data,
                };
                self.requests.push(ServiceRequest::SnapshotTaken {
                    service_id: self.service_id,
                    log_position: self.log_position,
                    leadership_term_id: a.leadership_term_id,
                    fragments: encode_service_snapshot(&snapshot, 0),
                });
                return true;
            }
            _ => {}
        }
        false
    }

    /// The member's role changed (`onRoleChange`).
    pub fn set_role(&mut self, role: Role) {
        if role != self.role {
            self.role = role;
            self.service.on_role_change(role);
        }
    }

    /// Takes the service's snapshot at the delivered position.
    pub fn take_snapshot(&mut self) -> Vec<u8> {
        let (mut cluster, service) = self.view();
        service.on_take_snapshot(&mut cluster)
    }

    pub fn terminate(&mut self) {
        let (mut cluster, service) = self.view();
        service.on_terminate(&mut cluster);
    }

    /// Requests for the consensus module since the last call.
    pub fn take_requests(&mut self) -> Vec<ServiceRequest> {
        std::mem::take(&mut self.requests)
    }

    /// Egress produced since the last call (leader only).
    pub fn take_egress(&mut self) -> Vec<Egress> {
        std::mem::take(&mut self.egress)
    }
}
