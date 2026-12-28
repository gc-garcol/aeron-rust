//! Cluster session management (`ConsensusModuleAgent` ingress / egress at 1.53.0, Req 26.5,
//! 26.6): the ingress adapter (SessionConnectRequest, ChallengeResponse, SessionKeepAlive,
//! SessionCloseRequest, SessionMessageHeader), pending sessions authenticated through the
//! pluggable [`Authenticator`], keepalive tracking and session timeouts.
//!
//! Sans I/O: egress for clients is queued as [`EgressMessage`]s for the node to publish on
//! each session's response channel.

use aeron_archive::{Authenticator, SessionProxy};
use aeron_sbe::cluster::{
    BackupResponse, BackupResponseSnapshots, Challenge, CloseReason, EventCode, HeartbeatResponse,
    Message, NewLeaderEvent, SessionEvent,
};

use super::{ConsensusModuleCore, IngressError, LogBackend};
use crate::cluster_member::ClusterMember;
use crate::cluster_state::{encode_session_open_event, CmSession};
use crate::consensus::ConsensusMessage;
use crate::election::Role;

/// Client protocol version (`AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION`, 0.3.0).
pub const CLIENT_PROTOCOL_SEMANTIC_VERSION: i32 = 3 << 8;
/// `ConsensusModule.Configuration.SESSION_TIMEOUT_DEFAULT_NS`.
pub const SESSION_TIMEOUT_DEFAULT_NS: i64 = 10_000_000_000;
/// Detail of an AUTHENTICATION_REJECTED SessionEvent.
pub const SESSION_REJECTED_MSG: &str = "authentication rejected";
/// Detail of an ERROR SessionEvent for a client with another major protocol version.
pub const SESSION_INVALID_VERSION_MSG: &str = "invalid client version";
/// Detail of an ERROR SessionEvent for a session that did not authenticate in time.
pub const SESSION_TIMEOUT_MSG: &str = "session timed out";

const fn major(version: i32) -> i32 {
    (version >> 16) & 0xFF
}

/// A message for a client, published on its response channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressMessage {
    pub cluster_session_id: i64,
    pub response_stream_id: i32,
    pub response_channel: String,
    /// An encoded SessionEvent, Challenge or NewLeaderEvent.
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingState {
    /// Waiting for the authenticator.
    Connected,
    /// A Challenge was sent; waiting for the authenticator to decide on the response.
    Challenged,
    /// Authenticated with this principal; waiting for the SessionOpenEvent to be appended.
    Authenticated(Vec<u8>),
}

/// A session that connected but is not open yet (`ClusterSession` in `pendingSessions`).
#[derive(Debug, Clone)]
pub(super) struct PendingSession {
    id: i64,
    correlation_id: i64,
    response_stream_id: i32,
    response_channel: String,
    state: PendingState,
    time_of_last_activity_ns: i64,
}

/// What a cluster backup asked for (`ClusterSession.Action`).
#[derive(Debug, Clone, Copy)]
enum BackupAction {
    Backup { log_position: i64 },
    Heartbeat,
}

/// A cluster backup's request; its session is never opened.
#[derive(Debug, Clone)]
pub(super) struct PendingBackup {
    session: PendingSession,
    action: BackupAction,
}

/// An open session whose OK SessionEvent waits for its SessionOpenEvent to commit.
#[derive(Debug, Clone)]
pub(super) struct AwaitingOpen {
    id: i64,
    correlation_id: i64,
    response_stream_id: i32,
    response_channel: String,
    log_position: i64,
}

/// What the authenticator decided through the [`SessionProxy`].
#[derive(Debug, Default)]
struct Decision {
    session_id: i64,
    challenge: Option<Vec<u8>>,
    principal: Option<Vec<u8>>,
    rejected: bool,
}

impl SessionProxy for Decision {
    fn session_id(&self) -> i64 {
        self.session_id
    }
    fn challenge(&mut self, encoded_challenge: &[u8]) -> bool {
        self.challenge = Some(encoded_challenge.to_vec());
        true
    }
    fn authenticate(&mut self, encoded_principal: &[u8]) -> bool {
        self.principal = Some(encoded_principal.to_vec());
        true
    }
    fn reject(&mut self) {
        self.rejected = true;
    }
}

fn encode<T>(message: Result<Vec<u8>, T>) -> Vec<u8>
where
    T: std::fmt::Debug,
{
    message.expect("egress message encodes")
}

impl<B: LogBackend> ConsensusModuleCore<B> {
    /// Replaces the authenticator (default: accept every session).
    pub fn set_authenticator(&mut self, authenticator: Box<dyn Authenticator>) {
        self.sessions.authenticator = authenticator;
    }

    /// Messages for clients since the last call.
    pub fn take_egress(&mut self) -> Vec<EgressMessage> {
        std::mem::take(&mut self.sessions.egress)
    }

    /// Sessions connected but not yet open.
    pub fn pending_session_count(&self) -> usize {
        self.sessions.pending.len()
    }

    /// Detail of a REDIRECT and NewLeaderEvent: `id=endpoint,...`
    /// (`ClusterMember.ingressEndpoints`).
    fn ingress_endpoints(&self) -> String {
        self.members
            .iter()
            .map(|m| format!("{}={}", m.id, m.ingress_endpoint))
            .collect::<Vec<_>>()
            .join(",")
    }

    #[allow(clippy::too_many_arguments)]
    fn send_event(
        &mut self,
        cluster_session_id: i64,
        correlation_id: i64,
        response_stream_id: i32,
        response_channel: &str,
        code: EventCode,
        detail: &str,
    ) {
        let bytes = encode(
            SessionEvent {
                cluster_session_id,
                correlation_id,
                leadership_term_id: self.st.leadership_term_id,
                leader_member_id: self.st.leader_member_id.unwrap_or(-1),
                code,
                version: CLIENT_PROTOCOL_SEMANTIC_VERSION,
                leader_heartbeat_timeout_ns: self.st.config.leader_heartbeat_timeout_ns,
                detail: detail.to_string(),
            }
            .to_bytes(),
        );
        self.sessions.egress.push(EgressMessage {
            cluster_session_id,
            response_stream_id,
            response_channel: response_channel.to_string(),
            bytes,
        });
    }

    /// Sends a SessionEvent to an open session.
    pub(super) fn send_session_event(
        &mut self,
        cluster_session_id: i64,
        code: EventCode,
        detail: &str,
    ) {
        if let Some(s) = self.state.sessions.get(&cluster_session_id) {
            let (correlation_id, stream, channel) = (
                s.correlation_id,
                s.response_stream_id,
                s.response_channel.clone(),
            );
            self.send_event(
                cluster_session_id,
                correlation_id,
                stream,
                &channel,
                code,
                detail,
            );
        }
    }

    /// Ingress adapter: handles one message from a client (Req 26.1-26.6).
    ///
    /// Takes nothing during an election, as upstream does not poll ingress then: a new leader
    /// may not have applied its whole log yet, and would give out session ids again.
    pub fn on_ingress(&mut self, bytes: &[u8], now_ns: i64) -> Result<(), IngressError> {
        if self.election.is_some() {
            return Err(IngressError::BackPressured);
        }
        self.begin_leadership(now_ns);
        let now_ms = now_ns / 1_000_000;
        let Ok(message) = Message::decode(bytes) else {
            return Ok(());
        };
        match message {
            Message::SessionConnectRequest(r) => {
                if self.st.role != Role::Leader {
                    let endpoints = self.ingress_endpoints();
                    self.send_event(
                        -1,
                        r.correlation_id,
                        r.response_stream_id,
                        &r.response_channel,
                        EventCode::Redirect,
                        &endpoints,
                    );
                    return Err(IngressError::NotLeader);
                }
                if major(r.version) != major(CLIENT_PROTOCOL_SEMANTIC_VERSION) {
                    self.send_event(
                        -1,
                        r.correlation_id,
                        r.response_stream_id,
                        &r.response_channel,
                        EventCode::Error,
                        SESSION_INVALID_VERSION_MSG,
                    );
                    return Ok(());
                }
                let id = self.state.next_session_id;
                self.state.next_session_id += 1;
                self.sessions
                    .authenticator
                    .on_connect_request(id, &r.encoded_credentials, now_ms);
                self.sessions.pending.push(PendingSession {
                    id,
                    correlation_id: r.correlation_id,
                    response_stream_id: r.response_stream_id,
                    response_channel: r.response_channel,
                    state: PendingState::Connected,
                    time_of_last_activity_ns: now_ns,
                });
                Ok(())
            }
            Message::ChallengeResponse(r) => {
                if let Some(p) = self.sessions.pending.iter_mut().find(|p| {
                    p.id == r.cluster_session_id
                        && p.correlation_id == r.correlation_id
                        && p.state == PendingState::Challenged
                }) {
                    p.time_of_last_activity_ns = now_ns;
                    self.sessions.authenticator.on_challenge_response(
                        r.cluster_session_id,
                        &r.encoded_credentials,
                        now_ms,
                    );
                }
                Ok(())
            }
            Message::SessionKeepAlive(k) => {
                if k.leadership_term_id == self.st.leadership_term_id {
                    if let Some(s) = self.state.sessions.get_mut(&k.cluster_session_id) {
                        s.time_of_last_activity_ms = now_ms;
                    }
                }
                Ok(())
            }
            Message::SessionCloseRequest(c) => {
                if c.leadership_term_id != self.st.leadership_term_id {
                    return Ok(());
                }
                self.close_session(c.cluster_session_id, CloseReason::ClientAction, now_ns)
                    .map(|_| ())
            }
            Message::SessionMessageHeader(h) => {
                if h.leadership_term_id != self.st.leadership_term_id {
                    return Ok(());
                }
                if !self.state.sessions.contains_key(&h.cluster_session_id) {
                    return Err(IngressError::UnknownSession);
                }
                let payload = &bytes[bytes.len().min(32)..];
                self.offer_ingress(h.cluster_session_id, payload, now_ns)?;
                if let Some(s) = self.state.sessions.get_mut(&h.cluster_session_id) {
                    s.time_of_last_activity_ms = now_ms;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Runs the authenticator on a pending session that is not authenticated yet: sends its
    /// challenge or rejection. Returns the work done, `None` when the session was rejected.
    fn authenticate(&mut self, p: &mut PendingSession, now_ms: i64) -> Option<usize> {
        let mut decision = Decision {
            session_id: p.id,
            ..Decision::default()
        };
        match p.state {
            PendingState::Connected => self
                .sessions
                .authenticator
                .on_connected_session(&mut decision, now_ms),
            PendingState::Challenged => self
                .sessions
                .authenticator
                .on_challenged_session(&mut decision, now_ms),
            PendingState::Authenticated(_) => return Some(0),
        }
        if decision.rejected {
            self.send_event(
                p.id,
                p.correlation_id,
                p.response_stream_id,
                &p.response_channel,
                EventCode::AuthenticationRejected,
                SESSION_REJECTED_MSG,
            );
            return None;
        }
        if let Some(principal) = decision.principal {
            p.state = PendingState::Authenticated(principal);
            return Some(1);
        }
        match decision.challenge {
            Some(encoded_challenge) if p.state == PendingState::Connected => {
                let bytes = encode(
                    Challenge {
                        correlation_id: p.correlation_id,
                        cluster_session_id: p.id,
                        encoded_challenge,
                    }
                    .to_bytes(),
                );
                self.reply(p, bytes);
                p.state = PendingState::Challenged;
                Some(1)
            }
            _ => Some(0),
        }
    }

    fn reply(&mut self, p: &PendingSession, bytes: Vec<u8>) {
        self.sessions.egress.push(EgressMessage {
            cluster_session_id: p.id,
            response_stream_id: p.response_stream_id,
            response_channel: p.response_channel.clone(),
            bytes,
        });
    }

    /// A message from a cluster backup (`onBackupQuery`, `onHeartbeatRequest`,
    /// `onChallengeResponseForBackupSession`). Every member answers, the leader and followers;
    /// during an election nobody does and the backup asks another member.
    pub(super) fn on_backup_message(&mut self, message: &ConsensusMessage, now_ns: i64) {
        if self.election.is_some() {
            return;
        }
        let now_ms = now_ns / 1_000_000;
        let (action, version, correlation_id, response_stream_id, response_channel, credentials) =
            match message {
                ConsensusMessage::BackupQuery(q) => (
                    BackupAction::Backup {
                        log_position: q.log_position,
                    },
                    q.version,
                    q.correlation_id,
                    q.response_stream_id,
                    &q.response_channel,
                    &q.encoded_credentials,
                ),
                ConsensusMessage::HeartbeatRequest(q) => (
                    BackupAction::Heartbeat,
                    CLIENT_PROTOCOL_SEMANTIC_VERSION,
                    q.correlation_id,
                    q.response_stream_id,
                    &q.response_channel,
                    &q.encoded_credentials,
                ),
                ConsensusMessage::ChallengeResponse(r) => {
                    if let Some(p) = self.sessions.pending_backups.iter_mut().find(|p| {
                        p.session.id == r.cluster_session_id
                            && p.session.state == PendingState::Challenged
                    }) {
                        // The backup waits for the answer to this message from now on.
                        p.session.correlation_id = r.correlation_id;
                        p.session.time_of_last_activity_ns = now_ns;
                        self.sessions.authenticator.on_challenge_response(
                            r.cluster_session_id,
                            &r.encoded_credentials,
                            now_ms,
                        );
                    }
                    return;
                }
                _ => return,
            };
        if major(version) != major(CLIENT_PROTOCOL_SEMANTIC_VERSION) {
            self.send_event(
                -1,
                correlation_id,
                response_stream_id,
                response_channel,
                EventCode::Error,
                SESSION_INVALID_VERSION_MSG,
            );
            return;
        }
        self.sessions
            .authenticator
            .on_connect_request(-1, credentials, now_ms);
        self.sessions.pending_backups.push(PendingBackup {
            session: PendingSession {
                id: -1,
                correlation_id,
                response_stream_id,
                response_channel: response_channel.clone(),
                state: PendingState::Connected,
                time_of_last_activity_ns: now_ns,
            },
            action,
        });
    }

    /// Answers authenticated cluster backups (`processPendingBackupSessions`). As upstream's
    /// default authorisation, whoever authenticates may take a backup.
    pub(super) fn process_pending_backups(&mut self, now_ns: i64) -> usize {
        let timeout = self.sessions.timeout_ns;
        let mut work = 0;
        for mut p in std::mem::take(&mut self.sessions.pending_backups) {
            if now_ns > p.session.time_of_last_activity_ns + timeout {
                work += 1;
                continue;
            }
            match self.authenticate(&mut p.session, now_ns / 1_000_000) {
                Some(n) => work += n,
                None => {
                    work += 1;
                    continue;
                }
            }
            if !matches!(p.session.state, PendingState::Authenticated(_)) {
                self.sessions.pending_backups.push(p);
                continue;
            }
            let correlation_id = p.session.correlation_id;
            let bytes = match p.action {
                BackupAction::Heartbeat => {
                    Some(encode(HeartbeatResponse { correlation_id }.to_bytes()))
                }
                BackupAction::Backup { log_position } => {
                    self.backup_response(correlation_id, log_position)
                }
            };
            if let Some(bytes) = bytes {
                self.reply(&p.session, bytes);
            }
            work += 1;
        }
        work
    }

    fn backup_response(&self, correlation_id: i64, log_position: i64) -> Option<Vec<u8>> {
        let source = self
            .backend
            .backup_source(log_position, self.service_count)?;
        Some(encode(
            BackupResponse {
                correlation_id,
                log_recording_id: source.log_recording_id,
                log_leadership_term_id: source.leadership_term_id,
                log_term_base_log_position: source.term_base_log_position,
                last_leadership_term_id: source.leadership_term_id,
                last_term_base_log_position: source.term_base_log_position,
                commit_position_counter_id: source.commit_position_counter_id,
                leader_member_id: self.st.leader_member_id.unwrap_or(-1),
                member_id: self.st.member_id,
                snapshots: source
                    .snapshots
                    .iter()
                    .map(|s| BackupResponseSnapshots {
                        recording_id: s.recording_id,
                        leadership_term_id: s.leadership_term_id,
                        term_base_log_position: s.term_base_log_position,
                        log_position: s.log_position,
                        timestamp: s.timestamp,
                        service_id: s.service_id,
                    })
                    .collect(),
                cluster_members: ClusterMember::encode_as_string(&self.members),
            }
            .to_bytes(),
        ))
    }

    /// Leader: runs the authenticator on pending sessions and opens the authenticated ones
    /// (`processPendingSessions`); drops those that time out.
    pub(super) fn process_pending_sessions(&mut self, now_ns: i64) -> usize {
        let now_ms = now_ns / 1_000_000;
        let timeout = self.sessions.timeout_ns;
        let mut work = 0;
        let pending = std::mem::take(&mut self.sessions.pending);
        let mut kept = Vec::with_capacity(pending.len());
        for mut p in pending {
            if now_ns > p.time_of_last_activity_ns + timeout {
                self.send_event(
                    p.id,
                    p.correlation_id,
                    p.response_stream_id,
                    &p.response_channel,
                    EventCode::Error,
                    SESSION_TIMEOUT_MSG,
                );
                work += 1;
                continue;
            }
            match self.authenticate(&mut p, now_ms) {
                Some(n) => work += n,
                None => {
                    work += 1;
                    continue;
                }
            }
            if let PendingState::Authenticated(principal) = &p.state {
                if self.check_appendable().is_ok() {
                    let session = CmSession {
                        id: p.id,
                        correlation_id: p.correlation_id,
                        response_stream_id: p.response_stream_id,
                        response_channel: p.response_channel.clone(),
                        encoded_principal: principal.clone(),
                        opened_log_position: 0,
                        time_of_last_activity_ms: now_ms,
                    };
                    let bytes =
                        encode_session_open_event(self.st.leadership_term_id, &session, now_ms);
                    if let Some(position) = self.backend.append_log(&bytes) {
                        self.state.sessions.insert(
                            p.id,
                            CmSession {
                                opened_log_position: position,
                                ..session
                            },
                        );
                        self.sessions.awaiting_open.push(AwaitingOpen {
                            id: p.id,
                            correlation_id: p.correlation_id,
                            response_stream_id: p.response_stream_id,
                            response_channel: p.response_channel.clone(),
                            log_position: position,
                        });
                        work += 1;
                        continue;
                    }
                }
            }
            kept.push(p);
        }
        kept.append(&mut self.sessions.pending);
        self.sessions.pending = kept;
        work + self.send_committed_open_events()
    }

    /// Sends SessionEvent OK once a session's SessionOpenEvent is committed.
    fn send_committed_open_events(&mut self) -> usize {
        let commit = self.st.commit_position;
        let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.sessions.awaiting_open)
            .into_iter()
            .partition(|a| a.log_position <= commit);
        self.sessions.awaiting_open = waiting;
        let n = ready.len();
        for a in ready {
            if self.state.sessions.contains_key(&a.id) {
                self.send_event(
                    a.id,
                    a.correlation_id,
                    a.response_stream_id,
                    &a.response_channel,
                    EventCode::Ok,
                    "",
                );
            }
        }
        n
    }

    /// Leader: closes sessions without a keepalive or message within the session timeout
    /// with reason TIMEOUT; services see the SessionCloseEvent in the log (Req 26.5).
    pub(super) fn check_session_timeouts(&mut self, now_ns: i64) -> usize {
        let now_ms = now_ns / 1_000_000;
        let timeout_ms = self.sessions.timeout_ns / 1_000_000;
        let expired: Vec<i64> = self
            .state
            .sessions
            .values()
            .filter(|s| now_ms > s.time_of_last_activity_ms + timeout_ms)
            .map(|s| s.id)
            .collect();
        let mut work = 0;
        for id in expired {
            if self
                .close_session(id, CloseReason::Timeout, now_ns)
                .is_err()
            {
                break;
            }
            work += 1;
        }
        work
    }

    /// A member became leader: sessions get a fresh activity time and a NewLeaderEvent
    /// (`onElectionComplete` → `sendNewLeaderEvent`); state of the previous term is dropped.
    pub(super) fn on_became_leader(&mut self, now_ns: i64) {
        let now_ms = now_ns / 1_000_000;
        let endpoints = self.ingress_endpoints();
        let me = self.st.member_id;
        let term = self.st.leadership_term_id;
        for s in self.state.sessions.values_mut() {
            s.time_of_last_activity_ms = now_ms;
            let bytes = encode(
                NewLeaderEvent {
                    leadership_term_id: term,
                    cluster_session_id: s.id,
                    leader_member_id: me,
                    ingress_endpoints: endpoints.clone(),
                }
                .to_bytes(),
            );
            self.sessions.egress.push(EgressMessage {
                cluster_session_id: s.id,
                response_stream_id: s.response_stream_id,
                response_channel: s.response_channel.clone(),
                bytes,
            });
        }
    }

    /// An election started: connecting clients retry against the next leader.
    pub(super) fn reset_pending_sessions(&mut self) {
        self.sessions.pending.clear();
        self.sessions.pending_backups.clear();
        self.sessions.awaiting_open.clear();
    }
}
