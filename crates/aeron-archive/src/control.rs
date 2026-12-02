//! Control sessions (`io.aeron.archive.ControlSession` at 1.53.0), Req 20.1, 20.5.
//!
//! Lifecycle: `Init` (response publication added) -> `Connecting` (waiting for it to
//! connect) -> `Connected` (authenticator decides) -> optionally `Challenged` -> `Active`
//! (OK sent with the control session id, requests served) or `Rejected` -> `Done`.
//! Responses are queued and sent in order; a session whose response publication stays
//! disconnected or back-pressured beyond the connect timeout is aborted.

use std::collections::VecDeque;

use aeron_client::{Aeron, ExclusivePublication, OfferResult};
use aeron_sbe::archive::{
    Challenge, ControlResponse, ControlResponseCode, Ping, RecordingSignal, RecordingSignalEvent,
};

use crate::context::{
    Authenticator, SessionProxy, PROTOCOL_MAJOR_VERSION, PROTOCOL_SEMANTIC_VERSION,
};

/// Interval between resends of connect/challenge/reject responses.
const RESEND_INTERVAL_MS: i64 = 200;
/// Relevant id sent with an authentication rejection (`ArchiveException.AUTHENTICATION_REJECTED`).
pub const AUTHENTICATION_REJECTED: i64 = 10;
/// Relevant id for a generic error (`ArchiveException.GENERIC`).
pub const GENERIC_ERROR: i64 = 0;
/// `ArchiveException.ACTIVE_LISTING`.
pub const ACTIVE_LISTING: i64 = 1;
/// `ArchiveException.ACTIVE_RECORDING`.
pub const ACTIVE_RECORDING: i64 = 2;
/// `ArchiveException.ACTIVE_SUBSCRIPTION`.
pub const ACTIVE_SUBSCRIPTION: i64 = 3;
/// `ArchiveException.UNKNOWN_SUBSCRIPTION`.
pub const UNKNOWN_SUBSCRIPTION: i64 = 4;
/// `ArchiveException.UNKNOWN_RECORDING`.
pub const UNKNOWN_RECORDING: i64 = 5;
/// `ArchiveException.UNKNOWN_REPLAY`.
pub const UNKNOWN_REPLAY: i64 = 6;
/// `ArchiveException.MAX_REPLAYS`.
pub const MAX_REPLAYS: i64 = 7;
/// `ArchiveException.MAX_RECORDINGS`.
pub const MAX_RECORDINGS: i64 = 8;
/// `ArchiveException.INVALID_EXTENSION`.
pub const INVALID_EXTENSION: i64 = 9;
/// `ArchiveException.UNKNOWN_REPLICATION`.
pub const UNKNOWN_REPLICATION: i64 = 12;
/// `ArchiveException.REPLICATION_CONNECTION_FAILURE`.
pub const REPLICATION_CONNECTION_FAILURE: i64 = 14;
/// `ArchiveException.EMPTY_RECORDING`.
pub const EMPTY_RECORDING: i64 = 15;
/// `ArchiveException.INVALID_POSITION`.
pub const INVALID_POSITION: i64 = 16;

/// Session state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Init,
    Connecting,
    Connected,
    Challenged,
    Authenticated,
    Active,
    Rejected,
    Done,
}

/// What an authenticator decided during a callback.
#[derive(Debug, Default)]
struct AuthDecision {
    challenge: Option<Vec<u8>>,
    authenticated: bool,
    rejected: bool,
}

struct Proxy<'a> {
    session_id: i64,
    decision: &'a mut AuthDecision,
}

impl SessionProxy for Proxy<'_> {
    fn session_id(&self) -> i64 {
        self.session_id
    }

    fn challenge(&mut self, encoded_challenge: &[u8]) -> bool {
        self.decision.challenge = Some(encoded_challenge.to_vec());
        true
    }

    fn authenticate(&mut self, _encoded_principal: &[u8]) -> bool {
        self.decision.authenticated = true;
        true
    }

    fn reject(&mut self) {
        self.decision.rejected = true;
    }
}

/// A connected archive client.
pub struct ControlSession {
    pub id: i64,
    connect_correlation_id: i64,
    state: State,
    response_channel: String,
    response_stream_id: i32,
    publication: Option<ExclusivePublication>,
    invalid_version_message: Option<String>,
    activity_deadline_ms: Option<i64>,
    resend_deadline_ms: i64,
    liveness_deadline_ms: i64,
    connect_timeout_ms: i64,
    liveness_interval_ms: i64,
    pending_challenge: Option<Vec<u8>>,
    queue: VecDeque<Vec<u8>>,
    scratch: Vec<u8>,
    abort_reason: Option<String>,
}

impl std::fmt::Debug for ControlSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlSession")
            .field("id", &self.id)
            .field("state", &self.state)
            .field("response_channel", &self.response_channel)
            .finish_non_exhaustive()
    }
}

impl ControlSession {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: i64,
        connect_correlation_id: i64,
        response_channel: String,
        response_stream_id: i32,
        client_version: i32,
        connect_timeout_ms: i64,
        liveness_interval_ms: i64,
        now_ms: i64,
    ) -> Self {
        let invalid_version_message = if client_version >> 16 != PROTOCOL_MAJOR_VERSION {
            Some(format!(
                "invalid client version {}.{}.{}, archive is {}.{}.{}",
                client_version >> 16,
                (client_version >> 8) & 0xFF,
                client_version & 0xFF,
                PROTOCOL_SEMANTIC_VERSION >> 16,
                (PROTOCOL_SEMANTIC_VERSION >> 8) & 0xFF,
                PROTOCOL_SEMANTIC_VERSION & 0xFF
            ))
        } else {
            None
        };
        Self {
            id,
            connect_correlation_id,
            state: State::Init,
            response_channel,
            response_stream_id,
            publication: None,
            invalid_version_message,
            activity_deadline_ms: Some(now_ms + connect_timeout_ms),
            resend_deadline_ms: 0,
            liveness_deadline_ms: now_ms + liveness_interval_ms,
            connect_timeout_ms,
            liveness_interval_ms,
            pending_challenge: None,
            queue: VecDeque::new(),
            scratch: Vec::with_capacity(256),
            abort_reason: None,
        }
    }

    pub fn state(&self) -> State {
        self.state
    }

    pub fn is_done(&self) -> bool {
        self.state == State::Done
    }

    pub fn is_active(&self) -> bool {
        self.state == State::Active
    }

    pub fn abort_reason(&self) -> Option<&str> {
        self.abort_reason.as_deref()
    }

    /// Ends the session.
    pub fn abort(&mut self, reason: &str) {
        if self.state != State::Done {
            self.abort_reason = Some(reason.to_string());
            self.state = State::Done;
        }
    }

    /// Queues an encoded message for the response publication.
    pub fn queue(&mut self, bytes: Vec<u8>) {
        self.queue.push_back(bytes);
    }

    fn encode<M>(&mut self, encode: impl FnOnce(&mut Vec<u8>) -> M) -> Vec<u8> {
        self.scratch.clear();
        encode(&mut self.scratch);
        self.scratch.clone()
    }

    /// Queues a control response.
    pub fn send_response(
        &mut self,
        correlation_id: i64,
        relevant_id: i64,
        code: ControlResponseCode,
        error_message: &str,
    ) {
        let message = ControlResponse {
            control_session_id: self.id,
            correlation_id,
            relevant_id,
            code,
            version: PROTOCOL_SEMANTIC_VERSION,
            error_message: error_message.to_string(),
        };
        let bytes = self.encode(|out| message.encode(out));
        self.queue(bytes);
    }

    pub fn send_ok(&mut self, correlation_id: i64, relevant_id: i64) {
        self.send_response(correlation_id, relevant_id, ControlResponseCode::Ok, "");
    }

    pub fn send_error(&mut self, correlation_id: i64, relevant_id: i64, message: &str) {
        self.send_response(
            correlation_id,
            relevant_id,
            ControlResponseCode::Error,
            message,
        );
    }

    pub fn send_recording_unknown(&mut self, correlation_id: i64, recording_id: i64) {
        self.send_response(
            correlation_id,
            recording_id,
            ControlResponseCode::RecordingUnknown,
            "",
        );
    }

    /// Queues a recording signal (Req 17.1, 17.3).
    pub fn send_signal(
        &mut self,
        correlation_id: i64,
        recording_id: i64,
        subscription_id: i64,
        position: i64,
        signal: RecordingSignal,
    ) {
        let message = RecordingSignalEvent {
            control_session_id: self.id,
            correlation_id,
            recording_id,
            subscription_id,
            position,
            signal,
        };
        let bytes = self.encode(|out| message.encode(out));
        self.queue(bytes);
    }

    /// Number of queued, unsent messages.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    fn offer(&mut self, bytes: &[u8]) -> bool {
        matches!(
            self.publication.as_mut().map(|p| p.offer(bytes)),
            Some(Ok(OfferResult::Position(_)))
        )
    }

    fn update_activity_deadline(&mut self, now_ms: i64) {
        if self.activity_deadline_ms.is_none() {
            self.activity_deadline_ms = Some(now_ms + self.connect_timeout_ms);
        }
    }

    /// One duty cycle (`ControlSession.doWork`).
    pub fn do_work(
        &mut self,
        aeron: &Aeron,
        authenticator: &mut dyn Authenticator,
        now_ms: i64,
    ) -> usize {
        if self
            .activity_deadline_ms
            .is_some_and(|deadline| now_ms > deadline)
        {
            let reason = if self.state == State::Active {
                format!(
                    "failed to send response for more than connectTimeoutMs={}",
                    self.connect_timeout_ms
                )
            } else {
                format!(
                    "failed to establish initial connection: state={:?}",
                    self.state
                )
            };
            self.abort(&reason);
            return 1;
        }
        match self.state {
            State::Init => {
                match aeron
                    .add_exclusive_publication(&self.response_channel, self.response_stream_id)
                {
                    Ok(publication) => {
                        self.publication = Some(publication);
                        self.state = State::Connecting;
                        self.activity_deadline_ms = Some(now_ms + self.connect_timeout_ms);
                    }
                    Err(e) => self.abort(&format!("failed to add response publication: {e}")),
                }
                1
            }
            State::Connecting => {
                if self.publication.as_ref().is_some_and(|p| p.is_connected()) {
                    self.state = State::Connected;
                    return 1;
                }
                0
            }
            State::Connected => {
                if now_ms > self.resend_deadline_ms {
                    self.resend_deadline_ms = now_ms + RESEND_INTERVAL_MS;
                    if let Some(message) = self.invalid_version_message.clone() {
                        let response = ControlResponse {
                            control_session_id: self.id,
                            correlation_id: self.connect_correlation_id,
                            relevant_id: self.id,
                            code: ControlResponseCode::Error,
                            version: PROTOCOL_SEMANTIC_VERSION,
                            error_message: message,
                        };
                        let bytes = self.encode(|out| response.encode(out));
                        if self.offer(&bytes) {
                            self.abort("invalid client version");
                        }
                    } else {
                        let mut decision = AuthDecision::default();
                        authenticator.on_connected_session(
                            &mut Proxy {
                                session_id: self.id,
                                decision: &mut decision,
                            },
                            now_ms,
                        );
                        self.apply(decision, now_ms);
                    }
                    return 1;
                }
                0
            }
            State::Challenged => {
                if let Some(challenge) = self.pending_challenge.clone() {
                    let message = Challenge {
                        control_session_id: self.id,
                        correlation_id: self.connect_correlation_id,
                        version: PROTOCOL_SEMANTIC_VERSION,
                        encoded_challenge: challenge,
                    };
                    let bytes = self.encode(|out| message.encode(out));
                    if self.offer(&bytes) {
                        self.pending_challenge = None;
                    }
                }
                let mut decision = AuthDecision::default();
                authenticator.on_challenged_session(
                    &mut Proxy {
                        session_id: self.id,
                        decision: &mut decision,
                    },
                    now_ms,
                );
                self.apply(decision, now_ms);
                1
            }
            State::Authenticated => {
                if now_ms > self.resend_deadline_ms {
                    self.resend_deadline_ms = now_ms + RESEND_INTERVAL_MS;
                    let response = ControlResponse {
                        control_session_id: self.id,
                        correlation_id: self.connect_correlation_id,
                        relevant_id: self.id,
                        code: ControlResponseCode::Ok,
                        version: PROTOCOL_SEMANTIC_VERSION,
                        error_message: String::new(),
                    };
                    let bytes = self.encode(|out| response.encode(out));
                    if self.offer(&bytes) {
                        self.activity_deadline_ms = None;
                        self.state = State::Active;
                    }
                    return 1;
                }
                0
            }
            State::Active => self.send_responses(now_ms),
            State::Rejected => {
                if now_ms > self.resend_deadline_ms {
                    self.resend_deadline_ms = now_ms + RESEND_INTERVAL_MS;
                    let response = ControlResponse {
                        control_session_id: self.id,
                        correlation_id: self.connect_correlation_id,
                        relevant_id: AUTHENTICATION_REJECTED,
                        code: ControlResponseCode::Error,
                        version: PROTOCOL_SEMANTIC_VERSION,
                        error_message: "authentication rejected".into(),
                    };
                    let bytes = self.encode(|out| response.encode(out));
                    if self.offer(&bytes) {
                        self.abort("authentication rejected");
                    }
                    return 1;
                }
                0
            }
            State::Done => 0,
        }
    }

    fn apply(&mut self, decision: AuthDecision, now_ms: i64) {
        if decision.rejected {
            self.state = State::Rejected;
            self.resend_deadline_ms = 0;
            self.activity_deadline_ms = Some(now_ms + self.connect_timeout_ms);
        } else if decision.authenticated {
            self.state = State::Authenticated;
            self.resend_deadline_ms = 0;
            self.activity_deadline_ms = Some(now_ms + self.connect_timeout_ms);
        } else if let Some(challenge) = decision.challenge {
            self.pending_challenge = Some(challenge);
            self.state = State::Challenged;
            self.activity_deadline_ms = Some(now_ms + self.connect_timeout_ms);
        }
    }

    fn send_responses(&mut self, now_ms: i64) -> usize {
        let connected = self.publication.as_ref().is_some_and(|p| p.is_connected());
        if !connected {
            self.abort("response publication not connected");
            return 1;
        }
        let mut work = 0;
        while let Some(front) = self.queue.pop_front() {
            if self.offer(&front) {
                self.activity_deadline_ms = None;
                work += 1;
            } else {
                self.queue.push_front(front);
                self.update_activity_deadline(now_ms);
                break;
            }
        }
        if self.queue.is_empty() && now_ms - self.liveness_deadline_ms >= 0 {
            self.liveness_deadline_ms = now_ms + self.liveness_interval_ms;
            let ping = Ping {
                control_session_id: self.id,
            };
            let bytes = self.encode(|out| ping.encode(out));
            if !self.offer(&bytes) {
                self.update_activity_deadline(now_ms);
            }
            work += 1;
        }
        work
    }

    /// Handles a challenge response: the authenticator decides on the next duty cycle.
    pub fn on_challenge_response(
        &mut self,
        authenticator: &mut dyn Authenticator,
        encoded_credentials: &[u8],
        now_ms: i64,
    ) {
        if self.state == State::Challenged {
            authenticator.on_challenge_response(self.id, encoded_credentials, now_ms);
        }
    }

    /// Closes the response publication.
    pub fn close(&mut self) {
        if let Some(p) = self.publication.take() {
            p.close();
        }
    }
}
