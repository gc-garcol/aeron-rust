//! Consensus module application state: client sessions, service timers and the session id
//! sequence (`ConsensusModuleAgent` sessions, `TimerService`, Req 24.1, 25.2, 26.5).
//!
//! Every member derives this state from the committed log in the same order, so it is the
//! same on every member; the leader additionally appends the events that change it.

use std::collections::BTreeMap;

use aeron_sbe::cluster::{CloseReason, Message, SessionCloseEvent, SessionOpenEvent, TimerEvent};

/// A client session known to the consensus module (`ClusterSession`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmSession {
    pub id: i64,
    pub correlation_id: i64,
    pub response_stream_id: i32,
    pub response_channel: String,
    pub encoded_principal: Vec<u8>,
    /// Log position after the SessionOpenEvent.
    pub opened_log_position: i64,
    /// Cluster time (ms) of the last keepalive or message (leader only, Req 26.5).
    pub time_of_last_activity_ms: i64,
}

/// Sessions, timers and the next session id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterState {
    pub sessions: BTreeMap<i64, CmSession>,
    /// Service timers: correlation id -> deadline (cluster time, ms).
    pub timers: BTreeMap<i64, i64>,
    pub next_session_id: i64,
}

impl ClusterState {
    pub fn new() -> Self {
        Self {
            next_session_id: 1,
            ..Self::default()
        }
    }

    /// Applies one committed log message ending at `position` (`LogAdapter` on followers;
    /// idempotent for what the leader already applied when appending).
    pub fn apply(&mut self, position: i64, bytes: &[u8]) {
        match Message::decode(bytes) {
            Ok(Message::SessionOpenEvent(e)) => {
                self.next_session_id = self.next_session_id.max(e.cluster_session_id + 1);
                self.sessions
                    .entry(e.cluster_session_id)
                    .or_insert_with(|| CmSession {
                        id: e.cluster_session_id,
                        correlation_id: e.correlation_id,
                        response_stream_id: e.response_stream_id,
                        response_channel: e.response_channel,
                        encoded_principal: e.encoded_principal,
                        opened_log_position: position,
                        time_of_last_activity_ms: e.timestamp,
                    });
            }
            Ok(Message::SessionCloseEvent(e)) => {
                self.sessions.remove(&e.cluster_session_id);
            }
            Ok(Message::TimerEvent(e)) => {
                // `onReplayTimerEvent`: the leader fired it, so it is no longer pending here.
                self.timers.remove(&e.correlation_id);
            }
            Ok(Message::SessionMessageHeader(h)) => {
                if let Some(s) = self.sessions.get_mut(&h.cluster_session_id) {
                    s.time_of_last_activity_ms = s.time_of_last_activity_ms.max(h.timestamp);
                }
            }
            _ => {}
        }
    }

    /// Timers due at `now_ms`, earliest deadline first (ties by correlation id).
    pub fn expired_timers(&self, now_ms: i64) -> Vec<i64> {
        let mut due: Vec<(i64, i64)> = self
            .timers
            .iter()
            .filter(|(_, d)| **d <= now_ms)
            .map(|(c, d)| (*d, *c))
            .collect();
        due.sort_unstable();
        due.into_iter().map(|(_, c)| c).collect()
    }
}

fn encode<F>(f: F) -> Vec<u8>
where
    F: FnOnce(&mut Vec<u8>),
{
    let mut bytes = Vec::with_capacity(128);
    f(&mut bytes);
    bytes
}

pub(crate) fn encode_timer_event(
    leadership_term_id: i64,
    correlation_id: i64,
    now_ms: i64,
) -> Vec<u8> {
    encode(|b| {
        TimerEvent {
            leadership_term_id,
            correlation_id,
            timestamp: now_ms,
        }
        .encode(b)
        .expect("fixed length message encodes");
    })
}

pub(crate) fn encode_session_open_event(
    leadership_term_id: i64,
    s: &CmSession,
    now_ms: i64,
) -> Vec<u8> {
    encode(|b| {
        SessionOpenEvent {
            leadership_term_id,
            correlation_id: s.correlation_id,
            cluster_session_id: s.id,
            timestamp: now_ms,
            response_stream_id: s.response_stream_id,
            response_channel: s.response_channel.clone(),
            encoded_principal: s.encoded_principal.clone(),
        }
        .encode(b)
        .expect("session open event encodes");
    })
}

pub(crate) fn encode_session_close_event(
    leadership_term_id: i64,
    cluster_session_id: i64,
    reason: CloseReason,
    now_ms: i64,
) -> Vec<u8> {
    encode(|b| {
        SessionCloseEvent {
            leadership_term_id,
            cluster_session_id,
            timestamp: now_ms,
            close_reason: reason,
        }
        .encode(b)
        .expect("fixed length message encodes");
    })
}
