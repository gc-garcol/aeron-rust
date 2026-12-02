//! Snapshots (Req 24.1, 24.2, 24.4): the cluster control toggle, the consensus module and
//! service snapshot formats (`ConsensusModuleSnapshotTaker` / `ServiceSnapshotTaker` at
//! 1.53.0) and the choice of the snapshot to recover from.
//!
//! A snapshot is stored as an archive recording of SBE fragments framed by SnapshotMarker
//! BEGIN / END: the consensus module writes its state (ConsensusModule, ClusterSession,
//! Timer, PendingMessageTracker), a service writes its ClientSessions followed by its own
//! bytes. Each recording gets a Recording_Log snapshot entry; a snapshot set is the entries of
//! the consensus module (service id -1) and every service at the same log position.

use std::collections::BTreeMap;

use aeron_sbe::cluster::{
    ClientSession as ClientSessionCodec, CloseReason, ClusterSession, ClusterTimeUnit,
    ConsensusModule, Message, PendingMessageTracker, SnapshotMark, SnapshotMarker, Timer,
};

use crate::cluster_state::{ClusterState, CmSession};
use crate::recording_log::{Snapshot, CONSENSUS_MODULE_SERVICE_ID};
use crate::service::ClientSession;

/// `ConsensusModule.Configuration.SNAPSHOT_TYPE_ID`.
pub const CM_SNAPSHOT_TYPE_ID: i64 = 1;
/// `ClusteredServiceContainer.Configuration.SNAPSHOT_TYPE_ID`.
pub const SERVICE_SNAPSHOT_TYPE_ID: i64 = 2;
/// Counter type id of the cluster control toggle (`CONTROL_TOGGLE_TYPE_ID`).
pub const CONTROL_TOGGLE_TYPE_ID: i32 = 203;
/// Service snapshot bytes are written in fragments of at most this length.
pub const SNAPSHOT_FRAGMENT_LENGTH: usize = 4096;
/// `nextServiceSessionId` / `logServiceSessionId` initial values (`Long.MIN_VALUE + 1`,
/// `Long.MIN_VALUE`); this port has no service-originated messages yet.
const INITIAL_NEXT_SERVICE_SESSION_ID: i64 = i64::MIN + 1;
const INITIAL_LOG_SERVICE_SESSION_ID: i64 = i64::MIN;
/// `pendingMessageCapacity` default (`SERVICE_PENDING_MESSAGE_CAPACITY` is unset: 0).
const PENDING_MESSAGE_CAPACITY: i32 = 0;

/// Cluster control toggle states (`ClusterControl.ToggleState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ToggleState {
    #[default]
    Neutral,
    Suspend,
    Resume,
    Snapshot,
    Shutdown,
    Abort,
    StandbySnapshot,
}

impl ToggleState {
    /// Counter value.
    pub fn code(self) -> i64 {
        match self {
            Self::Neutral => 0,
            Self::Suspend => 1,
            Self::Resume => 2,
            Self::Snapshot => 3,
            Self::Shutdown => 4,
            Self::Abort => 5,
            Self::StandbySnapshot => 6,
        }
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Some(match code {
            0 => Self::Neutral,
            1 => Self::Suspend,
            2 => Self::Resume,
            3 => Self::Snapshot,
            4 => Self::Shutdown,
            5 => Self::Abort,
            6 => Self::StandbySnapshot,
            _ => return None,
        })
    }
}

/// A snapshot that cannot be loaded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot is missing its {0} marker")]
    MissingMarker(&'static str),
    #[error("unexpected snapshot type id {0}")]
    WrongType(i64),
    #[error("malformed snapshot fragment: {0}")]
    Malformed(String),
}

fn marker(
    type_id: i64,
    log_position: i64,
    leadership_term_id: i64,
    mark: SnapshotMark,
    app_version: i32,
) -> Vec<u8> {
    SnapshotMarker {
        type_id,
        log_position,
        leadership_term_id,
        index: 0,
        mark,
        time_unit: ClusterTimeUnit::Millis,
        app_version,
    }
    .to_bytes()
    .expect("fixed length message encodes")
}

/// Checks the BEGIN / END markers; returns `(log position, leadership term id)` and the
/// fragments between them.
/// `((log position, leadership term id), body fragments)` of a framed snapshot.
type Unframed<'a> = ((i64, i64), &'a [Vec<u8>]);

fn unframe(fragments: &[Vec<u8>], type_id: i64) -> Result<Unframed<'_>, SnapshotError> {
    let decode_marker = |bytes: Option<&Vec<u8>>, which| match bytes.map(|b| Message::decode(b)) {
        Some(Ok(Message::SnapshotMarker(m))) => Ok(m),
        _ => Err(SnapshotError::MissingMarker(which)),
    };
    let begin = decode_marker(fragments.first(), "BEGIN")?;
    if begin.mark != SnapshotMark::Begin {
        return Err(SnapshotError::MissingMarker("BEGIN"));
    }
    if begin.type_id != type_id {
        return Err(SnapshotError::WrongType(begin.type_id));
    }
    let end = decode_marker(fragments.last().filter(|_| fragments.len() > 1), "END")?;
    if end.mark != SnapshotMark::End || end.type_id != type_id {
        return Err(SnapshotError::MissingMarker("END"));
    }
    Ok((
        (begin.log_position, begin.leadership_term_id),
        &fragments[1..fragments.len() - 1],
    ))
}

/// The consensus module state at a log position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmSnapshot {
    pub log_position: i64,
    pub leadership_term_id: i64,
    pub state: ClusterState,
}

/// Encodes the consensus module snapshot (`ConsensusModuleSnapshotTaker`). Encoded
/// principals are not part of the upstream format and are not stored.
pub fn encode_cm_snapshot(
    state: &ClusterState,
    log_position: i64,
    leadership_term_id: i64,
    service_count: usize,
    app_version: i32,
) -> Vec<Vec<u8>> {
    let mut out = vec![marker(
        CM_SNAPSHOT_TYPE_ID,
        log_position,
        leadership_term_id,
        SnapshotMark::Begin,
        app_version,
    )];
    out.push(
        ConsensusModule {
            next_session_id: state.next_session_id,
            next_service_session_id: INITIAL_NEXT_SERVICE_SESSION_ID,
            log_service_session_id: INITIAL_LOG_SERVICE_SESSION_ID,
            pending_message_capacity: PENDING_MESSAGE_CAPACITY,
        }
        .to_bytes()
        .expect("fixed length message encodes"),
    );
    for s in state.sessions.values() {
        out.push(
            ClusterSession {
                cluster_session_id: s.id,
                correlation_id: s.correlation_id,
                opened_log_position: s.opened_log_position,
                time_of_last_activity: s.time_of_last_activity_ms,
                close_reason: CloseReason::NullVal,
                response_stream_id: s.response_stream_id,
                response_channel: s.response_channel.clone(),
            }
            .to_bytes()
            .expect("cluster session encodes"),
        );
    }
    for (&correlation_id, &deadline) in &state.timers {
        out.push(
            Timer {
                correlation_id,
                deadline,
            }
            .to_bytes()
            .expect("fixed length message encodes"),
        );
    }
    for service_id in 0..service_count as i32 {
        out.push(
            PendingMessageTracker {
                next_service_session_id: INITIAL_NEXT_SERVICE_SESSION_ID,
                log_service_session_id: INITIAL_LOG_SERVICE_SESSION_ID,
                pending_message_capacity: PENDING_MESSAGE_CAPACITY,
                service_id,
            }
            .to_bytes()
            .expect("fixed length message encodes"),
        );
    }
    out.push(marker(
        CM_SNAPSHOT_TYPE_ID,
        log_position,
        leadership_term_id,
        SnapshotMark::End,
        app_version,
    ));
    out
}

/// Decodes a consensus module snapshot (`ConsensusModuleSnapshotLoader`).
pub fn decode_cm_snapshot(fragments: &[Vec<u8>]) -> Result<CmSnapshot, SnapshotError> {
    let ((log_position, leadership_term_id), body) = unframe(fragments, CM_SNAPSHOT_TYPE_ID)?;
    let mut state = ClusterState::new();
    for bytes in body {
        match Message::decode(bytes).map_err(|e| SnapshotError::Malformed(e.to_string()))? {
            Message::ConsensusModule(m) => state.next_session_id = m.next_session_id,
            Message::ClusterSession(s) => {
                state.sessions.insert(
                    s.cluster_session_id,
                    CmSession {
                        id: s.cluster_session_id,
                        correlation_id: s.correlation_id,
                        response_stream_id: s.response_stream_id,
                        response_channel: s.response_channel,
                        encoded_principal: Vec::new(),
                        opened_log_position: s.opened_log_position,
                        time_of_last_activity_ms: s.time_of_last_activity,
                    },
                );
            }
            Message::Timer(t) => {
                state.timers.insert(t.correlation_id, t.deadline);
            }
            Message::PendingMessageTracker(_) | Message::SnapshotMarker(_) => {}
            other => {
                return Err(SnapshotError::Malformed(format!(
                    "unexpected message {other:?}"
                )))
            }
        }
    }
    Ok(CmSnapshot {
        log_position,
        leadership_term_id,
        state,
    })
}

/// A service's snapshot: its sessions and its own bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceSnapshot {
    pub log_position: i64,
    pub leadership_term_id: i64,
    pub sessions: Vec<ClientSession>,
    pub data: Vec<u8>,
}

/// Encodes a service snapshot (`ServiceSnapshotTaker` + the service's own fragments).
pub fn encode_service_snapshot(snapshot: &ServiceSnapshot, app_version: i32) -> Vec<Vec<u8>> {
    let mut out = vec![marker(
        SERVICE_SNAPSHOT_TYPE_ID,
        snapshot.log_position,
        snapshot.leadership_term_id,
        SnapshotMark::Begin,
        app_version,
    )];
    for s in &snapshot.sessions {
        out.push(
            ClientSessionCodec {
                cluster_session_id: s.id,
                response_stream_id: s.response_stream_id,
                response_channel: s.response_channel.clone(),
                encoded_principal: s.encoded_principal.clone(),
            }
            .to_bytes()
            .expect("client session encodes"),
        );
    }
    out.extend(
        snapshot
            .data
            .chunks(SNAPSHOT_FRAGMENT_LENGTH)
            .map(<[u8]>::to_vec),
    );
    out.push(marker(
        SERVICE_SNAPSHOT_TYPE_ID,
        snapshot.log_position,
        snapshot.leadership_term_id,
        SnapshotMark::End,
        app_version,
    ));
    out
}

/// Decodes a service snapshot: the leading ClientSession fragments, then the service's bytes.
pub fn decode_service_snapshot(fragments: &[Vec<u8>]) -> Result<ServiceSnapshot, SnapshotError> {
    let ((log_position, leadership_term_id), body) = unframe(fragments, SERVICE_SNAPSHOT_TYPE_ID)?;
    let mut sessions = Vec::new();
    let mut data = Vec::new();
    let mut in_sessions = true;
    for bytes in body {
        if in_sessions {
            if let Ok(Message::ClientSession(s)) = Message::decode(bytes) {
                sessions.push(ClientSession {
                    id: s.cluster_session_id,
                    response_stream_id: s.response_stream_id,
                    response_channel: s.response_channel,
                    encoded_principal: s.encoded_principal,
                });
                continue;
            }
            in_sessions = false;
        }
        data.extend_from_slice(bytes);
    }
    Ok(ServiceSnapshot {
        log_position,
        leadership_term_id,
        sessions,
        data,
    })
}

/// The latest complete snapshot set in `entries` (Recording_Log order): the entries of the
/// consensus module and services `0..service_count` at the same log position and term,
/// ordered by service id (the consensus module first). Sets are tried newest first; `valid`
/// rejects a set (e.g. a recording that cannot be read), falling back to an older one.
pub fn latest_snapshot_set(
    entries: &[Snapshot],
    service_count: usize,
    mut valid: impl FnMut(&[Snapshot]) -> bool,
) -> Option<Vec<Snapshot>> {
    let mut sets: BTreeMap<(i64, i64), BTreeMap<i32, Snapshot>> = BTreeMap::new();
    for e in entries {
        sets.entry((e.log_position, e.leadership_term_id))
            .or_default()
            .insert(e.service_id, *e);
    }
    sets.into_values().rev().find_map(|set| {
        let wanted = std::iter::once(CONSENSUS_MODULE_SERVICE_ID).chain(0..service_count as i32);
        let chosen: Option<Vec<Snapshot>> = wanted.map(|id| set.get(&id).copied()).collect();
        chosen.filter(|c| valid(c))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> ClusterState {
        let mut s = ClusterState::new();
        s.next_session_id = 7;
        s.sessions.insert(
            3,
            CmSession {
                id: 3,
                correlation_id: 11,
                response_stream_id: 102,
                response_channel: "aeron:udp?endpoint=localhost:9020".into(),
                encoded_principal: Vec::new(),
                opened_log_position: 320,
                time_of_last_activity_ms: 99,
            },
        );
        s.timers.insert(5, 1000);
        s.timers.insert(6, 900);
        s
    }

    #[test]
    fn cm_snapshot_round_trip() {
        let fragments = encode_cm_snapshot(&state(), 4096, 2, 2, 0);
        // BEGIN, ConsensusModule, 1 session, 2 timers, 2 trackers, END.
        assert_eq!(fragments.len(), 8);
        let decoded = decode_cm_snapshot(&fragments).unwrap();
        assert_eq!(decoded.log_position, 4096);
        assert_eq!(decoded.leadership_term_id, 2);
        assert_eq!(decoded.state, state());
    }

    #[test]
    fn service_snapshot_round_trip() {
        let snapshot = ServiceSnapshot {
            log_position: 640,
            leadership_term_id: 1,
            sessions: vec![ClientSession {
                id: 4,
                response_stream_id: 102,
                response_channel: "aeron:ipc".into(),
                encoded_principal: b"me".to_vec(),
            }],
            data: (0..10_000).map(|i| (i % 251) as u8).collect(),
        };
        let fragments = encode_service_snapshot(&snapshot, 0);
        assert_eq!(fragments.len(), 1 + 1 + 3 + 1);
        assert_eq!(decode_service_snapshot(&fragments).unwrap(), snapshot);
    }

    #[test]
    fn truncated_snapshots_are_rejected() {
        let mut fragments = encode_cm_snapshot(&state(), 64, 0, 0, 0);
        fragments.pop();
        assert_eq!(
            decode_cm_snapshot(&fragments),
            Err(SnapshotError::MissingMarker("END"))
        );
        let service = encode_service_snapshot(
            &ServiceSnapshot {
                log_position: 64,
                leadership_term_id: 0,
                sessions: Vec::new(),
                data: Vec::new(),
            },
            0,
        );
        assert_eq!(
            decode_cm_snapshot(&service),
            Err(SnapshotError::WrongType(SERVICE_SNAPSHOT_TYPE_ID))
        );
    }

    #[test]
    fn latest_complete_set_is_chosen() {
        let e = |recording_id, log_position, service_id| Snapshot {
            recording_id,
            leadership_term_id: 0,
            term_base_log_position: 0,
            log_position,
            timestamp: 0,
            service_id,
        };
        let entries = [
            e(1, 100, 0),
            e(2, 100, -1),
            e(3, 200, 0),
            e(4, 200, -1),
            // Incomplete newest set: the service entry is missing.
            e(5, 300, -1),
        ];
        let set = latest_snapshot_set(&entries, 1, |_| true).unwrap();
        assert_eq!(
            set.iter().map(|s| s.recording_id).collect::<Vec<_>>(),
            [4, 3]
        );
        let set = latest_snapshot_set(&entries, 1, |s| s[0].recording_id != 4).unwrap();
        assert_eq!(set[0].recording_id, 2);
        assert!(latest_snapshot_set(&entries, 2, |_| true).is_none());
    }

    #[test]
    fn toggle_codes_round_trip() {
        for code in 0..7 {
            assert_eq!(ToggleState::from_code(code).unwrap().code(), code);
        }
        assert_eq!(ToggleState::from_code(7), None);
    }
}
