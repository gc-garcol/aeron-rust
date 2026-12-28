//! What a running member knows, in the detail a dashboard shows.

use crate::cluster_member::ClusterMember;
use crate::consensus_module::ConsensusModuleCore;
use crate::election::Role;
use crate::recording_log::{CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_SNAPSHOT, ENTRY_TYPE_TERM};

use super::{AeronLogBackend, ClusterNodeConfig};

/// The latest errors, terms and snapshots that are kept.
const MAX_RECORDS: usize = 100;
/// Sessions that are listed; [`NodeStatus::sessions`](super::NodeStatus::sessions) counts all.
const MAX_SESSIONS: usize = 200;

/// Times are milliseconds since 1970 on the member's clock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeDetails {
    /// When the member's agent started.
    pub started_ms: i64,
    /// When this was written; it gets old when the agent hangs.
    pub updated_ms: i64,
    /// Longest duty cycle of the agent since the previous update.
    pub max_cycle_ns: u64,
    pub is_snapshotting: bool,
    pub settings: NodeSettings,
    pub members: Vec<MemberDetails>,
    /// Sessions with the lowest ids, at most 200.
    pub sessions: Vec<SessionDetails>,
    /// Terms in the member's recording log, oldest first.
    pub terms: Vec<TermDetails>,
    /// Valid snapshots in the member's recording log, oldest first.
    pub snapshots: Vec<SnapshotDetails>,
    /// Oldest first.
    pub errors: Vec<ErrorRecord>,
    /// All errors since the start.
    pub error_count: u64,
}

/// How the member is configured.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeSettings {
    pub base_dir: String,
    pub service_count: usize,
    pub log_term_length: usize,
    pub session_timeout_ns: i64,
    pub election_timeout_ns: i64,
    pub leader_heartbeat_timeout_ns: i64,
    pub leader_heartbeat_interval_ns: i64,
    pub startup_canvass_timeout_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberDetails {
    pub id: i32,
    pub ingress_endpoint: String,
    pub consensus_endpoint: String,
    pub log_endpoint: String,
    pub catchup_endpoint: String,
    pub archive_endpoint: String,
    /// Known to the leader only, once the member told it in the leader's term.
    pub progress: Option<MemberProgress>,
}

/// How far a member has the log, as it told the leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberProgress {
    pub log_position: i64,
    /// Bytes the member lacks of the leader's log.
    pub behind: i64,
    pub last_heard_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionDetails {
    pub id: i64,
    pub response_channel: String,
    pub opened_log_position: i64,
    /// Followers learn of messages in the log, not of keepalives.
    pub last_activity_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TermDetails {
    pub leadership_term_id: i64,
    pub base_log_position: i64,
    /// `None` for the current term.
    pub end_log_position: Option<i64>,
    pub started_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotDetails {
    pub leadership_term_id: i64,
    pub log_position: i64,
    pub taken_ms: i64,
}

/// An error, or the same one several times in a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorRecord {
    /// The last time.
    pub time_ms: i64,
    pub count: u64,
    pub message: String,
}

impl ErrorRecord {
    /// Adds an error to `records`, where one that repeats is a single record.
    pub(super) fn add(records: &mut Vec<Self>, now_ms: i64, message: String) {
        match records.last_mut() {
            Some(last) if last.message == message => {
                last.time_ms = now_ms;
                last.count += 1;
            }
            _ => records.push(Self {
                time_ms: now_ms,
                count: 1,
                message,
            }),
        }
        keep_latest(records);
    }
}

impl NodeDetails {
    pub(super) fn new(config: &ClusterNodeConfig, now_ms: i64) -> Self {
        Self {
            started_ms: now_ms,
            updated_ms: now_ms,
            settings: NodeSettings {
                base_dir: config.base_dir.display().to_string(),
                service_count: config.service_count,
                log_term_length: config.log_term_length,
                session_timeout_ns: config.session_timeout_ns,
                election_timeout_ns: config.election.election_timeout_ns,
                leader_heartbeat_timeout_ns: config.election.leader_heartbeat_timeout_ns,
                leader_heartbeat_interval_ns: config.election.leader_heartbeat_interval_ns,
                startup_canvass_timeout_ns: config.election.startup_canvass_timeout_ns,
            },
            ..Self::default()
        }
    }

    pub(super) fn record_error(&mut self, now_ms: i64, message: String) {
        self.error_count += 1;
        ErrorRecord::add(&mut self.errors, now_ms, message);
    }

    pub(super) fn update(
        &mut self,
        core: &ConsensusModuleCore<AeronLogBackend>,
        now_ms: i64,
        max_cycle_ns: u64,
    ) {
        self.updated_ms = now_ms;
        self.max_cycle_ns = max_cycle_ns;
        self.is_snapshotting = core.is_snapshotting();
        let leads = core.role() == Role::Leader && core.election_state().is_none();
        let leader_position = core
            .members()
            .iter()
            .find(|m| m.id == core.member_id())
            .map_or(0, |m| m.log_position);
        self.members = core
            .members()
            .iter()
            .map(|m| {
                let heard = leads && m.leadership_term_id == core.leadership_term_id();
                MemberDetails::new(m, heard.then_some(leader_position))
            })
            .collect();
        self.sessions = core
            .cluster_state()
            .sessions
            .values()
            .take(MAX_SESSIONS)
            .map(|s| SessionDetails {
                id: s.id,
                response_channel: s.response_channel.clone(),
                opened_log_position: s.opened_log_position,
                last_activity_ms: s.time_of_last_activity_ms,
            })
            .collect();
        self.terms.clear();
        self.snapshots.clear();
        for e in core.backend().recording_log().entries() {
            if !e.is_valid {
                continue;
            }
            if e.entry_type == ENTRY_TYPE_TERM {
                self.terms.push(TermDetails {
                    leadership_term_id: e.leadership_term_id,
                    base_log_position: e.term_base_log_position,
                    end_log_position: (e.log_position >= 0).then_some(e.log_position),
                    started_ms: e.timestamp,
                });
            } else if e.entry_type == ENTRY_TYPE_SNAPSHOT
                && e.service_id == CONSENSUS_MODULE_SERVICE_ID
            {
                self.snapshots.push(SnapshotDetails {
                    leadership_term_id: e.leadership_term_id,
                    log_position: e.log_position,
                    taken_ms: e.timestamp,
                });
            }
        }
        self.terms.sort_by_key(|t| t.leadership_term_id);
        self.snapshots.sort_by_key(|s| s.log_position);
        keep_latest(&mut self.terms);
        keep_latest(&mut self.snapshots);
    }
}

impl MemberDetails {
    fn new(m: &ClusterMember, leader_position: Option<i64>) -> Self {
        Self {
            id: m.id,
            ingress_endpoint: m.ingress_endpoint.clone(),
            consensus_endpoint: m.consensus_endpoint.clone(),
            log_endpoint: m.log_endpoint.clone(),
            catchup_endpoint: m.catchup_endpoint.clone(),
            archive_endpoint: m.archive_endpoint.clone(),
            progress: leader_position.map(|p| MemberProgress {
                log_position: m.log_position.max(0),
                behind: (p - m.log_position.max(0)).max(0),
                last_heard_ms: m.time_of_last_append_position_ns / 1_000_000,
            }),
        }
    }
}

fn keep_latest<T>(records: &mut Vec<T>) {
    if records.len() > MAX_RECORDS {
        records.drain(..records.len() - MAX_RECORDS);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_errors_are_one_record() {
        let mut details = NodeDetails::default();
        for (time, message) in [(1, "a"), (2, "a"), (3, "b"), (4, "a")] {
            details.record_error(time, message.into());
        }
        let seen: Vec<(i64, u64, &str)> = details
            .errors
            .iter()
            .map(|e| (e.time_ms, e.count, e.message.as_str()))
            .collect();
        assert_eq!(seen, [(2, 2, "a"), (3, 1, "b"), (4, 1, "a")]);
        assert_eq!(details.error_count, 4);
    }

    #[test]
    fn only_the_latest_errors_are_kept() {
        let mut details = NodeDetails::default();
        for i in 0..150 {
            details.record_error(i, i.to_string());
        }
        assert_eq!(details.errors.len(), MAX_RECORDS);
        assert_eq!(details.errors[0].message, "50");
        assert_eq!(details.error_count, 150);
    }
}
