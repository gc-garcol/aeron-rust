//! The last 15 minutes of a member, and its status as JSON.

use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

use aeron_cluster::election::Role;
use aeron_cluster::node::{NodeDetails, NodeStatus};

use crate::json::{array, Object};

/// Time between samples, and how many are kept: 15 minutes.
const SAMPLE_MS: i64 = 1_000;
const MAX_SAMPLES: usize = 900;
const MAX_EVENTS: usize = 500;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

struct Sample {
    seq: u64,
    time: i64,
    commit: i64,
    append: i64,
    sessions: usize,
    max_cycle_us: u64,
    /// Bytes each member lacks, when this member leads.
    behind: Option<Vec<(i32, i64)>>,
}

struct Event {
    seq: u64,
    time: i64,
    /// `role`, `term`, `snapshot` or `error`.
    kind: &'static str,
    /// The role of a `role` event.
    state: Option<&'static str>,
    text: String,
}

/// What the previous look at the member saw.
#[derive(Default)]
struct Seen {
    state: Option<&'static str>,
    term: i64,
    snapshot: Option<i64>,
    /// Errors as counted and their last message.
    errors: (u64, String),
}

pub struct History {
    /// Tells a restarted member from the one before.
    instance: i64,
    seq: u64,
    samples: VecDeque<Sample>,
    events: VecDeque<Event>,
    seen: Seen,
    max_cycle_ns: u64,
}

fn state_of(s: &NodeStatus) -> &'static str {
    match s.role {
        Some(Role::Leader) if s.election_state.is_none() => "Leader",
        Some(Role::Follower) if s.election_state.is_none() => "Follower",
        _ => "Election",
    }
}

impl History {
    pub fn new(instance: i64) -> Self {
        Self {
            instance,
            seq: 0,
            samples: VecDeque::new(),
            events: VecDeque::new(),
            seen: Seen::default(),
            max_cycle_ns: 0,
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn event(&mut self, time: i64, kind: &'static str, state: Option<&'static str>, text: String) {
        let seq = self.next_seq();
        self.events.push_back(Event {
            seq,
            time,
            kind,
            state,
            text,
        });
        if self.events.len() > MAX_EVENTS {
            self.events.pop_front();
        }
    }

    pub fn observe(&mut self, now: i64, s: &NodeStatus, d: &NodeDetails) {
        let state = state_of(s);
        if self.seen.state != Some(state) {
            let text = match (state, s.leader_member_id) {
                ("Leader", _) => format!("Leads term {}", s.leadership_term_id),
                ("Follower", Some(leader)) => {
                    format!("Follows member {leader} in term {}", s.leadership_term_id)
                }
                ("Follower", None) => "Follows no leader".into(),
                _ => "Election started".into(),
            };
            self.event(now, "role", Some(state), text);
        } else if state != "Election" && self.seen.term != s.leadership_term_id {
            let text = format!("Moved to term {}", s.leadership_term_id);
            self.event(now, "term", None, text);
        }
        self.seen.state = Some(state);
        self.seen.term = s.leadership_term_id;

        // Snapshots of an earlier run are no news.
        let snapshot = d.snapshots.last();
        let position = snapshot.map(|s| s.log_position);
        if let Some(taken) =
            snapshot.filter(|t| t.taken_ms >= d.started_ms && self.seen.snapshot != position)
        {
            let text = format!("Snapshot at position {}", taken.log_position);
            self.event(now, "snapshot", None, text);
        }
        self.seen.snapshot = position;

        if d.error_count != self.seen.errors.0 {
            let new = (d.error_count - self.seen.errors.0).min(d.errors.len() as u64) as usize;
            // Repeats of the last one are only counted.
            for e in &d.errors[d.errors.len() - new..] {
                if e.message != self.seen.errors.1 {
                    self.event(e.time_ms, "error", None, e.message.clone());
                    self.seen.errors.1.clone_from(&e.message);
                }
            }
            self.seen.errors.0 = d.error_count;
        }

        self.max_cycle_ns = self.max_cycle_ns.max(d.max_cycle_ns);
        if self
            .samples
            .back()
            .is_none_or(|last| now - last.time >= SAMPLE_MS)
        {
            let behind: Vec<(i32, i64)> = d
                .members
                .iter()
                .filter_map(|m| m.progress.map(|p| (m.id, p.behind)))
                .collect();
            let sample = Sample {
                seq: self.next_seq(),
                time: now,
                commit: s.commit_position,
                append: s.append_position,
                sessions: s.sessions,
                max_cycle_us: std::mem::take(&mut self.max_cycle_ns) / 1_000,
                behind: (!behind.is_empty()).then_some(behind),
            };
            self.samples.push_back(sample);
            if self.samples.len() > MAX_SAMPLES {
                self.samples.pop_front();
            }
        }
    }

    /// The member as JSON, with the samples and events after `since` if the reader knows this
    /// `instance`, else with all there are.
    pub fn json(
        &self,
        member_id: i32,
        now: i64,
        s: &NodeStatus,
        d: &NodeDetails,
        known: Option<(i64, u64)>,
    ) -> String {
        let since = known
            .filter(|(instance, _)| *instance == self.instance)
            .map_or(0, |(_, since)| since);
        let c = &d.settings;
        let settings = Object::new()
            .string("baseDir", &c.base_dir)
            .number("services", c.service_count as u64)
            .number("logTermLength", c.log_term_length as u64)
            .number("sessionTimeoutMs", c.session_timeout_ns / 1_000_000)
            .number("electionTimeoutMs", c.election_timeout_ns / 1_000_000)
            .number(
                "heartbeatTimeoutMs",
                c.leader_heartbeat_timeout_ns / 1_000_000,
            )
            .number(
                "heartbeatIntervalMs",
                c.leader_heartbeat_interval_ns / 1_000_000,
            )
            .number("canvassTimeoutMs", c.startup_canvass_timeout_ns / 1_000_000)
            .end();
        let members = d.members.iter().map(|m| {
            Object::new()
                .number("id", m.id)
                .string("ingress", &m.ingress_endpoint)
                .string("consensus", &m.consensus_endpoint)
                .string("log", &m.log_endpoint)
                .string("catchup", &m.catchup_endpoint)
                .string("archive", &m.archive_endpoint)
                .optional("position", m.progress.map(|p| p.log_position))
                .optional("behind", m.progress.map(|p| p.behind))
                .optional("heard", m.progress.map(|p| p.last_heard_ms))
                .end()
        });
        let sessions = d.sessions.iter().map(|s| {
            Object::new()
                .number("id", s.id)
                .string("channel", &s.response_channel)
                .number("opened", s.opened_log_position)
                .number("active", s.last_activity_ms)
                .end()
        });
        let terms = d.terms.iter().map(|t| {
            Object::new()
                .number("term", t.leadership_term_id)
                .number("from", t.base_log_position)
                .optional("to", t.end_log_position)
                .number("time", t.started_ms)
                .end()
        });
        let snapshots = d.snapshots.iter().map(|s| {
            Object::new()
                .number("term", s.leadership_term_id)
                .number("position", s.log_position)
                .number("time", s.taken_ms)
                .end()
        });
        let errors = d.errors.iter().map(|e| {
            Object::new()
                .number("time", e.time_ms)
                .number("count", e.count)
                .string("message", &e.message)
                .end()
        });
        let samples = self.samples.iter().filter(|p| p.seq > since).map(|p| {
            let behind = p.behind.as_ref().map_or("null".into(), |b| {
                array(b.iter().map(|(id, bytes)| format!("[{id},{bytes}]")))
            });
            format!(
                "[{},{},{},{},{},{behind}]",
                p.time, p.commit, p.append, p.sessions, p.max_cycle_us
            )
        });
        let events = self.events.iter().filter(|e| e.seq > since).map(|e| {
            let event = Object::new()
                .number("seq", e.seq)
                .number("time", e.time)
                .string("kind", e.kind)
                .string("text", &e.text);
            match e.state {
                Some(state) => event.string("state", state).end(),
                None => event.end(),
            }
        });
        Object::new()
            .number("instance", self.instance)
            .number("seq", self.seq)
            .number("now", now)
            .number("member", member_id)
            .string("state", state_of(s))
            .variant("election", s.election_state)
            .number("term", s.leadership_term_id)
            .optional("leader", s.leader_member_id)
            .number("commit", s.commit_position)
            .number("append", s.append_position)
            .number("sessionCount", s.sessions as u64)
            .number("started", d.started_ms)
            .number("updated", d.updated_ms)
            .number("maxCycleUs", d.max_cycle_ns / 1_000)
            .boolean("snapshotting", d.is_snapshotting)
            .number("errorCount", d.error_count)
            .raw("settings", &settings)
            .array("members", members)
            .array("sessions", sessions)
            .array("terms", terms)
            .array("snapshots", snapshots)
            .array("errors", errors)
            .array("samples", samples)
            .array("events", events)
            .end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_cluster::node::{MemberDetails, MemberProgress, SnapshotDetails};

    fn leader(term: i64) -> NodeStatus {
        NodeStatus {
            role: Some(Role::Leader),
            leader_member_id: Some(0),
            leadership_term_id: term,
            ..NodeStatus::default()
        }
    }

    fn texts(h: &History) -> Vec<&str> {
        h.events.iter().map(|e| e.text.as_str()).collect()
    }

    #[test]
    fn changes_become_events_once() {
        let mut h = History::new(1);
        let mut d = NodeDetails {
            started_ms: 100,
            snapshots: vec![SnapshotDetails {
                leadership_term_id: 0,
                log_position: 64,
                taken_ms: 50,
            }],
            ..NodeDetails::default()
        };
        h.observe(100, &NodeStatus::default(), &d);
        h.observe(200, &leader(2), &d);
        h.observe(300, &leader(2), &d);
        h.observe(400, &leader(3), &d);
        d.snapshots.push(SnapshotDetails {
            leadership_term_id: 3,
            log_position: 128,
            taken_ms: 450,
        });
        h.observe(500, &leader(3), &d);
        h.observe(600, &leader(3), &d);
        assert_eq!(
            texts(&h),
            [
                "Election started",
                "Leads term 2",
                "Moved to term 3",
                "Snapshot at position 128"
            ]
        );
    }

    #[test]
    fn a_repeated_error_is_one_event() {
        use aeron_cluster::node::ErrorRecord;
        let mut h = History::new(1);
        let error = |time_ms, count, message: &str| ErrorRecord {
            time_ms,
            count,
            message: message.into(),
        };
        let mut d = NodeDetails::default();
        h.observe(0, &leader(0), &d);
        d.errors = vec![error(10, 1, "a")];
        d.error_count = 1;
        h.observe(20, &leader(0), &d);
        d.errors = vec![error(30, 5, "a")];
        d.error_count = 5;
        h.observe(40, &leader(0), &d);
        d.errors.push(error(50, 1, "b"));
        d.error_count = 6;
        h.observe(60, &leader(0), &d);
        assert_eq!(texts(&h), ["Leads term 0", "a", "b"]);
    }

    #[test]
    fn samples_are_a_second_apart_and_limited() {
        let mut h = History::new(1);
        let d = NodeDetails {
            members: vec![MemberDetails {
                id: 1,
                ingress_endpoint: String::new(),
                consensus_endpoint: String::new(),
                log_endpoint: String::new(),
                catchup_endpoint: String::new(),
                archive_endpoint: String::new(),
                progress: Some(MemberProgress {
                    log_position: 32,
                    behind: 96,
                    last_heard_ms: 0,
                }),
            }],
            ..NodeDetails::default()
        };
        for i in 0..4 * (MAX_SAMPLES as i64 + 10) {
            h.observe(i * 250, &leader(0), &d);
        }
        assert_eq!(h.samples.len(), MAX_SAMPLES);
        assert_eq!(h.samples[0].time, 10_000);
        assert_eq!(h.samples[0].behind, Some(vec![(1, 96)]));
    }

    #[test]
    fn a_reader_gets_only_what_is_new_to_it() {
        let mut h = History::new(7);
        let d = NodeDetails::default();
        h.observe(0, &leader(0), &d);
        h.observe(1_000, &leader(0), &d);
        let json = |known| h.json(0, 1_000, &leader(0), &d, known);
        assert!(json(None).contains("\"samples\":[[0,0,0,0,0,null],[1000,0,0,0,0,null]]"));
        assert!(json(None).contains("Leads term 0"));
        let new = json(Some((7, h.seq - 1)));
        assert!(new.contains("\"samples\":[[1000,"), "{new}");
        assert!(new.contains("\"events\":[]"), "{new}");
        assert!(json(Some((7, h.seq))).contains("\"samples\":[]"));
        // Another run of the member: everything is new.
        assert_eq!(json(Some((6, h.seq))), json(None));
    }
}
