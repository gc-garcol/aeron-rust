//! The RFQ clustered service (port of `AppClusteredService`): decodes session messages, runs the
//! [`RfqEngine`] and turns its [`Effect`]s into egress and timer requests.
//!
//! The service never looks at the member's role (Req 3.7): on followers the cluster drops
//! egress, so every member runs the same code on the same log and ends in the same state.

use aeron_cluster::election::Role;
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_sbe::cluster::CloseReason;

use crate::domain::{Command, Effect, RfqEngine};
use crate::protocol::Message;
use crate::snapshot;

/// The RFQ business logic hosted by a cluster member.
#[derive(Debug, Default)]
pub struct RfqService {
    member_id: i32,
    engine: RfqEngine,
    diagnostics: u64,
}

impl RfqService {
    pub fn new(member_id: i32) -> Self {
        Self {
            member_id,
            ..Self::default()
        }
    }

    /// The replicated state.
    pub fn engine(&self) -> &RfqEngine {
        &self.engine
    }

    /// Number of diagnostics reported so far (ignored input, unknown timers).
    pub fn diagnostics(&self) -> u64 {
        self.diagnostics
    }

    fn diagnostic(&mut self, text: &str) {
        self.diagnostics += 1;
        eprintln!("[rfq member {}] {text}", self.member_id);
    }

    /// Applies engine effects in order: replies to `sender` only, broadcasts to every session in
    /// ascending id order, timers to the consensus module (Req 3.3-3.6).
    fn apply(&mut self, cluster: &mut dyn Cluster, sender: Option<i64>, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Reply(m) => {
                    if let Some(session) = sender {
                        self.send(cluster, &[session], &m);
                    }
                }
                Effect::Broadcast(m) => {
                    let sessions: Vec<i64> =
                        cluster.client_sessions().iter().map(|s| s.id).collect();
                    self.send(cluster, &sessions, &m);
                }
                Effect::ScheduleTimer {
                    correlation_id,
                    deadline_ms,
                } => {
                    cluster.schedule_timer(correlation_id, deadline_ms);
                }
                Effect::CancelTimer { correlation_id } => {
                    cluster.cancel_timer(correlation_id);
                }
                Effect::Diagnostic(text) => self.diagnostic(&text),
            }
        }
    }

    fn send(&mut self, cluster: &mut dyn Cluster, sessions: &[i64], m: &Message) {
        match m.to_bytes() {
            Ok(bytes) => {
                for &session in sessions {
                    // Egress is best effort, as upstream: the log is the source of truth.
                    cluster.offer(session, &bytes);
                }
            }
            Err(e) => self.diagnostic(&format!("cannot encode {}: {e}", m.name())),
        }
    }
}

impl ClusteredService for RfqService {
    /// Restores from the service's snapshot bytes, if any. Running with partial state would break
    /// replication, so malformed bytes stop the service (Req 15.3).
    fn on_start(&mut self, _cluster: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        if let Some(bytes) = snapshot {
            match snapshot::decode(bytes) {
                Ok(engine) => self.engine = engine,
                Err(e) => panic!("rfq snapshot invalid: {e}"),
            }
        }
    }

    fn on_session_open(&mut self, _cluster: &mut dyn Cluster, _session: &ClientSession, _t: i64) {}

    fn on_session_close(
        &mut self,
        _cluster: &mut dyn Cluster,
        _session: &ClientSession,
        _timestamp: i64,
        _reason: CloseReason,
    ) {
        // Req 14.4: RFQs are not tied to sessions.
    }

    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _timestamp: i64,
        payload: &[u8],
    ) {
        let message = match Message::decode(payload) {
            Ok(m) => m,
            Err(e) => {
                self.diagnostic(&format!("ignored undecodable message: {e}"));
                return;
            }
        };
        let name = message.name();
        let Some(command) = Command::from_message(message) else {
            self.diagnostic(&format!("ignored {name}: not a command"));
            return;
        };
        let effects = self.engine.handle(command, cluster.time());
        self.apply(cluster, session.map(|s| s.id), effects);
    }

    fn on_timer_event(&mut self, cluster: &mut dyn Cluster, correlation_id: i64, _timestamp: i64) {
        let effects = self.engine.on_timer(correlation_id);
        self.apply(cluster, None, effects);
    }

    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        snapshot::encode(&self.engine)
    }

    fn on_role_change(&mut self, role: Role) {
        eprintln!("[rfq member {}] role {role:?}", self.member_id);
    }

    fn on_terminate(&mut self, _cluster: &mut dyn Cluster) {}
}
