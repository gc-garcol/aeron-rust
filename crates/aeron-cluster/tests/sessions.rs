//! Cluster session management on the simulation (Req 26.5, 26.6).

use std::cell::RefCell;
use std::rc::Rc;

use aeron_archive::{Authenticator, SessionProxy};
use aeron_cluster::consensus::{ConsensusMessage, ConsensusTransport};
use aeron_cluster::consensus_module::{
    EgressMessage, IngressError, CLIENT_PROTOCOL_SEMANTIC_VERSION, SESSION_INVALID_VERSION_MSG,
    SESSION_REJECTED_MSG,
};
use aeron_cluster::election::Role;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_sbe::cluster::{
    BackupQuery, ChallengeResponse, CloseReason, EventCode, HeartbeatRequest, Message,
    SessionCloseRequest, SessionConnectRequest, SessionKeepAlive,
};

type Closes = Rc<RefCell<Vec<(i32, i64, CloseReason)>>>;
type Opens = Rc<RefCell<Vec<(i32, i64, Vec<u8>)>>>;

struct Watcher {
    member: i32,
    opens: Opens,
    closes: Closes,
}

impl ClusteredService for Watcher {
    fn on_start(&mut self, _c: &mut dyn Cluster, _s: Option<&[u8]>) {}
    fn on_session_open(&mut self, _c: &mut dyn Cluster, s: &ClientSession, _t: i64) {
        self.opens
            .borrow_mut()
            .push((self.member, s.id, s.encoded_principal.clone()));
    }
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        s: &ClientSession,
        _t: i64,
        reason: CloseReason,
    ) {
        self.closes.borrow_mut().push((self.member, s.id, reason));
    }
    fn on_session_message(
        &mut self,
        _c: &mut dyn Cluster,
        _s: Option<&ClientSession>,
        _t: i64,
        _p: &[u8],
    ) {
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, _id: i64, _t: i64) {}
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

const TIMEOUT_NS: i64 = 1_000_000_000;

fn cluster(seed: u64) -> (Simulation, Opens, Closes, i32) {
    let opens: Opens = Rc::default();
    let closes: Closes = Rc::default();
    let (o, c) = (Rc::clone(&opens), Rc::clone(&closes));
    let mut sim = Simulation::with_services(
        SimulationConfig {
            seed,
            session_timeout_ns: TIMEOUT_NS,
            ..SimulationConfig::default()
        },
        1,
        move |member, _| {
            Box::new(Watcher {
                member,
                opens: Rc::clone(&o),
                closes: Rc::clone(&c),
            })
        },
    );
    assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
    let leader = sim.stable_leaders()[0].0;
    (sim, opens, closes, leader)
}

fn connect_request(correlation_id: i64, credentials: &[u8], version: i32) -> Vec<u8> {
    SessionConnectRequest {
        correlation_id,
        response_stream_id: 102,
        version,
        response_channel: "aeron:udp?endpoint=client:9020".into(),
        encoded_credentials: credentials.to_vec(),
        client_info: String::new(),
    }
    .to_bytes()
    .unwrap()
}

fn ingress(sim: &mut Simulation, member: i32, bytes: &[u8]) -> Result<(), IngressError> {
    let now = sim.now_ns();
    sim.node_mut(member).unwrap().on_ingress(bytes, now)
}

fn egress(sim: &mut Simulation, member: i32) -> Vec<(EgressMessage, Message)> {
    sim.node_mut(member)
        .unwrap()
        .take_egress()
        .into_iter()
        .map(|e| {
            let m = Message::decode(&e.bytes).unwrap();
            (e, m)
        })
        .collect()
}

/// Runs until `member` sends a SessionEvent; returns it.
fn await_event(sim: &mut Simulation, member: i32) -> aeron_sbe::cluster::SessionEvent {
    let mut found = None;
    for _ in 0..2000 {
        for (_, m) in egress(sim, member) {
            if let Message::SessionEvent(e) = m {
                found.get_or_insert(e);
            }
        }
        if found.is_some() {
            break;
        }
        sim.step();
    }
    found.expect("a session event")
}

fn connect(sim: &mut Simulation, leader: i32, correlation_id: i64) -> i64 {
    ingress(
        sim,
        leader,
        &connect_request(correlation_id, b"", CLIENT_PROTOCOL_SEMANTIC_VERSION),
    )
    .unwrap();
    let mut event = None;
    for _ in 0..2000 {
        sim.step();
        if let Some(e) = egress(sim, leader).into_iter().find_map(|(_, m)| match m {
            Message::SessionEvent(e) => Some(e),
            _ => None,
        }) {
            event = Some(e);
            break;
        }
    }
    let event = event.expect("OK event");
    assert_eq!(event.code, EventCode::Ok);
    assert_eq!(event.correlation_id, correlation_id);
    assert_eq!(event.leader_member_id, leader);
    event.cluster_session_id
}

#[test]
fn connect_opens_a_session_on_every_member() {
    let (mut sim, opens, _, leader) = cluster(1);
    let id = connect(&mut sim, leader, 7);
    sim.run_for(200_000_000);
    let mut members: Vec<i32> = opens
        .borrow()
        .iter()
        .filter(|(_, s, _)| *s == id)
        .map(|(m, _, _)| *m)
        .collect();
    members.sort_unstable();
    assert_eq!(members, [0, 1, 2]);
}

#[test]
fn followers_redirect_to_the_leader() {
    let (mut sim, _, _, leader) = cluster(2);
    let follower = (0..3).find(|m| *m != leader).unwrap();
    let result = ingress(
        &mut sim,
        follower,
        &connect_request(1, b"", CLIENT_PROTOCOL_SEMANTIC_VERSION),
    );
    assert_eq!(result, Err(IngressError::NotLeader));
    let (e, m) = egress(&mut sim, follower).remove(0);
    let Message::SessionEvent(event) = m else {
        panic!("{m:?}")
    };
    assert_eq!(e.response_channel, "aeron:udp?endpoint=client:9020");
    assert_eq!(event.code, EventCode::Redirect);
    assert_eq!(event.leader_member_id, leader);
    assert_eq!(event.detail, "0=sim:0:1,1=sim:1:1,2=sim:2:1");
}

#[test]
fn invalid_client_version_is_an_error() {
    let (mut sim, _, _, leader) = cluster(3);
    ingress(&mut sim, leader, &connect_request(1, b"", 1 << 16)).unwrap();
    let (_, m) = egress(&mut sim, leader).remove(0);
    let Message::SessionEvent(event) = m else {
        panic!("{m:?}")
    };
    assert_eq!(event.code, EventCode::Error);
    assert_eq!(event.detail, SESSION_INVALID_VERSION_MSG);
}

/// Accepts the credentials `secret` after a challenge; rejects `bad` straight away.
#[derive(Default)]
struct ChallengeAuth {
    credentials: std::collections::HashMap<i64, Vec<u8>>,
}

impl Authenticator for ChallengeAuth {
    fn on_connect_request(&mut self, session_id: i64, credentials: &[u8], _now_ms: i64) {
        self.credentials.insert(session_id, credentials.to_vec());
    }
    fn on_challenge_response(&mut self, session_id: i64, credentials: &[u8], _now_ms: i64) {
        self.credentials.insert(session_id, credentials.to_vec());
    }
    fn on_connected_session(&mut self, session: &mut dyn SessionProxy, _now_ms: i64) {
        if self
            .credentials
            .get(&session.session_id())
            .map(Vec::as_slice)
            == Some(b"bad")
        {
            session.reject();
        } else {
            session.challenge(b"who?");
        }
    }
    fn on_challenged_session(&mut self, session: &mut dyn SessionProxy, _now_ms: i64) {
        match self
            .credentials
            .get(&session.session_id())
            .map(Vec::as_slice)
        {
            Some(b"secret") => {
                session.authenticate(b"alice");
            }
            Some(b"who?") | Some(b"") => {}
            _ => session.reject(),
        }
    }
}

#[test]
fn authenticator_rejects_with_a_message() {
    let (mut sim, opens, _, leader) = cluster(4);
    sim.node_mut(leader)
        .unwrap()
        .set_authenticator(Box::new(ChallengeAuth::default()));
    ingress(
        &mut sim,
        leader,
        &connect_request(5, b"bad", CLIENT_PROTOCOL_SEMANTIC_VERSION),
    )
    .unwrap();
    let event = await_event(&mut sim, leader);
    assert_eq!(event.code, EventCode::AuthenticationRejected);
    assert_eq!(event.correlation_id, 5);
    assert_eq!(event.detail, SESSION_REJECTED_MSG);
    assert!(opens.borrow().is_empty());
    assert_eq!(sim.node(leader).unwrap().pending_session_count(), 0);
}

#[test]
fn challenge_response_authenticates_with_a_principal() {
    let (mut sim, opens, _, leader) = cluster(5);
    sim.node_mut(leader)
        .unwrap()
        .set_authenticator(Box::new(ChallengeAuth::default()));
    ingress(
        &mut sim,
        leader,
        &connect_request(9, b"", CLIENT_PROTOCOL_SEMANTIC_VERSION),
    )
    .unwrap();
    sim.step();
    let challenge = egress(&mut sim, leader)
        .into_iter()
        .find_map(|(_, m)| match m {
            Message::Challenge(c) => Some(c),
            _ => None,
        })
        .expect("challenge");
    assert_eq!(challenge.encoded_challenge, b"who?");
    assert_eq!(challenge.correlation_id, 9);
    let response = ChallengeResponse {
        correlation_id: 9,
        cluster_session_id: challenge.cluster_session_id,
        encoded_credentials: b"secret".to_vec(),
    }
    .to_bytes()
    .unwrap();
    ingress(&mut sim, leader, &response).unwrap();
    let event = await_event(&mut sim, leader);
    assert_eq!(event.code, EventCode::Ok);
    assert_eq!(event.cluster_session_id, challenge.cluster_session_id);
    sim.run_for(100_000_000);
    assert!(opens
        .borrow()
        .iter()
        .all(|(_, id, p)| *id == challenge.cluster_session_id && p == b"alice"));
    assert_eq!(opens.borrow().len(), 3);
}

#[test]
fn keepalives_hold_a_session_open_and_silence_times_it_out() {
    let (mut sim, _, closes, leader) = cluster(6);
    let id = connect(&mut sim, leader, 1);
    let term = sim.node(leader).unwrap().leadership_term_id();
    let keepalive = SessionKeepAlive {
        leadership_term_id: term,
        cluster_session_id: id,
    }
    .to_bytes()
    .unwrap();
    for _ in 0..6 {
        sim.run_for(TIMEOUT_NS / 2);
        ingress(&mut sim, leader, &keepalive).unwrap();
    }
    assert!(closes.borrow().is_empty());
    assert!(sim
        .node(leader)
        .unwrap()
        .cluster_state()
        .sessions
        .contains_key(&id));

    sim.run_for(TIMEOUT_NS + 300_000_000);
    let mut closed = closes.borrow().clone();
    closed.sort_unstable_by_key(|(m, _, _)| *m);
    assert_eq!(
        closed,
        (0..3)
            .map(|m| (m, id, CloseReason::Timeout))
            .collect::<Vec<_>>()
    );
    for m in 0..3 {
        assert!(sim.node(m).unwrap().cluster_state().sessions.is_empty());
    }
}

#[test]
fn timeout_sends_closed_event() {
    let (mut sim, _, _, leader) = cluster(8);
    let id = connect(&mut sim, leader, 1);
    let mut closed = None;
    for _ in 0..3000 {
        sim.step();
        closed = egress(&mut sim, leader)
            .into_iter()
            .find_map(|(_, m)| match m {
                Message::SessionEvent(e) if e.code == EventCode::Closed => Some(e),
                _ => None,
            });
        if closed.is_some() {
            break;
        }
    }
    let closed = closed.expect("CLOSED event");
    assert_eq!(closed.cluster_session_id, id);
    assert_eq!(closed.detail, "TIMEOUT");
}

#[test]
fn client_close_request_closes_the_session() {
    let (mut sim, _, closes, leader) = cluster(9);
    let id = connect(&mut sim, leader, 1);
    let term = sim.node(leader).unwrap().leadership_term_id();
    let close = SessionCloseRequest {
        leadership_term_id: term,
        cluster_session_id: id,
    }
    .to_bytes()
    .unwrap();
    ingress(&mut sim, leader, &close).unwrap();
    sim.run_for(200_000_000);
    assert_eq!(closes.borrow().len(), 3);
    assert!(closes
        .borrow()
        .iter()
        .all(|(_, s, r)| *s == id && *r == CloseReason::ClientAction));
}

#[test]
fn new_leader_notifies_sessions() {
    let (mut sim, _, _, leader) = cluster(10);
    let id = connect(&mut sim, leader, 1);
    sim.run_for(100_000_000);
    sim.crash(leader);
    let mut event = None;
    for _ in 0..5000 {
        sim.step();
        for m in (0..3).filter(|m| *m != leader) {
            if let Some(e) = egress(&mut sim, m).into_iter().find_map(|(_, m)| match m {
                Message::NewLeaderEvent(e) => Some(e),
                _ => None,
            }) {
                event = Some((m, e));
            }
        }
        if event.is_some() {
            break;
        }
    }
    let (new_leader, event) = event.expect("NewLeaderEvent");
    assert_ne!(new_leader, leader);
    assert_eq!(event.cluster_session_id, id);
    assert_eq!(event.leader_member_id, new_leader);
    assert_eq!(event.ingress_endpoints, "0=sim:0:1,1=sim:1:1,2=sim:2:1");
    // The session survives the leader change (activity was refreshed).
    assert!(sim
        .node(new_leader)
        .unwrap()
        .cluster_state()
        .sessions
        .contains_key(&id));
}

/// A cluster backup's requests are answered without sending anything to members.
struct NoTransport;

impl ConsensusTransport for NoTransport {
    fn send(&mut self, _member_id: i32, _bytes: &[u8]) -> bool {
        panic!("nothing to send")
    }
}

const BACKUP_CHANNEL: &str = "aeron:udp?endpoint=backup:9030";

fn backup_query(correlation_id: i64, credentials: &[u8], version: i32) -> ConsensusMessage {
    ConsensusMessage::BackupQuery(BackupQuery {
        correlation_id,
        response_stream_id: 108,
        version,
        log_position: i64::MAX,
        response_channel: BACKUP_CHANNEL.into(),
        encoded_credentials: credentials.to_vec(),
    })
}

/// Hands `message` to `member` as a cluster backup's and returns what it answers.
fn ask(sim: &mut Simulation, member: i32, message: &ConsensusMessage) -> Vec<Message> {
    let now = sim.now_ns();
    sim.node_mut(member)
        .unwrap()
        .on_message(&mut NoTransport, message, now);
    for _ in 0..20 {
        sim.step();
    }
    egress(sim, member)
        .into_iter()
        .filter(|(e, _)| e.response_channel == BACKUP_CHANNEL)
        .map(|(e, m)| {
            assert_eq!(e.response_stream_id, 108);
            m
        })
        .collect()
}

#[test]
fn every_member_answers_a_backup_query() {
    let (mut sim, _, _, leader) = cluster(20);
    for member in 0..3 {
        let query = backup_query(40, b"", CLIENT_PROTOCOL_SEMANTIC_VERSION);
        let answers = ask(&mut sim, member, &query);
        let [Message::BackupResponse(r)] = answers.as_slice() else {
            panic!("{answers:?}")
        };
        assert_eq!(r.correlation_id, 40);
        assert_eq!((r.member_id, r.leader_member_id), (member, leader));
        assert_eq!(r.log_leadership_term_id, r.last_leadership_term_id);
        assert_eq!(r.cluster_members.split('|').count(), 3);
        assert!(r.snapshots.is_empty());
    }
    let heartbeat = ConsensusMessage::HeartbeatRequest(HeartbeatRequest {
        correlation_id: 41,
        response_stream_id: 108,
        response_channel: BACKUP_CHANNEL.into(),
        encoded_credentials: Vec::new(),
    });
    let answers = ask(&mut sim, leader, &heartbeat);
    assert!(
        matches!(answers.as_slice(), [Message::HeartbeatResponse(r)] if r.correlation_id == 41),
        "{answers:?}"
    );
}

#[test]
fn backup_query_of_another_version_is_an_error() {
    let (mut sim, _, _, leader) = cluster(21);
    let answers = ask(&mut sim, leader, &backup_query(1, b"", 1 << 16));
    let [Message::SessionEvent(e)] = answers.as_slice() else {
        panic!("{answers:?}")
    };
    assert_eq!((e.code, e.correlation_id), (EventCode::Error, 1));
    assert_eq!(e.detail, SESSION_INVALID_VERSION_MSG);
}

#[test]
fn backup_queries_are_authenticated() {
    let (mut sim, _, _, leader) = cluster(22);
    sim.node_mut(leader)
        .unwrap()
        .set_authenticator(Box::new(ChallengeAuth::default()));
    let version = CLIENT_PROTOCOL_SEMANTIC_VERSION;
    let answers = ask(&mut sim, leader, &backup_query(1, b"bad", version));
    assert!(
        matches!(answers.as_slice(), [Message::SessionEvent(e)] if e.code == EventCode::AuthenticationRejected),
        "{answers:?}"
    );
    let answers = ask(&mut sim, leader, &backup_query(2, b"who?", version));
    let [Message::Challenge(c)] = answers.as_slice() else {
        panic!("{answers:?}")
    };
    let response = ConsensusMessage::ChallengeResponse(ChallengeResponse {
        correlation_id: 3,
        cluster_session_id: c.cluster_session_id,
        encoded_credentials: b"secret".to_vec(),
    });
    let answers = ask(&mut sim, leader, &response);
    assert!(
        matches!(answers.as_slice(), [Message::BackupResponse(r)] if r.correlation_id == 3),
        "{answers:?}"
    );
}

#[test]
fn ingress_waits_for_the_election_to_end() {
    let (mut sim, _, _, leader) = cluster(15);
    let first = connect(&mut sim, leader, 1);
    sim.run_for(100_000_000);
    sim.crash(leader);
    // A client asks both others at every step, as its request may arrive at any moment of the
    // election; the first one taken opens a session.
    let request = connect_request(2, b"", CLIENT_PROTOCOL_SEMANTIC_VERSION);
    let mut taken = false;
    let mut opened = None;
    for _ in 0..20_000 {
        for m in (0..3).filter(|m| *m != leader) {
            let node = sim.node(m).unwrap();
            let electing = node.election_state().is_some();
            let leads = node.role() == Role::Leader;
            if electing {
                assert_eq!(
                    ingress(&mut sim, m, &request),
                    Err(IngressError::BackPressured)
                );
            } else if leads && !taken {
                taken = ingress(&mut sim, m, &request).is_ok();
            }
            opened = opened.or(egress(&mut sim, m).into_iter().find_map(|(_, m)| match m {
                Message::SessionEvent(e) if e.correlation_id == 2 => Some(e.cluster_session_id),
                _ => None,
            }));
        }
        if opened.is_some() {
            break;
        }
        sim.step();
    }
    assert_eq!(opened, Some(first + 1));
}
