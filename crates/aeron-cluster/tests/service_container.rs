//! Clustered service container on the simulation (Req 25.1-25.5).

use std::cell::RefCell;
use std::rc::Rc;

use aeron_cluster::election::Role;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_cluster::{
    ClientSession, Cluster, ClusteredService, ClusteredServiceContainer, MOCKED_OFFER,
};
use aeron_sbe::cluster::CloseReason;

/// What a service saw, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    Start,
    Open(i64),
    Close(i64, CloseReason),
    Message(i64, Vec<u8>, i64),
    Timer(i64),
    Role(Role),
    NewTerm(i64),
    Offer(i64),
    Terminate,
}

type Log = Rc<RefCell<Vec<Seen>>>;

/// Commands in session messages: `t<id>:<delay ms>` schedules, `c<id>` cancels, `e` echoes,
/// `x` closes the session.
struct TestService {
    log: Log,
}

impl ClusteredService for TestService {
    fn on_start(&mut self, _cluster: &mut dyn Cluster, _snapshot: Option<&[u8]>) {
        self.log.borrow_mut().push(Seen::Start);
    }
    fn on_session_open(&mut self, _c: &mut dyn Cluster, session: &ClientSession, _t: i64) {
        self.log.borrow_mut().push(Seen::Open(session.id));
    }
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        session: &ClientSession,
        _t: i64,
        reason: CloseReason,
    ) {
        self.log.borrow_mut().push(Seen::Close(session.id, reason));
    }
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _timestamp: i64,
        payload: &[u8],
    ) {
        let id = session.map(|s| s.id).unwrap_or(-1);
        self.log
            .borrow_mut()
            .push(Seen::Message(id, payload.to_vec(), cluster.log_position()));
        let text = String::from_utf8_lossy(payload).to_string();
        if let Some(rest) = text.strip_prefix('t') {
            let (c, d) = rest.split_once(':').unwrap();
            let deadline = cluster.time() + d.parse::<i64>().unwrap();
            assert!(cluster.schedule_timer(c.parse().unwrap(), deadline));
        } else if let Some(c) = text.strip_prefix('c') {
            assert!(cluster.cancel_timer(c.parse().unwrap()));
        } else if text == "e" {
            let result = cluster.offer(id, payload);
            self.log.borrow_mut().push(Seen::Offer(result));
        } else if text == "x" {
            assert!(cluster.close_client_session(id));
        }
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, correlation_id: i64, _t: i64) {
        self.log.borrow_mut().push(Seen::Timer(correlation_id));
    }
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        Vec::new()
    }
    fn on_role_change(&mut self, role: Role) {
        self.log.borrow_mut().push(Seen::Role(role));
    }
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {
        self.log.borrow_mut().push(Seen::Terminate);
    }
    fn on_new_leadership_term_event(
        &mut self,
        _c: &mut dyn Cluster,
        leadership_term_id: i64,
        _log_position: i64,
        _timestamp: i64,
        _term_base_log_position: i64,
        _leader_member_id: i32,
        _log_session_id: i32,
        _app_version: i32,
    ) {
        self.log
            .borrow_mut()
            .push(Seen::NewTerm(leadership_term_id));
    }
}

/// `logs[member][service]`, recreated on restart.
type Logs = Rc<RefCell<Vec<Vec<Log>>>>;

fn cluster(seed: u64, services: usize) -> (Simulation, Logs, i32) {
    let logs: Logs = Rc::new(RefCell::new(vec![vec![]; 3]));
    let l = Rc::clone(&logs);
    let mut sim = Simulation::with_services(
        SimulationConfig {
            seed,
            ..SimulationConfig::default()
        },
        services,
        move |member, service_id| {
            let log: Log = Rc::default();
            let mut all = l.borrow_mut();
            let per_member = &mut all[member as usize];
            if per_member.len() > service_id as usize {
                per_member[service_id as usize] = Rc::clone(&log);
            } else {
                per_member.push(Rc::clone(&log));
            }
            Box::new(TestService { log })
        },
    );
    assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
    let leader = sim.stable_leaders()[0].0;
    (sim, logs, leader)
}

fn seen(logs: &Logs, member: i32, service: usize) -> Vec<Seen> {
    logs.borrow()[member as usize][service].borrow().clone()
}

/// Seen entries except role changes and offer results, which differ by role.
fn replicated(v: &[Seen]) -> Vec<Seen> {
    v.iter()
        .filter(|s| !matches!(s, Seen::Role(_) | Seen::Offer(_)))
        .cloned()
        .collect()
}

fn settle(sim: &mut Simulation) {
    let ok = sim.run_until(3_000_000_000, |s| {
        let c = s.node(0).map(|n| n.commit_position());
        (0..3).all(|i| {
            let n = s.node(i).unwrap();
            Some(n.commit_position()) == c
                && n.commit_position() == s.world.borrow().storage(i).append_position
                && s.services(i)
                    .iter()
                    .all(|x| x.log_position() == n.commit_position())
        })
    });
    assert!(ok, "cluster did not settle");
    // One more step lets services hand their requests (timers) over.
    sim.step();
}

#[test]
fn callbacks_follow_the_committed_log_on_every_member() {
    let (mut sim, logs, leader) = cluster(21, 1);
    let session = sim
        .open_session(leader, "aeron:udp?endpoint=client:1")
        .unwrap();
    for i in 0..20u8 {
        sim.offer_ingress(leader, session, &[b'm', i]).unwrap();
        sim.step();
    }
    settle(&mut sim);
    let reference = replicated(&seen(&logs, leader, 0));
    assert_eq!(reference[0], Seen::Start);
    assert!(matches!(reference[1], Seen::NewTerm(_)));
    assert_eq!(reference[2], Seen::Open(session));
    let messages: Vec<_> = reference
        .iter()
        .filter_map(|s| match s {
            Seen::Message(id, p, _) => Some((*id, p.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        messages,
        (0..20u8)
            .map(|i| (session, vec![b'm', i]))
            .collect::<Vec<_>>()
    );
    for m in 0..3 {
        assert_eq!(replicated(&seen(&logs, m, 0)), reference, "member {m}");
        assert_eq!(
            seen(&logs, m, 0).contains(&Seen::Role(Role::Leader)),
            m == leader,
            "member {m}"
        );
        assert_eq!(sim.services(m)[0].sessions().len(), 1);
    }
}

#[test]
fn delivery_never_passes_the_commit_position() {
    let (mut sim, _logs, leader) = cluster(22, 1);
    let session = sim.open_session(leader, "c").unwrap();
    // Partition the leader: it appends but cannot commit.
    let committed = sim.node(leader).unwrap().commit_position();
    let others: Vec<i32> = (0..3).filter(|i| *i != leader).collect();
    sim.partition(vec![vec![leader], others]);
    for i in 0..10u8 {
        let _ = sim.offer_ingress(leader, session, &[i]);
        sim.step();
    }
    assert!(sim.world.borrow().storage(leader).append_position > committed);
    for _ in 0..50 {
        sim.step();
        for m in 0..3 {
            let n = sim.node(m).unwrap();
            for c in sim.services(m) {
                assert!(c.log_position() <= n.commit_position(), "member {m}");
            }
        }
    }

    // The container itself refuses messages past the commit position it is given.
    let log: Log = Rc::default();
    let mut c = ClusteredServiceContainer::new(0, 0, Box::new(TestService { log: log.clone() }));
    let msg = |p: u8| aeron_cluster::consensus_module::encode_session_message(0, 1, 0, &[p]);
    let n = c.on_committed_log(&[(64, msg(1)), (128, msg(2)), (192, msg(3))], 128);
    assert_eq!(n, 2);
    assert_eq!(c.log_position(), 128);
    // Already delivered messages are not delivered again.
    assert_eq!(c.on_committed_log(&[(128, msg(2)), (192, msg(3))], 192), 1);
    let delivered = log
        .borrow()
        .iter()
        .filter(|s| matches!(s, Seen::Message(..)))
        .count();
    assert_eq!(delivered, 3);
}

#[test]
fn timers_fire_once_on_every_member_and_can_be_cancelled() {
    let (mut sim, logs, leader) = cluster(23, 1);
    let session = sim.open_session(leader, "c").unwrap();
    sim.offer_ingress(leader, session, b"t7:50").unwrap();
    sim.offer_ingress(leader, session, b"t8:100").unwrap();
    sim.offer_ingress(leader, session, b"t9:400").unwrap();
    sim.step();
    settle(&mut sim);
    sim.offer_ingress(leader, session, b"c9").unwrap();
    settle(&mut sim);
    sim.run_for(600_000_000);
    settle(&mut sim);
    for m in 0..3 {
        let timers: Vec<_> = seen(&logs, m, 0)
            .into_iter()
            .filter(|s| matches!(s, Seen::Timer(_)))
            .collect();
        assert_eq!(timers, vec![Seen::Timer(7), Seen::Timer(8)], "member {m}");
        assert!(sim.node(m).unwrap().cluster_state().timers.is_empty());
    }
}

#[test]
fn pending_timers_survive_a_leader_change() {
    let (mut sim, logs, leader) = cluster(24, 1);
    let session = sim.open_session(leader, "c").unwrap();
    sim.offer_ingress(leader, session, b"t5:2000").unwrap();
    settle(&mut sim);
    for m in 0..3 {
        assert!(
            sim.node(m).unwrap().cluster_state().timers.contains_key(&5),
            "member {m}"
        );
    }
    sim.crash(leader);
    assert!(
        sim.run_until(5_000_000_000, |s| s.stable_leaders().len() == 1
            && s.stable_leaders()[0].0 != leader)
    );
    sim.run_for(2_500_000_000);
    for m in (0..3).filter(|m| *m != leader) {
        let fired = seen(&logs, m, 0)
            .iter()
            .filter(|s| **s == Seen::Timer(5))
            .count();
        assert_eq!(fired, 1, "member {m}");
    }
}

#[test]
fn egress_is_sent_by_the_leader_only() {
    let (mut sim, logs, leader) = cluster(25, 1);
    let session = sim.open_session(leader, "c").unwrap();
    for _ in 0..5 {
        sim.offer_ingress(leader, session, b"e").unwrap();
        sim.step();
    }
    settle(&mut sim);
    assert_eq!(sim.egress.len(), 5);
    assert!(sim
        .egress
        .iter()
        .all(|(m, e)| *m == leader && e.cluster_session_id == session && e.payload == b"e"));
    for m in 0..3 {
        let offers: Vec<_> = seen(&logs, m, 0)
            .into_iter()
            .filter_map(|s| match s {
                Seen::Offer(r) => Some(r),
                _ => None,
            })
            .collect();
        let expected = if m == leader { 1 } else { MOCKED_OFFER };
        assert_eq!(offers, vec![expected; 5], "member {m}");
    }
}

#[test]
fn services_close_sessions_through_the_leader() {
    let (mut sim, logs, leader) = cluster(26, 1);
    let session = sim.open_session(leader, "c").unwrap();
    sim.offer_ingress(leader, session, b"x").unwrap();
    settle(&mut sim);
    settle(&mut sim);
    for m in 0..3 {
        assert!(
            seen(&logs, m, 0).contains(&Seen::Close(session, CloseReason::ServiceAction)),
            "member {m}"
        );
        assert!(sim.services(m)[0].sessions().is_empty());
        assert!(sim.node(m).unwrap().cluster_state().sessions.is_empty());
    }
    let now = sim.now_ns();
    assert!(sim
        .node_mut(leader)
        .unwrap()
        .close_session(session, CloseReason::ClientAction, now)
        .is_err());
}

#[test]
fn multiple_services_each_receive_the_log() {
    let (mut sim, logs, leader) = cluster(27, 3);
    let session = sim.open_session(leader, "c").unwrap();
    for i in 0..10u8 {
        sim.offer_ingress(leader, session, &[b'm', i]).unwrap();
    }
    sim.offer_ingress(leader, session, b"t1:10").unwrap();
    settle(&mut sim);
    sim.run_for(100_000_000);
    settle(&mut sim);
    for m in 0..3 {
        let services = sim.services(m);
        assert_eq!(services.len(), 3);
        for (i, c) in services.iter().enumerate() {
            assert_eq!(c.service_id(), i as i32);
        }
        let reference = replicated(&seen(&logs, m, 0));
        assert_eq!(
            reference
                .iter()
                .filter(|s| matches!(s, Seen::Message(..)))
                .count(),
            11
        );
        assert_eq!(
            reference
                .iter()
                .filter(|s| matches!(s, Seen::Timer(1)))
                .count(),
            1
        );
        for s in 1..3 {
            // Each service scheduled timer 1; the module holds one timer per correlation id
            // and its TimerEvent is delivered to every service.
            assert_eq!(
                replicated(&seen(&logs, m, s)),
                reference,
                "member {m} service {s}"
            );
        }
    }
}

#[test]
fn a_restarted_member_replays_the_log_into_its_services() {
    let (mut sim, logs, leader) = cluster(28, 1);
    let session = sim.open_session(leader, "c").unwrap();
    for i in 0..10u8 {
        sim.offer_ingress(leader, session, &[i]).unwrap();
    }
    settle(&mut sim);
    let follower = (0..3).find(|m| *m != leader).unwrap();
    let before = replicated(&seen(&logs, follower, 0));
    sim.crash(follower);
    sim.run_for(100_000_000);
    sim.restart(follower);
    settle(&mut sim);
    let after = replicated(&seen(&logs, follower, 0));
    assert_eq!(&after[..before.len()], &before[..]);
    assert_eq!(sim.services(follower)[0].sessions().len(), 1);
    assert_eq!(
        sim.node(follower).unwrap().cluster_state().sessions.len(),
        1
    );
}

#[test]
fn terminate_and_role_change_callbacks() {
    let log: Log = Rc::default();
    let mut c = ClusteredServiceContainer::new(0, 0, Box::new(TestService { log: log.clone() }));
    c.start(None);
    c.set_role(Role::Leader);
    c.set_role(Role::Leader);
    c.set_role(Role::Follower);
    c.terminate();
    assert_eq!(
        *log.borrow(),
        vec![
            Seen::Start,
            Seen::Role(Role::Leader),
            Seen::Role(Role::Follower),
            Seen::Terminate
        ]
    );
}
