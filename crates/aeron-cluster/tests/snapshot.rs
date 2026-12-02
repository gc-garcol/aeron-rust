//! Snapshots and recovery on the simulation (Req 24.1, 24.2, 24.4).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use aeron_cluster::election::Role;
use aeron_cluster::recording_log::CONSENSUS_MODULE_SERVICE_ID;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_cluster::snapshot::{decode_cm_snapshot, decode_service_snapshot};
use aeron_cluster::{ClientSession, Cluster, ClusteredService, ToggleState};
use aeron_sbe::cluster::CloseReason;

/// What a service instance did: whether it started from a snapshot, and its state.
#[derive(Debug, Default)]
struct Probe {
    started_from: Option<Vec<u8>>,
    messages: Vec<Vec<u8>>,
}

type Probes = Rc<RefCell<BTreeMap<(i32, i32), Rc<RefCell<Probe>>>>>;

/// State: every session message payload in order; the snapshot is their concatenation
/// with length prefixes.
struct Recorder {
    probe: Rc<RefCell<Probe>>,
}

fn encode(messages: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for m in messages {
        out.extend_from_slice(&(m.len() as u32).to_le_bytes());
        out.extend_from_slice(m);
    }
    out
}

fn decode(mut bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while bytes.len() >= 4 {
        let n = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        out.push(bytes[4..4 + n].to_vec());
        bytes = &bytes[4 + n..];
    }
    out
}

impl ClusteredService for Recorder {
    fn on_start(&mut self, _c: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        let mut p = self.probe.borrow_mut();
        p.started_from = snapshot.map(<[u8]>::to_vec);
        p.messages = snapshot.map(decode).unwrap_or_default();
    }
    fn on_session_open(&mut self, _c: &mut dyn Cluster, _s: &ClientSession, _t: i64) {}
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        _s: &ClientSession,
        _t: i64,
        _r: CloseReason,
    ) {
    }
    fn on_session_message(
        &mut self,
        _c: &mut dyn Cluster,
        _s: Option<&ClientSession>,
        _t: i64,
        payload: &[u8],
    ) {
        self.probe.borrow_mut().messages.push(payload.to_vec());
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, _id: i64, _t: i64) {}
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        encode(&self.probe.borrow().messages)
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

const SERVICES: usize = 2;

fn cluster(seed: u64) -> (Simulation, Probes, i32, i64) {
    let probes: Probes = Rc::default();
    let p = Rc::clone(&probes);
    let mut sim = Simulation::with_services(
        SimulationConfig {
            seed,
            ..SimulationConfig::default()
        },
        SERVICES,
        move |member, service_id| {
            let probe = Rc::new(RefCell::new(Probe::default()));
            p.borrow_mut()
                .insert((member, service_id), Rc::clone(&probe));
            Box::new(Recorder { probe })
        },
    );
    assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
    let leader = sim.stable_leaders()[0].0;
    let session = sim
        .open_session(leader, "aeron:ipc")
        .expect("session opens");
    (sim, probes, leader, session)
}

fn send(sim: &mut Simulation, leader: i32, session: i64, range: std::ops::Range<u32>) {
    for i in range {
        let payload = format!("m{i}").into_bytes();
        while sim.offer_ingress(leader, session, &payload).is_none() {
            sim.step();
        }
        sim.step();
    }
}

fn messages(probes: &Probes, member: i32, service: i32) -> Vec<Vec<u8>> {
    probes.borrow()[&(member, service)]
        .borrow()
        .messages
        .clone()
}

#[test]
fn snapshot_toggle_records_every_member_and_service() {
    let (mut sim, _probes, leader, session) = cluster(3);
    send(&mut sim, leader, session, 0..10);
    sim.set_control_toggle(leader, ToggleState::Snapshot);
    assert!(sim.run_until(2_000_000_000, |s| {
        s.snapshots_taken.iter().all(|t| !t.is_empty())
    }));
    // Ingress resumes once the snapshot is taken; the toggle is reset.
    assert_eq!(sim.control_toggle(leader), ToggleState::Neutral);
    send(&mut sim, leader, session, 10..12);

    let position = sim.snapshots_taken[leader as usize][0].1;
    for member in 0..3 {
        assert_eq!(sim.snapshots_taken[member as usize][0].1, position);
        let w = sim.world.borrow();
        let storage = w.storage(member);
        // Recording_Log: services from the highest id down, then the consensus module.
        let ids: Vec<i32> = storage.snapshots.iter().map(|e| e.service_id).collect();
        assert_eq!(ids, [1, 0, CONSENSUS_MODULE_SERVICE_ID]);
        assert!(storage.snapshots.iter().all(|e| e.log_position == position));
        let cm = &storage.snapshot_recordings[&storage.snapshots[2].recording_id];
        let cm = decode_cm_snapshot(cm).unwrap();
        assert_eq!(cm.log_position, position);
        assert_eq!(
            cm.state.sessions.keys().copied().collect::<Vec<_>>(),
            [session]
        );
        for e in &storage.snapshots[..2] {
            let s = decode_service_snapshot(&storage.snapshot_recordings[&e.recording_id]).unwrap();
            assert_eq!(s.log_position, position);
            assert_eq!(s.sessions.len(), 1);
            assert_eq!(decode(&s.data).len(), 10);
        }
    }
}

#[test]
fn restarted_member_loads_snapshot_and_replays_the_rest() {
    let (mut sim, probes, leader, session) = cluster(5);
    send(&mut sim, leader, session, 0..8);
    sim.set_control_toggle(leader, ToggleState::Snapshot);
    assert!(sim.run_until(2_000_000_000, |s| {
        s.snapshots_taken.iter().all(|t| !t.is_empty())
    }));
    send(&mut sim, leader, session, 8..15);
    let follower = (0..3).find(|m| *m != leader).unwrap();
    sim.crash(follower);
    sim.run_for(100_000_000);
    sim.restart(follower);

    let node = sim.node(follower).unwrap();
    let position = sim.snapshots_taken[leader as usize][0].1;
    assert_eq!(node.recovered_snapshot_position(), Some(position));
    assert_eq!(node.applied_position(), position);
    assert_eq!(node.cluster_state().sessions.len(), 1);

    let all: Vec<Vec<u8>> = (0..15).map(|i| format!("m{i}").into_bytes()).collect();
    assert!(sim.run_until(5_000_000_000, |_| {
        (0..SERVICES as i32).all(|s| messages(&probes, follower, s) == all)
    }));
    for s in 0..SERVICES as i32 {
        let probe = &probes.borrow()[&(follower, s)];
        let started = probe.borrow().started_from.clone().expect("from snapshot");
        assert_eq!(decode(&started), all[..8].to_vec());
        assert_eq!(messages(&probes, leader, s), all);
    }
    assert!(sim.errors.is_empty(), "{:?}", sim.errors);
}

#[test]
fn ingress_is_suspended_while_snapshotting() {
    let (mut sim, _probes, leader, session) = cluster(7);
    sim.set_control_toggle(leader, ToggleState::Snapshot);
    // The leader appends the action on its next duty cycle.
    sim.step();
    assert!(sim.node(leader).unwrap().is_snapshotting());
    assert!(sim.offer_ingress(leader, session, b"x").is_none());
    assert!(sim.run_until(2_000_000_000, |s| {
        !s.node(leader).unwrap().is_snapshotting()
    }));
    assert!(sim.offer_ingress(leader, session, b"x").is_some());
}
