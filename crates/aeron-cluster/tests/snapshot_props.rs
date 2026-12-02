//! Snapshot + replay equals full replay (Property 21, Req 24.5).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use aeron_cluster::election::Role;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_cluster::{
    ClientSession, Cluster, ClusteredService, ClusteredServiceContainer, ToggleState,
};
use aeron_sbe::cluster::CloseReason;
use proptest::prelude::*;

/// A key/value store with timers; its whole state is in [`Kv`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Kv {
    map: BTreeMap<String, String>,
    fired: Vec<i64>,
    sessions: Vec<i64>,
    applied: u64,
}

impl Kv {
    fn encode(&self) -> Vec<u8> {
        let mut out = format!("{}\n", self.applied);
        out += &format!("{:?}\n", self.fired);
        out += &format!("{:?}\n", self.sessions);
        for (k, v) in &self.map {
            out += &format!("{k}={v}\n");
        }
        out.into_bytes()
    }

    fn decode(bytes: &[u8]) -> Self {
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        let mut lines = text.lines();
        let applied = lines.next().unwrap().parse().unwrap();
        let list = |l: &str| -> Vec<i64> {
            l.trim_matches(['[', ']'])
                .split(", ")
                .filter(|s| !s.is_empty())
                .map(|s| s.parse().unwrap())
                .collect()
        };
        let fired = list(lines.next().unwrap());
        let sessions = list(lines.next().unwrap());
        let map = lines
            .map(|l| {
                let (k, v) = l.split_once('=').unwrap();
                (k.to_string(), v.to_string())
            })
            .collect();
        Self {
            map,
            fired,
            sessions,
            applied,
        }
    }
}

type Shared = Rc<RefCell<Kv>>;

struct KvService {
    state: Shared,
}

impl ClusteredService for KvService {
    fn on_start(&mut self, _c: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        *self.state.borrow_mut() = snapshot.map(Kv::decode).unwrap_or_default();
    }
    fn on_session_open(&mut self, _c: &mut dyn Cluster, s: &ClientSession, _t: i64) {
        self.state.borrow_mut().sessions.push(s.id);
    }
    fn on_session_close(
        &mut self,
        _c: &mut dyn Cluster,
        s: &ClientSession,
        _t: i64,
        _r: CloseReason,
    ) {
        self.state.borrow_mut().sessions.retain(|id| *id != s.id);
    }
    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        _s: Option<&ClientSession>,
        _t: i64,
        payload: &[u8],
    ) {
        let mut st = self.state.borrow_mut();
        st.applied += 1;
        let text = String::from_utf8_lossy(payload).to_string();
        let parts: Vec<&str> = text.split(' ').collect();
        match parts[..] {
            ["s", k, v] => {
                st.map.insert(k.into(), v.into());
            }
            ["d", k] => {
                st.map.remove(k);
            }
            ["t", id, delay] => {
                let deadline = cluster.time() + delay.parse::<i64>().unwrap();
                cluster.schedule_timer(id.parse().unwrap(), deadline);
            }
            _ => {}
        }
    }
    fn on_timer_event(&mut self, _c: &mut dyn Cluster, correlation_id: i64, _t: i64) {
        self.state.borrow_mut().fired.push(correlation_id);
    }
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        self.state.borrow().encode()
    }
    fn on_role_change(&mut self, _role: Role) {}
    fn on_terminate(&mut self, _c: &mut dyn Cluster) {}
}

#[derive(Debug, Clone)]
enum Cmd {
    Set(u8, u8),
    Del(u8),
    Timer(u8, u16),
}

impl Cmd {
    fn payload(&self) -> Vec<u8> {
        match self {
            Cmd::Set(k, v) => format!("s k{k} {v}"),
            Cmd::Del(k) => format!("d k{k}"),
            Cmd::Timer(id, delay) => format!("t {id} {delay}"),
        }
        .into_bytes()
    }
}

fn cmd() -> impl Strategy<Value = Cmd> {
    prop_oneof![
        4 => (0u8..8, any::<u8>()).prop_map(|(k, v)| Cmd::Set(k, v)),
        2 => (0u8..8).prop_map(Cmd::Del),
        1 => (0u8..16, 0u16..300).prop_map(|(id, d)| Cmd::Timer(id, d)),
    ]
}

const SERVICES: usize = 2;
type States = Rc<RefCell<BTreeMap<(i32, i32), Shared>>>;

fn send(sim: &mut Simulation, session: i64, cmds: &[Cmd]) -> Result<(), TestCaseError> {
    for c in cmds {
        let payload = c.payload();
        let sent = sim.run_until(5_000_000_000, |s| s.has_stable_leader());
        prop_assert!(sent, "no stable leader");
        let leader = sim.stable_leaders()[0].0;
        let mut tries = 0;
        while sim.offer_ingress(leader, session, &payload).is_none() {
            sim.step();
            tries += 1;
            prop_assert!(tries < 10_000, "ingress never accepted");
        }
        sim.step();
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 100,
        max_shrink_iters: 64,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    // Feature: aeron-rust-port, Property 21: For all Clustered_Service command sequences reaching a log position p, restoring from the Snapshot at p and replaying the log from p produces a state equal to replaying the entire log from the beginning to p.
    #[test]
    fn snapshot_plus_replay_equals_full_replay(
        seed in any::<u64>(),
        before in proptest::collection::vec(cmd(), 0..20),
        after in proptest::collection::vec(cmd(), 0..20),
        crash in 0i32..3,
    ) {
        let states: States = Rc::default();
        let s = Rc::clone(&states);
        let mut sim = Simulation::with_services(
            SimulationConfig { seed, ..SimulationConfig::default() },
            SERVICES,
            move |member, service_id| {
                let state: Shared = Rc::default();
                s.borrow_mut().insert((member, service_id), Rc::clone(&state));
                Box::new(KvService { state })
            },
        );
        prop_assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
        let leader = sim.stable_leaders()[0].0;
        let session = sim.open_session(leader, "aeron:ipc").expect("session opens");
        send(&mut sim, session, &before)?;

        sim.set_control_toggle(leader, ToggleState::Snapshot);
        let snapped = sim.run_until(5_000_000_000, |s| !s.snapshots_taken[crash as usize].is_empty());
        prop_assert!(snapped, "member {} took no snapshot", crash);
        let position = sim.snapshots_taken[crash as usize][0].1;
        send(&mut sim, session, &after)?;
        sim.run_for(400_000_000);

        sim.crash(crash);
        sim.run_for(50_000_000);
        sim.restart(crash);
        prop_assert_eq!(sim.node(crash).unwrap().recovered_snapshot_position(), Some(position));
        let caught_up = sim.run_until(10_000_000_000, |s| {
            let node = s.node(crash).unwrap();
            node.election_state().is_none()
                && s.services(crash).iter().all(|c| c.log_position() == node.commit_position())
        });
        prop_assert!(caught_up, "restarted member did not catch up");

        let node = sim.node(crash).unwrap();
        let log = node.committed_messages(0);
        for c in sim.services(crash) {
            let id = c.service_id();
            // Full replay of the member's log from the beginning to the same position.
            let full: Shared = Rc::default();
            let mut replay = ClusteredServiceContainer::new(
                crash, id, Box::new(KvService { state: Rc::clone(&full) }));
            while replay.on_committed_log(&log, c.log_position()) > 0 {}
            prop_assert_eq!(replay.log_position(), c.log_position());
            let restored = states.borrow()[&(crash, id)].borrow().clone();
            prop_assert_eq!(&restored, &*full.borrow());
            prop_assert_eq!(replay.sessions(), c.sessions());
        }
    }
}
