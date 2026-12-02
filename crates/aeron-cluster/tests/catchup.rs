//! Follower catch-up from the leader's archive and merge into the live log (Req 23.6).

use aeron_cluster::election::ElectionState;
use aeron_cluster::simulation::{Simulation, SimulationConfig};

fn stable(seed: u64) -> (Simulation, i32) {
    let mut sim = Simulation::new(SimulationConfig {
        seed,
        ..SimulationConfig::default()
    });
    assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
    let leader = sim.stable_leaders()[0].0;
    (sim, leader)
}

fn states(sim: &Simulation, member: i32) -> Vec<ElectionState> {
    sim.node(member)
        .unwrap()
        .last_election_transitions()
        .iter()
        .map(|t| t.1)
        .collect()
}

fn in_sync(sim: &Simulation) -> bool {
    let leader_log = sim
        .world
        .borrow()
        .storage(sim.stable_leaders()[0].0)
        .entries
        .clone();
    sim.has_stable_leader() && (0..3).all(|i| sim.world.borrow().storage(i).entries == leader_log)
}

#[test]
fn lagging_follower_catches_up_and_merges_into_the_live_log() {
    let (mut sim, leader) = stable(21);
    let follower = (0..3).find(|i| *i != leader).unwrap();
    sim.crash(follower);
    for i in 0..300u32 {
        sim.offer_ingress(leader, 7, &i.to_le_bytes()).unwrap();
        sim.step();
    }
    sim.restart(follower);
    // The leader keeps appending while the follower catches up.
    let mut i = 300u32;
    assert!(sim.run_until(10_000_000_000, |s| s
        .node(follower)
        .is_some_and(
            |n| n.election_state().is_none() && n.leader_member_id() == Some(leader)
        )));
    while i < 400 {
        if let Some(&(l, _)) = sim.stable_leaders().first() {
            sim.offer_ingress(l, 7, &i.to_le_bytes()).unwrap();
            i += 1;
        }
        sim.step();
    }
    assert!(sim.run_until(3_000_000_000, in_sync), "{sim:?}");
    let path = states(&sim, follower);
    for state in [
        ElectionState::FollowerCatchupInit,
        ElectionState::FollowerCatchupAwait,
        ElectionState::FollowerCatchup,
        ElectionState::FollowerLogInit,
        ElectionState::FollowerReady,
    ] {
        assert!(path.contains(&state), "{state:?} not in {path:?}");
    }
    // The leader stopped the catch-up replay once the follower reached its log (StopCatchup).
    let leader_view = &sim.node(leader).unwrap().members()[follower as usize];
    assert_eq!(leader_view.catchup_replay_session_id, -1);
    assert!(sim.run_until(1_000_000_000, |s| s
        .node(follower)
        .unwrap()
        .commit_position()
        == s.node(leader).unwrap().commit_position()));
    assert_eq!(
        sim.node(follower).unwrap().committed_messages(0).len(),
        1 + 400
    );
}

#[test]
fn follower_behind_a_previous_term_replicates_the_log_first() {
    let (mut sim, leader) = stable(4);
    let others: Vec<i32> = (0..3).filter(|i| *i != leader).collect();
    let (lagging, other) = (others[0], others[1]);
    sim.crash(lagging);
    for i in 0..50u32 {
        sim.offer_ingress(leader, 1, &i.to_le_bytes()).unwrap();
        sim.step();
    }
    assert!(
        sim.run_until(2_000_000_000, |s| s.node(other).unwrap().commit_position()
            == s.node(leader).unwrap().commit_position())
    );
    // A new term with a different leader while `lagging` is down, then more messages.
    sim.crash(leader);
    sim.restart(lagging);
    assert!(
        sim.run_until(15_000_000_000, |s| s.stable_leaders().len() == 1
            && s.node(lagging)
                .is_some_and(|n| n.election_state().is_none())),
        "{sim:?}"
    );
    sim.restart(leader);
    assert!(sim.run_until(15_000_000_000, in_sync), "{sim:?}");
    // `other` has the more recent log, so it leads term T+1; `lagging` is behind the base of
    // that term and replicates the missing part of term T from the leader's archive.
    assert_eq!(sim.stable_leaders()[0].0, other);
    let path = states(&sim, lagging);
    assert!(
        path.contains(&ElectionState::FollowerLogReplication),
        "{path:?}"
    );
    assert!(sim.node(lagging).unwrap().committed_messages(0).len() >= 51);
}
