//! Election safety on the deterministic simulation: at most one leader per leadership term
//! (Property 17, Req 22.5) and monotonic leadership term ids (Property 18, Req 22.6).

use std::collections::BTreeMap;

use aeron_cluster::election::Role;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use proptest::prelude::*;

/// A fault injected at a time offset.
#[derive(Debug, Clone)]
enum Fault {
    Crash(usize),
    Restart(usize),
    /// Isolate one member from the rest.
    Isolate(usize),
    /// Split into two random groups by bit mask.
    Split(u8),
    Heal,
}

#[derive(Debug, Clone)]
struct Schedule {
    config: SimulationConfig,
    faults: Vec<(i64, Fault)>,
}

fn schedule() -> impl Strategy<Value = Schedule> {
    (
        any::<u64>(),
        prop_oneof![Just(3usize), Just(5usize)],
        0i64..2_000_000,
        1_000_000i64..30_000_000,
        0u32..15,
        prop::collection::vec(
            (
                100i64..8_000,
                prop_oneof![
                    (0usize..5).prop_map(Fault::Crash),
                    (0usize..5).prop_map(Fault::Restart),
                    (0usize..5).prop_map(Fault::Isolate),
                    any::<u8>().prop_map(Fault::Split),
                    Just(Fault::Heal),
                ],
            ),
            0..8,
        ),
    )
        .prop_map(
            |(seed, n, min_delay, extra_delay, drop_pct, faults)| Schedule {
                config: SimulationConfig {
                    member_count: n,
                    seed,
                    min_delay_ns: min_delay,
                    max_delay_ns: min_delay + extra_delay,
                    drop_probability: drop_pct as f64 / 100.0,
                    ..SimulationConfig::default()
                },
                faults: faults
                    .into_iter()
                    .map(|(ms, f)| (ms * 1_000_000, f))
                    .collect(),
            },
        )
}

/// Runs the schedule for 10 s of simulated time, then heals and restarts everything and
/// runs 10 s more.
fn run(s: &Schedule) -> Simulation {
    let n = s.config.member_count;
    let mut sim = Simulation::new(s.config);
    let mut faults = s.faults.clone();
    faults.sort_by_key(|(t, _)| *t);
    let mut crashed = vec![false; n];
    for (at, fault) in faults {
        let now = sim.now_ns();
        if at > now {
            sim.run_for(at - now);
        }
        match fault {
            Fault::Crash(i) if !crashed[i % n] => {
                sim.crash((i % n) as i32);
                crashed[i % n] = true;
            }
            Fault::Restart(i) if crashed[i % n] => {
                sim.restart((i % n) as i32);
                crashed[i % n] = false;
            }
            Fault::Isolate(i) => {
                let lone = (i % n) as i32;
                let rest = (0..n as i32).filter(|x| *x != lone).collect();
                sim.partition(vec![vec![lone], rest]);
            }
            Fault::Split(mask) => {
                let (a, b): (Vec<i32>, Vec<i32>) =
                    (0..n as i32).partition(|i| mask & (1 << i) != 0);
                sim.partition(vec![a, b]);
            }
            Fault::Heal => sim.heal(),
            _ => {}
        }
    }
    let now = sim.now_ns();
    if now < 10_000_000_000 {
        sim.run_for(10_000_000_000 - now);
    }
    sim.heal();
    for (i, was_crashed) in crashed.iter().enumerate() {
        if *was_crashed {
            sim.restart(i as i32);
        }
    }
    sim.run_for(10_000_000_000);
    // Liveness budget: a late follower may need a few election rounds to catch up.
    sim.run_until(30_000_000_000, Simulation::has_stable_leader);
    sim
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 100,
        max_shrink_iters: 64,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    // Feature: aeron-rust-port, Property 17: For all simulated election runs with randomized message delivery and partitions, no two Cluster_Members are leader for the same leadership term id.
    #[test]
    fn at_most_one_leader_per_term(s in schedule()) {
        let sim = run(&s);
        for (term, leaders) in sim.leaders_per_term() {
            prop_assert!(leaders.len() <= 1, "term {} had leaders {:?}", term, leaders);
        }
        // Liveness sanity: once healed and restarted, the cluster converges on one leader.
        prop_assert!(sim.has_stable_leader(), "no stable leader after healing: {:?}", sim);
    }

    // Feature: aeron-rust-port, Property 18: For all sequences of successful Elections, the leadership term id increases monotonically across terms.
    #[test]
    fn leadership_term_id_is_monotonic(s in schedule()) {
        let sim = run(&s);
        // Per member, completed elections never go back to an older term (a follower may rejoin
        // the same term after a heartbeat timeout, as upstream), and terms won as leader strictly
        // increase.
        for (member, elections) in sim.elections.iter().enumerate() {
            for pair in elections.windows(2) {
                prop_assert!(
                    pair[1].1 >= pair[0].1,
                    "member {}: term {} after {}", member, pair[1].1, pair[0].1
                );
            }
            let led: Vec<i64> = elections
                .iter()
                .filter(|(_, _, role)| *role == Role::Leader)
                .map(|(_, term, _)| *term)
                .collect();
            for pair in led.windows(2) {
                prop_assert!(pair[1] > pair[0], "member {} led term {} after {}", member, pair[1], pair[0]);
            }
        }
        // Cluster wide, terms first led later are higher than terms first led earlier.
        let mut first_seen: BTreeMap<i64, i64> = BTreeMap::new();
        for o in &sim.leader_observations {
            first_seen.entry(o.leadership_term_id).or_insert(o.time_ns);
        }
        let mut by_time: Vec<(i64, i64)> = first_seen.into_iter().map(|(t, at)| (at, t)).collect();
        by_time.sort();
        for pair in by_time.windows(2) {
            prop_assert!(pair[1].1 > pair[0].1, "term {} first led after term {}", pair[1].1, pair[0].1);
        }
        // Every completed election as leader is a term this member was observed leading.
        for (member, elections) in sim.elections.iter().enumerate() {
            for (_, term, role) in elections {
                if *role == Role::Leader {
                    prop_assert!(sim.leaders_per_term()[term].contains(&(member as i32)));
                }
            }
        }
    }
}
