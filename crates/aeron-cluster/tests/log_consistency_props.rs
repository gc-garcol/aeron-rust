//! Cluster log consistency up to the commit position (Property 20, Req 23.7).

use aeron_cluster::simulation::{Simulation, SimulationConfig};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Action {
    Ingress(u8),
    Isolate(usize),
    Split(u8),
    Crash(usize),
    Restart(usize),
    Heal,
    Wait(u16),
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        5 => (1u8..30).prop_map(Action::Ingress),
        1 => (0usize..5).prop_map(Action::Isolate),
        1 => any::<u8>().prop_map(Action::Split),
        1 => (0usize..5).prop_map(Action::Crash),
        1 => (0usize..5).prop_map(Action::Restart),
        1 => Just(Action::Heal),
        3 => (1u16..600).prop_map(Action::Wait),
    ]
}

/// Committed log messages as `(position after, message)`.
type CommittedLog = Vec<(i64, Vec<u8>)>;

/// The committed messages of every live member: each is a prefix of the longest.
fn check_consistent(sim: &Simulation, n: usize) -> Result<(), TestCaseError> {
    let logs: Vec<(i32, CommittedLog)> = (0..n as i32)
        .filter_map(|i| sim.node(i).map(|node| (i, node.committed_messages(0))))
        .collect();
    let longest = logs
        .iter()
        .max_by_key(|(_, l)| l.len())
        .map(|(_, l)| l.clone())
        .unwrap_or_default();
    for i in 0..n as i32 {
        if let Some(node) = sim.node(i) {
            let recorded = sim.world.borrow().storage(i).append_position;
            prop_assert!(
                node.commit_position() <= recorded,
                "member {} committed {} beyond its recorded log {}",
                i,
                node.commit_position(),
                recorded
            );
        }
    }
    for (member, log) in &logs {
        prop_assert!(
            longest[..log.len()] == log[..],
            "member {} committed log diverges at t={}",
            member,
            sim.now_ns()
        );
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

    // Feature: aeron-rust-port, Property 20: For all simulated replication runs across Cluster_Members with randomized delivery, the sequence of messages delivered to the Clustered_Service up to the Commit_Position is identical on every Cluster_Member.
    #[test]
    fn committed_logs_are_identical(
        seed in any::<u64>(),
        five in any::<bool>(),
        max_delay_ms in 1i64..25,
        drop_pct in 0u32..10,
        actions in prop::collection::vec(action(), 1..40),
    ) {
        let n = if five { 5 } else { 3 };
        let mut sim = Simulation::new(SimulationConfig {
            member_count: n,
            seed,
            max_delay_ns: max_delay_ms * 1_000_000,
            drop_probability: drop_pct as f64 / 100.0,
            ..SimulationConfig::default()
        });
        sim.run_until(5_000_000_000, Simulation::has_stable_leader);
        let mut crashed = vec![false; n];
        let mut next = 0u64;
        for a in actions {
            match a {
                Action::Ingress(k) => {
                    for _ in 0..k {
                        // Offer to anyone who believes it leads, including a deposed leader:
                        // its entries must never be committed inconsistently.
                        for i in 0..n as i32 {
                            if sim.node(i).is_some_and(|x| x.role() == aeron_cluster::election::Role::Leader) {
                                next += 1;
                                let _ = sim.offer_ingress(i, i as i64, &next.to_le_bytes());
                            }
                        }
                        sim.step();
                    }
                }
                Action::Isolate(i) => {
                    let lone = (i % n) as i32;
                    sim.partition(vec![vec![lone], (0..n as i32).filter(|x| *x != lone).collect()]);
                }
                Action::Split(mask) => {
                    let (a, b): (Vec<i32>, Vec<i32>) = (0..n as i32).partition(|i| mask & (1 << i) != 0);
                    sim.partition(vec![a, b]);
                }
                Action::Crash(i) if !crashed[i % n] => {
                    sim.crash((i % n) as i32);
                    crashed[i % n] = true;
                }
                Action::Restart(i) if crashed[i % n] => {
                    sim.restart((i % n) as i32);
                    crashed[i % n] = false;
                }
                Action::Heal => sim.heal(),
                Action::Wait(ms) => {
                    for _ in 0..(ms / 50).max(1) {
                        sim.run_for(50_000_000);
                        check_consistent(&sim, n)?;
                    }
                }
                _ => {}
            }
            check_consistent(&sim, n)?;
        }
        sim.heal();
        for (i, c) in crashed.iter().enumerate() {
            if *c {
                sim.restart(i as i32);
            }
        }
        // Liveness after healing; a late follower may need a few election rounds to catch up
        // (its live join races the leader's NewLeadershipTermEvent, as upstream).
        prop_assert!(sim.run_until(40_000_000_000, Simulation::has_stable_leader), "no leader: {:?}", sim);
        sim.run_for(2_000_000_000);
        check_consistent(&sim, n)?;
        // After healing, everyone has committed the same log.
        let commits: Vec<i64> = (0..n as i32).map(|i| sim.node(i).unwrap().commit_position()).collect();
        prop_assert!(commits.iter().all(|c| *c == commits[0]), "commits {:?}", commits);
    }
}
