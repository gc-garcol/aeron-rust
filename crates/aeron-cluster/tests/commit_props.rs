//! Commit position monotonicity on the simulation (Property 19, Req 23.5).

use aeron_cluster::simulation::{Simulation, SimulationConfig};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Action {
    /// Offer `n` messages to whoever leads now.
    Ingress(u8),
    Isolate(usize),
    Crash(usize),
    Restart(usize),
    Heal,
    Wait(u16),
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        4 => (1u8..20).prop_map(Action::Ingress),
        1 => (0usize..5).prop_map(Action::Isolate),
        1 => (0usize..5).prop_map(Action::Crash),
        1 => (0usize..5).prop_map(Action::Restart),
        1 => Just(Action::Heal),
        3 => (1u16..800).prop_map(Action::Wait),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 100,
        max_shrink_iters: 64,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    // Feature: aeron-rust-port, Property 19: For all sequences of quorum acknowledgements, the Commit_Position computed by the leader is non-decreasing over time.
    #[test]
    fn commit_position_is_non_decreasing(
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
        let mut payload = 0u64;
        for a in actions {
            match a {
                Action::Ingress(k) => {
                    for _ in 0..k {
                        if let Some(&(leader, _)) = sim.stable_leaders().first() {
                            payload += 1;
                            let _ = sim.offer_ingress(leader, 1, &payload.to_le_bytes());
                        }
                        sim.step();
                    }
                }
                Action::Isolate(i) => {
                    let lone = (i % n) as i32;
                    sim.partition(vec![vec![lone], (0..n as i32).filter(|x| *x != lone).collect()]);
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
                Action::Wait(ms) => sim.run_for(ms as i64 * 1_000_000),
                _ => {}
            }
        }
        sim.heal();
        sim.run_for(3_000_000_000);

        for (member, lifetimes) in sim.commit_history.iter().enumerate() {
            for lifetime in lifetimes {
                for pair in lifetime.windows(2) {
                    prop_assert!(
                        pair[1].1 >= pair[0].1,
                        "member {}: commit {} after {} (terms {} then {})",
                        member, pair[1].1, pair[0].1, pair[0].0, pair[1].0
                    );
                }
            }
        }
        // Committed data is never rolled back: every live member's committed log is a prefix of
        // the longest committed log.
        let logs: Vec<Vec<(i64, Vec<u8>)>> = (0..n as i32)
            .filter_map(|i| sim.node(i).map(|node| node.committed_messages(0)))
            .collect();
        let longest = logs.iter().max_by_key(|l| l.len()).cloned().unwrap_or_default();
        for log in &logs {
            prop_assert_eq!(&longest[..log.len()], &log[..]);
        }
    }
}
