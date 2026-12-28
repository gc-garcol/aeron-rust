//! Leader log append and quorum commit on the simulation (Req 23.1-23.5).

use aeron_cluster::consensus_module::IngressError;
use aeron_cluster::simulation::{Simulation, SimulationConfig};
use aeron_sbe::cluster::Message;

fn stable(seed: u64) -> (Simulation, i32, i64) {
    let mut sim = Simulation::new(SimulationConfig {
        seed,
        ..SimulationConfig::default()
    });
    assert!(sim.run_until(5_000_000_000, Simulation::has_stable_leader));
    let (leader, term) = sim.stable_leaders()[0];
    (sim, leader, term)
}

#[test]
fn ingress_is_sequenced_replicated_and_committed() {
    let (mut sim, leader, term) = stable(11);
    let mut last = 0;
    for i in 0..100u32 {
        last = sim
            .offer_ingress(
                leader,
                1000 + (i % 3) as i64,
                &i.to_le_bytes().repeat(1 + i as usize % 5),
            )
            .expect("leader accepts ingress");
        sim.step();
    }
    // A follower refuses ingress.
    let follower = (0..3).find(|i| *i != leader).unwrap();
    let now = sim.now_ns();
    assert_eq!(
        sim.node_mut(follower).unwrap().offer_ingress(1, b"x", now),
        Err(IngressError::NotLeader)
    );

    // Every member records the same log and commits all of it (Req 23.2-23.4).
    assert!(sim.run_until(3_000_000_000, |s| (0..3).all(|i| s
        .node(i)
        .unwrap()
        .commit_position()
        == last)));
    let leader_log = sim.world.borrow().storage(leader).entries.clone();
    for i in 0..3 {
        assert_eq!(
            sim.world.borrow().storage(i).entries,
            leader_log,
            "member {i}"
        );
        assert_eq!(sim.world.borrow().storage(i).append_position, last);
    }

    // The log starts with the leader's NewLeadershipTermEvent, then the session messages with
    // the leader's term and timestamps (Req 23.1).
    let messages = sim.node(follower).unwrap().committed_messages(0);
    assert_eq!(messages.len(), 101);
    match Message::decode(&messages[0].1).unwrap() {
        Message::NewLeadershipTermEvent(e) => {
            assert_eq!((e.leadership_term_id, e.leader_member_id), (term, leader));
        }
        other => panic!("{other:?}"),
    }
    let mut previous_timestamp = 0;
    for (i, (_, bytes)) in messages[1..].iter().enumerate() {
        let header = match Message::decode(&bytes[..32]).unwrap() {
            Message::SessionMessageHeader(h) => h,
            other => panic!("{other:?}"),
        };
        assert_eq!(header.leadership_term_id, term);
        assert_eq!(header.cluster_session_id, 1000 + (i % 3) as i64);
        assert!(header.timestamp >= previous_timestamp);
        previous_timestamp = header.timestamp;
        assert_eq!(
            &bytes[32..],
            &(i as u32).to_le_bytes().repeat(1 + i % 5)[..]
        );
    }
}

#[test]
fn commit_needs_a_quorum() {
    let (mut sim, leader, _) = stable(5);
    let followers: Vec<i32> = (0..3).filter(|i| *i != leader).collect();

    // Leader plus one follower is a majority: commits continue.
    sim.partition(vec![vec![leader, followers[0]], vec![followers[1]]]);
    let p1 = sim.offer_ingress(leader, 1, b"with quorum").unwrap();
    assert!(
        sim.run_until(1_000_000_000, |s| s.node(leader).unwrap().commit_position()
            == p1)
    );
    assert!(sim.node(followers[1]).unwrap().commit_position() < p1);

    // Leader alone: appended but never committed, and it steps down.
    sim.partition(vec![vec![leader], followers.clone()]);
    let p2 = sim.offer_ingress(leader, 1, b"without quorum").unwrap();
    assert!(p2 > p1);
    sim.run_for(300_000_000);
    assert_eq!(sim.node(leader).unwrap().commit_position(), p1);
    sim.run_for(3_000_000_000);
    assert!(
        sim.node(leader).unwrap().commit_position() < p2,
        "uncommitted entry stays uncommitted"
    );
    for (_, leaders) in sim.leaders_per_term() {
        assert!(leaders.len() <= 1);
    }
}

/// A follower that loses its log image while the leader stays alive must join the log again
/// (cluster-node-restart, Req 2.1).
#[test]
fn follower_that_loses_the_log_joins_it_again() {
    let (mut sim, leader, term) = stable(7);
    let follower = (0..3).find(|i| *i != leader).unwrap();
    sim.close_log_image(follower);
    let mut last = 0;
    for i in 0..20u32 {
        last = sim.offer_ingress(leader, 1, &i.to_le_bytes()).unwrap();
        sim.step();
    }
    assert!(
        sim.run_until(10_000_000_000, |s| {
            s.node(follower).unwrap().commit_position() >= last
        }),
        "follower stuck at {} of {last}",
        sim.node(follower).unwrap().commit_position()
    );
    // The leader was not disturbed.
    assert_eq!(sim.stable_leaders(), vec![(leader, term)]);
}
