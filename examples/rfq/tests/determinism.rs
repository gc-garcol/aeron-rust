//! Same log, same result on every member (task 5.3; Req 3.7, 14.1-14.3; Property 13).

mod common;

use aeron_cluster::election::Role;
use common::fake_cluster::{self, FakeCluster};
use proptest::prelude::*;
use rfq_example::service::RfqService;
use rfq_example::snapshot;

fn run(role: Role, member: i32, log: &[fake_cluster::LogEntry]) -> (RfqService, FakeCluster) {
    let mut svc = RfqService::new(member);
    let mut c = FakeCluster::new(role);
    fake_cluster::drive(&mut svc, &mut c, log);
    (svc, c)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: rfq-example, Property 13: Determinism
    #[test]
    fn prop_determinism(log in fake_cluster::log()) {
        let (l1, c1) = run(Role::Leader, 0, &log);
        let (l2, c2) = run(Role::Leader, 1, &log);
        let (f, cf) = run(Role::Follower, 2, &log);
        let (cand, cc) = run(Role::Candidate, 3, &log);

        prop_assert_eq!(l1.engine(), l2.engine());
        prop_assert_eq!(l1.engine(), f.engine());
        prop_assert_eq!(l1.engine(), cand.engine());
        prop_assert_eq!(&c1.offers, &c2.offers);
        prop_assert!(cf.offers.is_empty() && cc.offers.is_empty());
        prop_assert_eq!(&c1.timers, &c2.timers);
        prop_assert_eq!(&c1.timers, &cf.timers);
        prop_assert_eq!(&c1.timers, &cc.timers);
        // Byte-identical snapshots on every member.
        prop_assert_eq!(snapshot::encode(l1.engine()), snapshot::encode(f.engine()));
    }
}

/// Wall-clock time must not leak into the state: the same log later gives the same result.
#[test]
fn result_does_not_depend_on_when_the_log_is_processed() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    let mut runner = TestRunner::deterministic();
    let log = fake_cluster::log().new_tree(&mut runner).unwrap().current();
    let (a, ca) = run(Role::Leader, 0, &log);
    std::thread::sleep(std::time::Duration::from_millis(20));
    let (b, cb) = run(Role::Leader, 0, &log);
    assert_eq!(a.engine(), b.engine());
    assert_eq!(ca.offers, cb.offers);
}
