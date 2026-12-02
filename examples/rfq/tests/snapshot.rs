//! Snapshot encode/decode and restore (task 5.2; Req 6.5, 15.1-15.5; Properties 14, 15).

mod common;

use aeron_cluster::ClusteredService;
use common::cmd::*;
use common::fake_cluster::{self, FakeCluster};
use proptest::prelude::*;
use rfq_example::domain::*;
use rfq_example::protocol::*;
use rfq_example::service::RfqService;
use rfq_example::snapshot::{self, SnapshotError, MAGIC, RFQ_RECORD_LENGTH};

/// An engine with RFQs in every state.
fn every_state() -> RfqEngine {
    let mut e = engine();
    e.handle(add_instrument("BBB", false, 3), 0);
    for _ in 0..7 {
        created(&mut e, 500);
    }
    run(&mut e, quote(2, 501, 100));
    run(&mut e, quote(3, 501, 100));
    run(&mut e, counter(3, 500, 95));
    run(&mut e, quote(4, 502, 100));
    run(&mut e, accept(4, 500));
    run(&mut e, quote(5, 501, 100));
    run(&mut e, reject(5, 500));
    run(&mut e, cancel(6, 500));
    e.on_timer(7);
    e
}

#[test]
fn every_state_is_covered_by_the_fixture() {
    let e = every_state();
    let states: Vec<RfqState> = e.rfqs().map(Rfq::state).collect();
    assert_eq!(states, RfqState::ALL);
}

#[test]
fn empty_engine_round_trip() {
    let bytes = snapshot::encode(&RfqEngine::new());
    assert_eq!(&bytes[..8], MAGIC);
    assert_eq!(bytes.len(), 8 + 4 + 4 + 4);
    assert_eq!(snapshot::decode(&bytes).unwrap(), RfqEngine::new());
}

#[test]
fn full_engine_round_trip_and_layout() {
    let e = every_state();
    let bytes = snapshot::encode(&e);
    assert_eq!(bytes.len(), 8 + 4 + 4 + 3 * 25 + 4 + 7 * RFQ_RECORD_LENGTH);
    // last_rfq_id, then three InstrumentRecord messages (AAA, BBB, OFF).
    assert_eq!(&bytes[8..12], &7i32.to_le_bytes());
    assert_eq!(&bytes[12..16], &3u32.to_le_bytes());
    assert!(matches!(
        Message::decode(&bytes[16..41]).unwrap(),
        Message::InstrumentRecord(_)
    ));
    assert_eq!(snapshot::decode(&bytes).unwrap(), e);
}

#[test]
fn restored_counter_continues_ids() {
    let e = every_state();
    let mut restored = snapshot::decode(&snapshot::encode(&e)).unwrap();
    assert_eq!(created(&mut restored, 501), 8);
}

fn corrupt(at: usize, v: u8) -> Vec<u8> {
    let mut b = snapshot::encode(&every_state());
    b[at] = v;
    b
}

const RFQS: usize = 8 + 4 + 4 + 3 * 25 + 4;

#[test]
fn each_error_is_reported() {
    let good = snapshot::encode(&every_state());
    assert_eq!(
        snapshot::decode(&corrupt(0, b'X')),
        Err(SnapshotError::BadMagic)
    );
    assert!(matches!(
        snapshot::decode(&good[..good.len() - 1]),
        Err(SnapshotError::Truncated { .. })
    ));
    let mut long = good.clone();
    long.push(0);
    assert_eq!(
        snapshot::decode(&long),
        Err(SnapshotError::TrailingBytes(1))
    );
    // Instrument section holding another message.
    let mut other = good[..16].to_vec();
    other[12..16].copy_from_slice(&1u32.to_le_bytes());
    Message::from(RfqCounteredEvent {
        rfq_id: 1,
        price: 1,
    })
    .encode(&mut other)
    .unwrap();
    other.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        snapshot::decode(&other),
        Err(SnapshotError::UnexpectedMessage("RfqCounteredEvent"))
    );
    // Bad codec content inside an instrument record.
    assert!(matches!(
        snapshot::decode(&corrupt(16 + 8 + 9, 9)),
        Err(SnapshotError::Codec(CodecError::UnknownEnumValue { .. }))
    ));
    // State code, side and consistency of the first RFQ (CREATED).
    assert_eq!(
        snapshot::decode(&corrupt(RFQS + 93, 7)),
        Err(SnapshotError::BadState(7))
    );
    assert!(matches!(
        snapshot::decode(&corrupt(RFQS + 56, 5)),
        Err(SnapshotError::Codec(CodecError::UnknownEnumValue { .. }))
    ));
    assert!(matches!(
        snapshot::decode(&corrupt(RFQS + 93, 1)),
        Err(SnapshotError::Inconsistent { id: 1, .. })
    ));
    // Duplicate and out-of-range ids.
    let mut dup = good.clone();
    dup[RFQS + RFQ_RECORD_LENGTH..RFQS + RFQ_RECORD_LENGTH + 4]
        .copy_from_slice(&1i32.to_le_bytes());
    assert_eq!(snapshot::decode(&dup), Err(SnapshotError::DuplicateRfq(1)));
    let mut big = good.clone();
    big[8..12].copy_from_slice(&6i32.to_le_bytes());
    assert_eq!(
        snapshot::decode(&big),
        Err(SnapshotError::BadRfqId {
            id: 7,
            last_rfq_id: 6
        })
    );
    // Duplicate instrument.
    let mut di = good[..16 + 25].to_vec();
    di[12..16].copy_from_slice(&2u32.to_le_bytes());
    di.extend_from_slice(&good[16..16 + 25]);
    di.extend_from_slice(&0u32.to_le_bytes());
    assert!(matches!(
        snapshot::decode(&di),
        Err(SnapshotError::DuplicateInstrument(_))
    ));
}

#[test]
fn service_round_trip_through_snapshot_callbacks() {
    let mut svc = RfqService::new(0);
    let mut c = FakeCluster::leader();
    c.time = NOW;
    c.open(&mut svc, 1);
    c.command(&mut svc, 1, add_instrument("AAA", true, 1));
    c.command(&mut svc, 1, create(500, "AAA", 5, EXPIRY));
    let bytes = svc.on_take_snapshot(&mut c);
    let mut restored = RfqService::new(1);
    restored.on_start(&mut c, Some(&bytes));
    assert_eq!(restored.engine(), svc.engine());
    let mut fresh = RfqService::new(2);
    fresh.on_start(&mut c, None);
    assert_eq!(fresh.engine(), &RfqEngine::new());
}

#[test]
#[should_panic(expected = "rfq snapshot invalid")]
fn service_refuses_a_malformed_snapshot() {
    let mut c = FakeCluster::leader();
    RfqService::new(0).on_start(&mut c, Some(b"RFQSNAP1\x01"));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: rfq-example, Property 14: Snapshot round-trip and continuation equivalence
    #[test]
    fn prop_snapshot_round_trip_and_continuation(l1 in fake_cluster::log(), l2 in fake_cluster::log()) {
        // Reference: the whole log without a restore.
        let mut a = RfqService::new(0);
        let mut ca = FakeCluster::leader();
        fake_cluster::drive(&mut a, &mut ca, &l1);
        let bytes = snapshot::encode(a.engine());
        prop_assert_eq!(&snapshot::decode(&bytes).unwrap(), a.engine());
        let (offers, timers) = (ca.offers.len(), ca.timers.len());
        fake_cluster::drive(&mut a, &mut ca, &l2[3..]);

        // Restored: a new member starts from the snapshot (sessions and clock come from the
        // cluster's own snapshot) and processes the rest of the log.
        let mut b = RfqService::new(1);
        let mut cb = FakeCluster::leader();
        cb.time = ca_time_after(&l1);
        for s in session_ids_after(&l1) {
            cb.sessions.insert(s, FakeCluster::session(s));
        }
        let taken = {
            let mut probe = RfqService::new(9);
            let mut cp = FakeCluster::leader();
            fake_cluster::drive(&mut probe, &mut cp, &l1);
            probe.on_take_snapshot(&mut cp)
        };
        prop_assert_eq!(&taken, &bytes);
        b.on_start(&mut cb, Some(&taken));
        fake_cluster::drive(&mut b, &mut cb, &l2[3..]);

        prop_assert_eq!(b.engine(), a.engine());
        prop_assert_eq!(&cb.offers[..], &ca.offers[offers..]);
        prop_assert_eq!(&cb.timers[..], &ca.timers[timers..]);
    }

    // Feature: rfq-example, Property 15: Malformed snapshots are rejected
    #[test]
    fn prop_malformed_snapshots_are_rejected(
        log in fake_cluster::log(),
        cut in any::<prop::sample::Index>(),
        tail in any::<u8>(),
        bad_state in 7u8..=255,
        bad_side in prop_oneof![2i32..=i32::MAX, i32::MIN..0],
        magic_at in 0usize..8,
        magic_xor in 1u8..=255,
    ) {
        let mut svc = RfqService::new(0);
        let mut c = FakeCluster::leader();
        fake_cluster::drive(&mut svc, &mut c, &log);
        let good = snapshot::encode(svc.engine());

        let prefix = &good[..cut.index(good.len())];
        prop_assert!(snapshot::decode(prefix).is_err());

        let mut long = good.clone();
        long.push(tail);
        prop_assert_eq!(snapshot::decode(&long), Err(SnapshotError::TrailingBytes(1)));

        let mut m = good.clone();
        m[magic_at] ^= magic_xor;
        prop_assert_eq!(snapshot::decode(&m), Err(SnapshotError::BadMagic));

        let n_instr = svc.engine().instruments().len();
        let rfqs_at = 8 + 4 + 4 + n_instr * 25 + 4;
        for count_at in [12usize, rfqs_at - 4] {
            let n = u32::from_le_bytes(good[count_at..count_at + 4].try_into().unwrap());
            let mut more = good.clone();
            more[count_at..count_at + 4].copy_from_slice(&(n + 1).to_le_bytes());
            prop_assert!(snapshot::decode(&more).is_err());
            if n > 0 {
                let mut fewer = good.clone();
                fewer[count_at..count_at + 4].copy_from_slice(&(n - 1).to_le_bytes());
                prop_assert!(snapshot::decode(&fewer).is_err());
            }
        }
        for i in 0..svc.engine().rfqs().count() {
            let rec = rfqs_at + i * RFQ_RECORD_LENGTH;
            let mut s = good.clone();
            s[rec + 93] = bad_state;
            prop_assert_eq!(snapshot::decode(&s), Err(SnapshotError::BadState(bad_state)));
            let mut sd = good.clone();
            sd[rec + 56..rec + 60].copy_from_slice(&bad_side.to_le_bytes());
            prop_assert!(snapshot::decode(&sd).is_err());
        }
        let short = prefix.to_vec();
        let r = std::panic::catch_unwind(move || {
            let mut c = FakeCluster::leader();
            RfqService::new(0).on_start(&mut c, Some(&short));
        });
        let msg = r.expect_err("must panic");
        let text = msg.downcast_ref::<String>().cloned().unwrap_or_default();
        prop_assert!(text.starts_with("rfq snapshot invalid"), "{}", text);
    }
}

/// Clock after the log (the cluster snapshot carries it in practice).
fn ca_time_after(log: &[fake_cluster::LogEntry]) -> i64 {
    let mut svc = RfqService::new(0);
    let mut c = FakeCluster::leader();
    fake_cluster::drive(&mut svc, &mut c, log);
    c.time
}

fn session_ids_after(log: &[fake_cluster::LogEntry]) -> Vec<i64> {
    let mut svc = RfqService::new(0);
    let mut c = FakeCluster::leader();
    fake_cluster::drive(&mut svc, &mut c, log);
    c.sessions.keys().copied().collect()
}
