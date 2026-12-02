//! The clustered service on a fake cluster: routing, inert input, sessions (task 5.1;
//! Req 3.1-3.7, 14.4; Properties 16-18).

mod common;

use aeron_cluster::election::Role;
use aeron_cluster::ClusteredService;
use common::cmd::*;
use common::fake_cluster::{self, FakeCluster, LogEntry, TimerRequest};
use proptest::prelude::*;
use rfq_example::domain::{Effect, RfqEngine};
use rfq_example::protocol::*;
use rfq_example::service::RfqService;

fn setup() -> (RfqService, FakeCluster) {
    let mut svc = RfqService::new(0);
    let mut c = FakeCluster::leader();
    c.time = NOW;
    for s in [1, 2, 3] {
        c.open(&mut svc, s);
    }
    c.command(&mut svc, 1, add_instrument("AAA", true, 10));
    c.take_offers();
    (svc, c)
}

#[test]
fn replies_go_to_the_sender_and_broadcasts_to_everyone_in_order() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 2, create(500, "AAA", 100, EXPIRY));
    let offers = c.take_offers();
    let sessions: Vec<i64> = offers.iter().map(|o| o.0).collect();
    assert_eq!(sessions, [2, 1, 2, 3]);
    assert!(matches!(offers[0].1, Message::CreateRfqConfirmEvent(_)));
    assert!(offers[1..]
        .iter()
        .all(|o| matches!(o.1, Message::RfqCreatedEvent(_))));
    assert_eq!(c.timers, [TimerRequest::Schedule(1, EXPIRY)]);
}

#[test]
fn failures_are_replied_to_the_sender_only() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 3, quote(9, 501, 1));
    let offers = c.take_offers();
    assert_eq!(offers.len(), 1);
    assert_eq!(offers[0].0, 3);
    assert_eq!(confirm(&offers[0].1), (-1, "UNKNOWN_RFQ"));
}

#[test]
fn message_without_session_changes_state_and_broadcasts_without_reply() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 99, create(500, "AAA", 100, EXPIRY));
    let offers = c.take_offers();
    let sessions: Vec<i64> = offers.iter().map(|o| o.0).collect();
    assert_eq!(sessions, [1, 2, 3]);
    assert!(svc.engine().rfq(1).is_some());
}

#[test]
fn timers_expire_and_broadcast() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 1, create(500, "AAA", 100, EXPIRY));
    c.take_offers();
    c.time = EXPIRY;
    c.timer(&mut svc, 1);
    let offers = c.take_offers();
    assert_eq!(offers.len(), 3);
    assert!(offers
        .iter()
        .all(|o| matches!(o.1, Message::RfqExpiredEvent(_))));
    c.command(&mut svc, 1, cancel(1, 500));
    assert_eq!(confirm(&c.take_offers()[0].1), (-1, "INVALID_TRANSITION"));
}

#[test]
fn accepting_cancels_the_timer() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 1, create(500, "AAA", 100, EXPIRY));
    c.command(&mut svc, 2, quote(1, 501, 10));
    c.command(&mut svc, 1, accept(1, 500));
    assert_eq!(
        c.timers,
        [TimerRequest::Schedule(1, EXPIRY), TimerRequest::Cancel(1)]
    );
}

#[test]
fn garbage_and_non_commands_are_inert() {
    let (mut svc, mut c) = setup();
    let before = svc.engine().clone();
    let d0 = svc.diagnostics();
    let rfq_event = RfqExpiredEvent {
        rfq_id: 1,
        requester_user_id: 500,
        responder_user_id: 501,
    };
    let payloads: Vec<Vec<u8>> = vec![
        vec![],
        vec![1, 2, 3],
        b"hello cluster".to_vec(),
        Message::from(rfq_event).to_bytes().unwrap(),
        Message::from(DisconnectRfqUserCommand {
            correlation: corr("d"),
            user_id: 500,
        })
        .to_bytes()
        .unwrap(),
        Message::from(InstrumentRecord {
            cusip: cusip("BBB"),
            enabled: BooleanType::True,
            min_size: 1,
        })
        .to_bytes()
        .unwrap(),
    ];
    for p in &payloads {
        c.send(&mut svc, 1, p);
    }
    assert_eq!(svc.engine(), &before);
    assert!(c.offers.is_empty());
    assert!(c.timers.is_empty());
    assert_eq!(svc.diagnostics(), d0 + payloads.len() as u64);
}

#[test]
fn closing_sessions_keeps_rfqs() {
    let (mut svc, mut c) = setup();
    c.command(&mut svc, 1, create(500, "AAA", 100, EXPIRY));
    let before = svc.engine().clone();
    c.take_offers();
    c.close(&mut svc, 1);
    c.close(&mut svc, 2);
    assert_eq!(svc.engine(), &before);
    assert!(c.offers.is_empty());
    // Broadcasts now reach only the remaining session.
    c.command(&mut svc, 3, quote(1, 501, 10));
    let sessions: Vec<i64> = c.take_offers().iter().map(|o| o.0).collect();
    assert_eq!(sessions, [3, 3]);
}

#[test]
fn followers_change_state_but_send_nothing() {
    let mut svc = RfqService::new(1);
    let mut c = FakeCluster::new(Role::Follower);
    c.time = NOW;
    c.open(&mut svc, 1);
    c.command(&mut svc, 1, add_instrument("AAA", true, 10));
    c.command(&mut svc, 1, create(500, "AAA", 100, EXPIRY));
    assert!(svc.engine().rfq(1).is_some());
    assert!(c.offers.is_empty());
    assert_eq!(c.timers, [TimerRequest::Schedule(1, EXPIRY)]);
}

/// Expected offers for one input, derived from a reference engine's effects.
fn expected_offers(
    effects: &[Effect],
    sender: Option<i64>,
    sessions: &[i64],
) -> Vec<(i64, Vec<u8>)> {
    let mut out = Vec::new();
    for e in effects {
        match e {
            Effect::Reply(m) => {
                if let Some(s) = sender {
                    out.push((s, m.to_bytes().unwrap()));
                }
            }
            Effect::Broadcast(m) => {
                for &s in sessions {
                    out.push((s, m.to_bytes().unwrap()));
                }
            }
            _ => {}
        }
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: rfq-example, Property 16: Routing
    #[test]
    fn prop_routing(log in fake_cluster::log()) {
        let mut svc = RfqService::new(0);
        let mut c = FakeCluster::leader();
        let mut reference = RfqEngine::new();
        c.time = common::log::START_MS;
        for entry in &log {
            let sessions: Vec<i64> = c.sessions.keys().copied().collect();
            let before = c.offers.len();
            let expected = match entry {
                LogEntry::Message(s, p) => {
                    let sender = c.sessions.contains_key(s).then_some(*s);
                    let effects = Message::decode(p).ok()
                        .and_then(rfq_example::domain::Command::from_message)
                        .map(|cmd| reference.handle(cmd, c.time))
                        .unwrap_or_default();
                    expected_offers(&effects, sender, &sessions)
                }
                LogEntry::Timer(id) => expected_offers(&reference.on_timer(*id), None, &sessions),
                _ => Vec::new(),
            };
            fake_cluster::drive(&mut svc, &mut c, std::slice::from_ref(entry));
            // Same sessions, same bytes, same order: the reply (to the sender only) first, then
            // each broadcast to every open session in ascending id order.
            prop_assert_eq!(&c.offers[before..], &expected[..]);
        }
        prop_assert_eq!(svc.engine(), &reference);
    }

    // Feature: rfq-example, Property 17: Unsupported input is inert
    #[test]
    fn prop_unsupported_input_is_inert(
        log in fake_cluster::log(),
        junk in prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..120),
            common::gen::message()
                .prop_filter("not a command", |m| rfq_example::domain::Command::from_message(m.clone()).is_none())
                .prop_map(|m| m.to_bytes().unwrap()),
        ],
    ) {
        let mut svc = RfqService::new(0);
        let mut c = FakeCluster::leader();
        fake_cluster::drive(&mut svc, &mut c, &log);
        prop_assume!(Message::decode(&junk).ok().and_then(rfq_example::domain::Command::from_message).is_none());
        let before = svc.engine().clone();
        let (offers, timers) = (c.offers.len(), c.timers.len());
        let d = svc.diagnostics();
        c.send(&mut svc, 1, &junk);
        prop_assert_eq!(svc.engine(), &before);
        prop_assert_eq!(c.offers.len(), offers);
        prop_assert_eq!(c.timers.len(), timers);
        prop_assert_eq!(svc.diagnostics(), d + 1);
    }

    // Feature: rfq-example, Property 18: Session lifecycle does not touch RFQs
    #[test]
    fn prop_sessions_do_not_touch_rfqs(log in fake_cluster::log(), ids in proptest::collection::vec((any::<bool>(), 1..8i64), 1..10)) {
        let mut svc = RfqService::new(0);
        let mut c = FakeCluster::leader();
        fake_cluster::drive(&mut svc, &mut c, &log);
        let before = svc.engine().clone();
        let (offers, timers) = (c.offers.len(), c.timers.len());
        for (open, id) in ids {
            let e = if open { LogEntry::Open(id) } else { LogEntry::Close(id) };
            fake_cluster::drive(&mut svc, &mut c, &[e]);
        }
        prop_assert_eq!(svc.engine(), &before);
        prop_assert_eq!(c.offers.len(), offers);
        prop_assert_eq!(c.timers.len(), timers);
    }
}

#[test]
fn service_is_a_clustered_service() {
    fn takes(_: &mut dyn ClusteredService) {}
    takes(&mut RfqService::new(0));
}
