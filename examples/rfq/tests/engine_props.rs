//! Engine properties over random logs, checked against an independent oracle (task 3.6;
//! Properties 5-12).

mod common;

use std::collections::BTreeSet;

use common::cmd::confirm;
use common::log::{self, Input, Step};
use common::oracle;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use rfq_example::domain::*;
use rfq_example::protocol::*;

fn command(s: &Step) -> Option<&Command> {
    match &s.input {
        Input::Command(c) => Some(c),
        _ => None,
    }
}

fn reply_result(effects: &[Effect]) -> Option<(i32, &'static str)> {
    match effects.first() {
        Some(Effect::Reply(m)) => Some(match m {
            Message::AddInstrumentResult(r) => (0, r.result.name()),
            Message::SetInstrumentEnabledFlagResult(r) => (0, r.result.name()),
            Message::InstrumentsList(_) => return None,
            m => confirm(m),
        }),
        _ => None,
    }
}

fn is_rfq_command(c: &Command) -> bool {
    !matches!(
        c,
        Command::AddInstrument(_)
            | Command::SetInstrumentEnabledFlag(_)
            | Command::ListInstruments(_)
    )
}

const CASES: u32 = 256;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(CASES))]

    // Feature: rfq-example, Property 5: Validation order and failure atomicity
    #[test]
    fn prop_validation_order_and_failure_atomicity(log in log::log()) {
        for s in log::trace(&log) {
            let Some(c) = command(&s) else { continue };
            let Some(want) = oracle::expected(&s.pre, c, s.now) else { continue };
            let (id, got) = reply_result(&s.effects).expect("a reply");
            prop_assert_eq!(got, want, "{:?}", c);
            if want != "SUCCESS" && is_rfq_command(c) {
                prop_assert_eq!(s.effects.len(), 1);
                prop_assert_eq!(id, FAILED_RFQ_ID);
                prop_assert_eq!(&s.post, &s.pre);
            }
            if want == "ERROR" {
                prop_assert_eq!(&s.post, &s.pre);
            }
        }
    }

    // Feature: rfq-example, Property 6: Transition table
    #[test]
    fn prop_transition_table(log in log::log()) {
        for s in log::trace(&log) {
            for after in s.post.rfqs() {
                let Some(before) = s.pre.rfq(after.id()) else { continue };
                if before.state() != after.state() {
                    prop_assert!(before.state().can_transition(after.state()),
                        "{:?} -> {:?}", before.state(), after.state());
                    prop_assert!(before.state().is_live());
                }
                // COUNTERED -> COUNTERED is a real transition only when a counter succeeded.
            }
        }
    }

    // Feature: rfq-example, Property 7: RFQ immutability
    #[test]
    fn prop_rfq_immutability(log in log::log()) {
        for s in log::trace(&log) {
            for after in s.post.rfqs() {
                let Some(before) = s.pre.rfq(after.id()) else { continue };
                prop_assert_eq!(before.requester(), after.requester());
                prop_assert_eq!(before.cusip(), after.cusip());
                prop_assert_eq!(before.quantity(), after.quantity());
                prop_assert_eq!(before.side(), after.side());
                prop_assert_eq!(before.expire_time_ms(), after.expire_time_ms());
                prop_assert_eq!(before.correlation(), after.correlation());
                if before.responder() != NULL_USER {
                    prop_assert_eq!(before.responder(), after.responder());
                } else if after.responder() != NULL_USER {
                    prop_assert_ne!(after.responder(), after.requester());
                    prop_assert_eq!(after.state(), RfqState::Quoted);
                }
            }
            // RFQs are never removed.
            prop_assert!(s.pre.rfqs().all(|r| s.post.rfq(r.id()).is_some()));
        }
    }

    // Feature: rfq-example, Property 8: RFQ ids are unique and sequential
    #[test]
    fn prop_ids_unique_and_sequential(log in log::log()) {
        let mut created = Vec::new();
        let steps = log::trace(&log);
        for s in &steps {
            if let Some(Effect::Reply(Message::CreateRfqConfirmEvent(c))) = s.effects.first() {
                if c.result == CreateRfqResult::Success {
                    created.push(c.rfq_id);
                } else {
                    prop_assert_eq!(s.post.last_rfq_id(), s.pre.last_rfq_id());
                }
            }
        }
        let expected: Vec<i32> = (1..=created.len() as i32).collect();
        prop_assert_eq!(&created, &expected);
        if let Some(last) = steps.last() {
            prop_assert_eq!(last.post.last_rfq_id(), created.len() as i32);
            let ids: Vec<i32> = last.post.rfqs().map(Rfq::id).collect();
            prop_assert_eq!(ids, expected);
        }
    }

    // Feature: rfq-example, Property 9: Success effects
    #[test]
    fn prop_success_effects(log in log::log()) {
        for s in log::trace(&log) {
            let Some(c) = command(&s) else { continue };
            if !is_rfq_command(c) || reply_result(&s.effects).map(|r| r.1) != Some("SUCCESS") {
                continue;
            }
            let (id, _) = reply_result(&s.effects).unwrap();
            let rfq = s.post.rfq(id).expect("rfq exists");
            let cancel_timer = Effect::CancelTimer { correlation_id: id as i64 };
            let expected_rest: Vec<Effect> = match c {
                Command::CreateRfq(x) => vec![
                    Effect::Broadcast(RfqCreatedEvent {
                        cusip: x.cusip.clone(),
                        expire_time_ms: x.expire_time_ms,
                        quantity: x.quantity,
                        requester_side: x.requester_side,
                        rfq_id: id,
                    }.into()),
                    Effect::ScheduleTimer { correlation_id: id as i64, deadline_ms: x.expire_time_ms },
                ],
                Command::QuoteRfq(x) => vec![Effect::Broadcast(RfqQuotedEvent {
                    correlation: x.correlation.clone(),
                    rfq_id: id,
                    price: rfq.price(),
                    requester_user_id: rfq.requester(),
                    responder_user_id: rfq.responder(),
                }.into())],
                Command::CounterRfq(_) => vec![Effect::Broadcast(RfqCounteredEvent {
                    rfq_id: id,
                    price: rfq.price(),
                }.into())],
                Command::AcceptRfq(x) => vec![
                    Effect::Broadcast(RfqAcceptedEvent {
                        rfq_id: id,
                        accepted_by_user_id: x.accept_user_id,
                        requester_user_id: rfq.requester(),
                        responder_user_id: rfq.responder(),
                        price: rfq.price(),
                    }.into()),
                    cancel_timer,
                ],
                Command::RejectRfq(x) => vec![
                    Effect::Broadcast(RfqRejectedEvent {
                        correlation: rfq.correlation().clone(),
                        rfq_id: id,
                        rejected_by_user_id: x.responder_user_id,
                        requester_user_id: rfq.requester(),
                        responder_user_id: rfq.responder(),
                        price: rfq.price(),
                    }.into()),
                    cancel_timer,
                ],
                Command::CancelRfq(_) => vec![
                    Effect::Broadcast(RfqCanceledEvent {
                        rfq_id: id,
                        requester_user_id: rfq.requester(),
                        responder_user_id: rfq.responder(),
                    }.into()),
                    cancel_timer,
                ],
                _ => unreachable!(),
            };
            prop_assert_eq!(&s.effects[1..], &expected_rest[..]);
        }
    }

    // Feature: rfq-example, Property 10: Only the counterparty of the current price may act
    #[test]
    fn prop_only_counterparty_acts(log in log::log()) {
        for s in log::trace(&log) {
            let Some(c) = command(&s) else { continue };
            let (id, user, price) = match c {
                Command::CounterRfq(x) => (x.rfq_id, x.counter_user_id, Some(x.price)),
                Command::AcceptRfq(x) => (x.rfq_id, x.accept_user_id, None),
                Command::RejectRfq(x) => (x.rfq_id, x.responder_user_id, None),
                _ => continue,
            };
            let Some(pre) = s.pre.rfq(id) else { continue };
            if !is_valid_user(user) || !matches!(pre.state(), RfqState::Quoted | RfqState::Countered) {
                continue;
            }
            let ok = reply_result(&s.effects).unwrap().1 == "SUCCESS";
            let allowed = (user == pre.requester() || user == pre.responder()) && user != pre.price_setter();
            prop_assert_eq!(ok, allowed);
            if ok {
                if let Some(p) = price {
                    let post = s.post.rfq(id).unwrap();
                    prop_assert_eq!(post.price_setter(), user);
                    prop_assert_eq!(post.price(), p);
                    prop_assert_eq!(post.state(), RfqState::Countered);
                }
            }
        }
    }

    // Feature: rfq-example, Property 11: Expiry by timer
    #[test]
    fn prop_expiry_by_timer(log in log::log()) {
        for s in log::trace(&log) {
            let schedules: Vec<&Effect> = s.effects.iter()
                .filter(|e| matches!(e, Effect::ScheduleTimer { .. })).collect();
            if let Some(Effect::Reply(Message::CreateRfqConfirmEvent(c))) = s.effects.first() {
                if c.result == CreateRfqResult::Success {
                    let rfq = s.post.rfq(c.rfq_id).unwrap();
                    let want = Effect::ScheduleTimer {
                        correlation_id: c.rfq_id as i64,
                        deadline_ms: rfq.expire_time_ms(),
                    };
                    prop_assert_eq!(schedules, vec![&want]);
                } else {
                    prop_assert!(schedules.is_empty());
                }
            } else {
                prop_assert!(schedules.is_empty());
            }
            if let Input::Timer(t) = s.input {
                let pre = i32::try_from(t).ok().and_then(|id| s.pre.rfq(id));
                match pre {
                    None => prop_assert!(matches!(s.effects.as_slice(), [Effect::Diagnostic(_)])),
                    Some(r) if r.state().is_live() => {
                        let post = s.post.rfq(r.id()).unwrap();
                        prop_assert_eq!(post.state(), RfqState::Expired);
                        prop_assert_eq!(&s.effects, &vec![Effect::Broadcast(RfqExpiredEvent {
                            rfq_id: r.id(),
                            requester_user_id: r.requester(),
                            responder_user_id: r.responder(),
                        }.into())]);
                    }
                    Some(_) => {
                        prop_assert!(s.effects.is_empty());
                        prop_assert_eq!(&s.post, &s.pre);
                    }
                }
            }
            // Every RFQ that ends other than by expiry cancels its timer exactly once.
            for after in s.post.rfqs() {
                let pre_live = s.pre.rfq(after.id()).is_some_and(|r| r.state().is_live());
                let ended = pre_live && matches!(after.state(),
                    RfqState::Accepted | RfqState::Rejected | RfqState::Canceled);
                let cancels = s.effects.iter().filter(|e| **e == Effect::CancelTimer {
                    correlation_id: after.id() as i64,
                }).count();
                prop_assert_eq!(cancels, usize::from(ended));
            }
        }
    }

    // Feature: rfq-example, Property 12: Disabling an instrument cancels its live RFQs
    #[test]
    fn prop_disable_cancels_live_rfqs(log in log::log()) {
        for s in log::trace(&log) {
            let Some(Command::SetInstrumentEnabledFlag(x)) = command(&s) else { continue };
            if oracle::is_true(x.enabled) || s.pre.instruments().get(&x.cusip).is_none() {
                // Enabling or an unknown cusip changes no RFQ.
                prop_assert!(s.pre.rfqs().eq(s.post.rfqs()));
                prop_assert_eq!(s.effects.len(), 1);
                continue;
            }
            let victims: Vec<&Rfq> = s.pre.rfqs()
                .filter(|r| r.cusip() == &x.cusip && r.state().is_live()).collect();
            let mut expected = vec![s.effects[0].clone()];
            for v in &victims {
                expected.push(Effect::Broadcast(RfqCanceledEvent {
                    rfq_id: v.id(),
                    requester_user_id: v.requester(),
                    responder_user_id: v.responder(),
                }.into()));
                expected.push(Effect::CancelTimer { correlation_id: v.id() as i64 });
            }
            prop_assert_eq!(&s.effects, &expected);
            for after in s.post.rfqs() {
                let before = s.pre.rfq(after.id()).unwrap();
                if victims.iter().any(|v| v.id() == after.id()) {
                    prop_assert_eq!(after.state(), RfqState::Canceled);
                } else {
                    prop_assert_eq!(before, after);
                }
                prop_assert!(!(after.cusip() == &x.cusip && after.state().is_live()));
            }
        }
    }
}

/// The generator is useful only if it reaches every result code and state.
#[test]
fn generator_covers_every_result_code_and_state() {
    let mut runner = TestRunner::deterministic();
    let mut results = BTreeSet::new();
    let mut states = BTreeSet::new();
    for _ in 0..CASES {
        let log = log::log().new_tree(&mut runner).unwrap().current();
        for s in log::trace(&log) {
            if let (Some(c), Some((_, r))) = (command(&s), reply_result(&s.effects)) {
                let kind = format!("{c:?}");
                results.insert((kind.split('(').next().unwrap().to_string(), r));
            }
            states.extend(s.post.rfqs().map(|r| r.state()));
        }
    }
    let mut expected = BTreeSet::new();
    let add = |set: &mut BTreeSet<(String, &'static str)>, k: &str, names: Vec<&'static str>| {
        for n in names {
            set.insert((k.to_string(), n));
        }
    };
    add(
        &mut expected,
        "CreateRfq",
        CreateRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    add(
        &mut expected,
        "QuoteRfq",
        QuoteRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    add(
        &mut expected,
        "CounterRfq",
        CounterRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    add(
        &mut expected,
        "AcceptRfq",
        AcceptRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    add(
        &mut expected,
        "RejectRfq",
        RejectRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    add(
        &mut expected,
        "CancelRfq",
        CancelRfqResult::ALL.iter().map(|r| r.name()).collect(),
    );
    let missing: Vec<_> = expected.difference(&results).collect();
    assert!(missing.is_empty(), "never produced: {missing:?}");
    assert_eq!(
        states.len(),
        RfqState::ALL.len(),
        "states reached: {states:?}"
    );
}
