//! Expiry timers and the disable-instrument cascade (task 3.5; Req 5.4, 12.1-12.5; D2, D11).

mod common;

use common::cmd::*;
use rfq_example::domain::*;
use rfq_example::protocol::*;

fn expired_event(id: i32, requester: i32, responder: i32) -> Effect {
    Effect::Broadcast(
        RfqExpiredEvent {
            rfq_id: id,
            requester_user_id: requester,
            responder_user_id: responder,
        }
        .into(),
    )
}

#[test]
fn create_schedules_a_timer_keyed_by_rfq_id() {
    let mut e = engine();
    created(&mut e, 500);
    let fx = e.handle(create(501, "AAA", 10, EXPIRY + 5), NOW);
    assert_eq!(
        fx.last(),
        Some(&Effect::ScheduleTimer {
            correlation_id: expiry_timer_id(2),
            deadline_ms: EXPIRY + 5
        })
    );
    assert_eq!(expiry_timer_id(2), 2);
}

#[test]
fn expires_from_created() {
    let mut e = engine();
    created(&mut e, 500);
    assert_eq!(e.on_timer(1), vec![expired_event(1, 500, NULL_USER)]);
    assert_eq!(e.rfq(1).unwrap().state(), RfqState::Expired);
}

#[test]
fn expires_from_quoted_and_countered() {
    let mut e = engine();
    created(&mut e, 500);
    created(&mut e, 500);
    run(&mut e, quote(1, 501, 10));
    run(&mut e, quote(2, 502, 10));
    run(&mut e, counter(2, 500, 9));
    assert_eq!(e.on_timer(1), vec![expired_event(1, 500, 501)]);
    assert_eq!(e.on_timer(2), vec![expired_event(2, 500, 502)]);
    assert!(e.rfqs().all(|r| r.state() == RfqState::Expired));
}

#[test]
fn timer_on_terminal_rfq_is_a_silent_no_op() {
    for end in [accept(1, 500), reject(1, 500), cancel(1, 500)] {
        let mut e = engine();
        created(&mut e, 500);
        run(&mut e, quote(1, 501, 10));
        assert_eq!(run(&mut e, end), "SUCCESS");
        let before = e.clone();
        assert_eq!(e.on_timer(1), vec![]);
        assert_eq!(e, before);
    }
    let mut e = engine();
    created(&mut e, 500);
    e.on_timer(1);
    let before = e.clone();
    assert_eq!(e.on_timer(1), vec![]);
    assert_eq!(e, before);
}

#[test]
fn unknown_timer_is_a_diagnostic() {
    let mut e = engine();
    created(&mut e, 500);
    let before = e.clone();
    for id in [0, 2, -1, i64::MAX, i64::from(i32::MAX) + 1] {
        let fx = e.on_timer(id);
        assert!(matches!(fx.as_slice(), [Effect::Diagnostic(_)]), "{fx:?}");
        assert_eq!(e, before);
    }
}

#[test]
fn every_terminal_path_except_expiry_cancels_the_timer() {
    let cancel_timer = Effect::CancelTimer { correlation_id: 1 };
    for end in [accept(1, 500), reject(1, 500), cancel(1, 500)] {
        let mut e = engine();
        created(&mut e, 500);
        run(&mut e, quote(1, 501, 10));
        let fx = e.handle(end, NOW);
        assert_eq!(fx.last(), Some(&cancel_timer));
        assert_eq!(fx.iter().filter(|f| **f == cancel_timer).count(), 1);
    }
    let mut e = engine();
    created(&mut e, 500);
    let fx = e.on_timer(1);
    assert!(!fx.contains(&cancel_timer));
}

#[test]
fn disabling_cancels_live_rfqs_on_that_cusip_in_id_order() {
    let mut e = engine();
    e.handle(add_instrument("BBB", true, 1), 0);
    created(&mut e, 500); // 1: CREATED on AAA
    run(&mut e, create(501, "BBB", 5, EXPIRY)); // 2: on BBB
    created(&mut e, 501); // 3: QUOTED on AAA
    run(&mut e, quote(3, 502, 10));
    created(&mut e, 502); // 4: ACCEPTED on AAA
    run(&mut e, quote(4, 500, 10));
    run(&mut e, accept(4, 502));
    created(&mut e, 500); // 5: COUNTERED on AAA
    run(&mut e, quote(5, 501, 10));
    run(&mut e, counter(5, 500, 9));
    let fx = e.handle(set_enabled("AAA", false), NOW);
    let canceled = |id, req, resp| {
        [
            Effect::Broadcast(
                RfqCanceledEvent {
                    rfq_id: id,
                    requester_user_id: req,
                    responder_user_id: resp,
                }
                .into(),
            ),
            Effect::CancelTimer {
                correlation_id: id as i64,
            },
        ]
    };
    let mut expected = vec![Effect::Reply(
        SetInstrumentEnabledFlagResult {
            correlation: corr("set-AAA"),
            result: RequestResult::Success,
        }
        .into(),
    )];
    expected.extend(canceled(1, 500, NULL_USER));
    expected.extend(canceled(3, 501, 502));
    expected.extend(canceled(5, 500, 501));
    assert_eq!(fx, expected);
    let states: Vec<RfqState> = e.rfqs().map(Rfq::state).collect();
    use RfqState::*;
    assert_eq!(states, [Canceled, Created, Canceled, Accepted, Canceled]);
}

#[test]
fn re_disabling_and_enabling_cancel_nothing() {
    let mut e = engine();
    created(&mut e, 500);
    e.handle(set_enabled("AAA", false), NOW);
    let fx = e.handle(set_enabled("AAA", false), NOW);
    assert_eq!(fx.len(), 1);
    let fx = e.handle(set_enabled("AAA", true), NOW);
    assert_eq!(fx.len(), 1);
    created(&mut e, 500);
    let fx = e.handle(set_enabled("AAA", true), NOW);
    assert_eq!(fx.len(), 1);
    assert_eq!(e.rfq(2).unwrap().state(), RfqState::Created);
}

#[test]
fn disabled_instrument_rejects_new_rfqs() {
    let mut e = engine();
    e.handle(set_enabled("AAA", false), NOW);
    assert_eq!(
        run(&mut e, create(500, "AAA", 100, EXPIRY)),
        "INSTRUMENT_NOT_ENABLED"
    );
}
