//! Create, quote and cancel: every result code in validation order (task 3.3; Req 4.2,
//! 6.1-6.5, 7.1-7.3, 11.1-11.3; deviations D6-D8).

mod common;

use common::cmd::*;
use rfq_example::domain::*;
use rfq_example::protocol::*;

fn create_result(fx: &[Effect]) -> (i32, CreateRfqResult) {
    match only_reply(fx) {
        Message::CreateRfqConfirmEvent(c) => (c.rfq_id, c.result),
        m => panic!("{m:?}"),
    }
}

/// Runs a failing command and checks: one reply with rfq id -1, state unchanged.
fn failing<R>(
    e: &mut RfqEngine,
    c: Command,
    now: i64,
    extract: impl Fn(&Message) -> (i32, R),
) -> R {
    let before = e.clone();
    let fx = e.handle(c, now);
    assert_eq!(*e, before, "state changed on failure");
    let (id, r) = extract(only_reply(&fx));
    assert_eq!(id, FAILED_RFQ_ID);
    r
}

fn create_r(m: &Message) -> (i32, CreateRfqResult) {
    match m {
        Message::CreateRfqConfirmEvent(c) => (c.rfq_id, c.result),
        m => panic!("{m:?}"),
    }
}

fn quote_r(m: &Message) -> (i32, QuoteRfqResult) {
    match m {
        Message::QuoteRfqConfirmEvent(c) => (c.rfq_id, c.result),
        m => panic!("{m:?}"),
    }
}

fn cancel_r(m: &Message) -> (i32, CancelRfqResult) {
    match m {
        Message::CancelRfqConfirmEvent(c) => (c.rfq_id, c.result),
        m => panic!("{m:?}"),
    }
}

// ---- create (Req 6.1) ----

#[test]
fn create_unknown_user_is_checked_first() {
    let mut e = engine();
    // Every later check would fail too.
    let r = failing(&mut e, create(499, "NOPE", 0, NOW), NOW, create_r);
    assert_eq!(r, CreateRfqResult::UnknownUser);
}

#[test]
fn create_unknown_cusip_before_expiry() {
    let mut e = engine();
    let r = failing(&mut e, create(500, "NOPE", 0, NOW - 1), NOW, create_r);
    assert_eq!(r, CreateRfqResult::UnknownCusip);
}

#[test]
fn create_expiry_in_past_before_enabled_and_min_size() {
    let mut e = engine();
    for expiry in [NOW, NOW - 1, i64::MIN] {
        let r = failing(&mut e, create(500, "OFF", 0, expiry), NOW, create_r);
        assert_eq!(r, CreateRfqResult::RfqExpiresInPast);
    }
}

#[test]
fn create_not_enabled_before_min_size() {
    let mut e = engine();
    let r = failing(&mut e, create(500, "OFF", 0, EXPIRY), NOW, create_r);
    assert_eq!(r, CreateRfqResult::InstrumentNotEnabled);
}

#[test]
fn create_min_size_not_met() {
    let mut e = engine();
    let r = failing(&mut e, create(500, "AAA", 9, EXPIRY), NOW, create_r);
    assert_eq!(r, CreateRfqResult::InstrumentMinSizeNotMet);
    // Exactly the minimum is enough.
    let fx = e.handle(create(500, "AAA", 10, EXPIRY), NOW);
    assert_eq!(create_result(&fx[..1]), (1, CreateRfqResult::Success));
}

#[test]
fn create_success_effects_and_state() {
    let mut e = engine();
    let c = CreateRfqCommand {
        correlation: corr("my-create"),
        expire_time_ms: NOW + 1,
        quantity: 100,
        requester_side: Side::Sell,
        cusip: cusip("AAA"),
        requester_user_id: 502,
    };
    let fx = e.handle(Command::CreateRfq(c.clone()), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                CreateRfqConfirmEvent {
                    correlation: corr("my-create"),
                    rfq_id: 1,
                    result: CreateRfqResult::Success
                }
                .into()
            ),
            Effect::Broadcast(
                RfqCreatedEvent {
                    cusip: cusip("AAA"),
                    expire_time_ms: NOW + 1,
                    quantity: 100,
                    requester_side: Side::Sell,
                    rfq_id: 1
                }
                .into()
            ),
            Effect::ScheduleTimer {
                correlation_id: 1,
                deadline_ms: NOW + 1
            },
        ]
    );
    let r = e.rfq(1).unwrap();
    assert_eq!(r.state(), RfqState::Created);
    assert_eq!(r.requester(), 502);
    assert_eq!(r.correlation(), &corr("my-create"));
    assert_eq!(r.side(), Side::Sell);
    assert_eq!(r.quantity(), 100);
    assert_eq!(r.expire_time_ms(), NOW + 1);
    assert_eq!(r.responder(), NULL_USER);
    assert_eq!(r.price(), NULL_PRICE);
    assert_eq!(e.last_rfq_id(), 1);
}

#[test]
fn ids_start_at_one_and_failures_consume_none() {
    let mut e = engine();
    assert_eq!(e.last_rfq_id(), 0);
    assert_eq!(created(&mut e, 500), 1);
    e.handle(create(499, "AAA", 100, EXPIRY), NOW);
    e.handle(create(500, "AAA", 1, EXPIRY), NOW);
    assert_eq!(created(&mut e, 501), 2);
    assert_eq!(created(&mut e, 500), 3);
    let ids: Vec<i32> = e.rfqs().map(Rfq::id).collect();
    assert_eq!(ids, [1, 2, 3]);
}

// ---- quote (Req 7.1) ----

#[test]
fn quote_unknown_user_first() {
    let mut e = engine();
    let r = failing(&mut e, quote(42, 503, 1), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::UnknownUser);
}

#[test]
fn quote_unknown_rfq() {
    let mut e = engine();
    created(&mut e, 500);
    for id in [0, 2, -1, i32::MAX] {
        let r = failing(&mut e, quote(id, 501, 1), NOW, quote_r);
        assert_eq!(r, QuoteRfqResult::UnknownRfq);
    }
}

#[test]
fn quote_another_user_responded_before_own_rfq_check() {
    let mut e = engine();
    let id = created(&mut e, 500);
    e.handle(quote(id, 501, 100), NOW);
    let r = failing(&mut e, quote(id, 502, 99), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::AnotherUserResponded);
    // The requester too gets ANOTHER_USER_RESPONDED: that check comes first.
    let r = failing(&mut e, quote(id, 500, 99), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::AnotherUserResponded);
}

#[test]
fn quote_own_rfq_before_transition_check() {
    let mut e = engine();
    let id = created(&mut e, 500);
    let r = failing(&mut e, quote(id, 500, 1), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::CannotQuoteOwnRfq);
    e.handle(cancel(id, 500), NOW);
    let r = failing(&mut e, quote(id, 500, 1), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::CannotQuoteOwnRfq);
}

#[test]
fn quote_on_canceled_rfq_is_invalid_transition() {
    let mut e = engine();
    let id = created(&mut e, 500);
    e.handle(cancel(id, 500), NOW);
    let r = failing(&mut e, quote(id, 501, 1), NOW, quote_r);
    assert_eq!(r, QuoteRfqResult::InvalidTransition);
}

#[test]
fn quote_success_broadcasts_real_user_ids() {
    let mut e = engine();
    let id = created(&mut e, 500);
    let fx = e.handle(quote(id, 501, 12_345), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                QuoteRfqConfirmEvent {
                    correlation: corr("quote-1-501"),
                    rfq_id: id,
                    result: QuoteRfqResult::Success
                }
                .into()
            ),
            // D6: upstream put the rfq id in both user id fields.
            Effect::Broadcast(
                RfqQuotedEvent {
                    correlation: corr("quote-1-501"),
                    rfq_id: id,
                    price: 12_345,
                    requester_user_id: 500,
                    responder_user_id: 501
                }
                .into()
            ),
        ]
    );
    let r = e.rfq(id).unwrap();
    assert_eq!(r.state(), RfqState::Quoted);
    assert_eq!(r.responder(), 501);
    assert_eq!(r.price(), 12_345);
    assert_eq!(r.price_setter(), 501);
}

// ---- cancel (Req 11.1) ----

#[test]
fn cancel_unknown_user_first() {
    // D7: upstream did not check the user.
    let mut e = engine();
    let id = created(&mut e, 500);
    let r = failing(&mut e, cancel(id, 499), NOW, cancel_r);
    assert_eq!(r, CancelRfqResult::UnknownUser);
}

#[test]
fn cancel_unknown_rfq() {
    let mut e = engine();
    let r = failing(&mut e, cancel(1, 500), NOW, cancel_r);
    assert_eq!(r, CancelRfqResult::UnknownRfq);
}

#[test]
fn cancel_invalid_transition_before_requester_check() {
    let mut e = engine();
    let id = created(&mut e, 500);
    e.handle(cancel(id, 500), NOW);
    let r = failing(&mut e, cancel(id, 500), NOW, cancel_r);
    assert_eq!(r, CancelRfqResult::InvalidTransition);
    let r = failing(&mut e, cancel(id, 501), NOW, cancel_r);
    assert_eq!(r, CancelRfqResult::InvalidTransition);
}

#[test]
fn cancel_by_other_user_is_refused() {
    let mut e = engine();
    let id = created(&mut e, 500);
    e.handle(quote(id, 501, 10), NOW);
    for u in [501, 502] {
        let r = failing(&mut e, cancel(id, u), NOW, cancel_r);
        assert_eq!(r, CancelRfqResult::CannotCancelUserNotRequester);
    }
}

#[test]
fn cancel_from_created_effects() {
    let mut e = engine();
    let id = created(&mut e, 500);
    let fx = e.handle(cancel(id, 500), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                CancelRfqConfirmEvent {
                    correlation: corr("cancel-1-500"),
                    rfq_id: id,
                    result: CancelRfqResult::Success
                }
                .into()
            ),
            Effect::Broadcast(
                RfqCanceledEvent {
                    rfq_id: id,
                    requester_user_id: 500,
                    responder_user_id: NULL_USER
                }
                .into()
            ),
            Effect::CancelTimer { correlation_id: 1 },
        ]
    );
    assert_eq!(e.rfq(id).unwrap().state(), RfqState::Canceled);
}

#[test]
fn cancel_from_quoted_is_allowed() {
    // D8: follows the upstream code, not the tutorial text.
    let mut e = engine();
    let id = created(&mut e, 500);
    e.handle(quote(id, 501, 10), NOW);
    let fx = e.handle(cancel(id, 500), NOW);
    assert_eq!(
        fx[1],
        Effect::Broadcast(
            RfqCanceledEvent {
                rfq_id: id,
                requester_user_id: 500,
                responder_user_id: 501
            }
            .into()
        )
    );
    assert_eq!(e.rfq(id).unwrap().state(), RfqState::Canceled);
}
