//! Counter, accept and reject: every result code in validation order and the price-setter rule
//! (task 3.4; Req 7.4, 8.1-8.3, 9.1-9.3, 10.1-10.4; deviations D3-D5).

mod common;

use common::cmd::*;
use rfq_example::domain::*;
use rfq_example::protocol::*;

/// RFQ 1 created by 500 and quoted by 501 at 100.
fn quoted() -> RfqEngine {
    let mut e = engine();
    created(&mut e, 500);
    assert_eq!(run(&mut e, quote(1, 501, 100)), "SUCCESS");
    e
}

type Cmd = fn(i32, i32) -> Command;

fn counter_cmd(id: i32, u: i32) -> Command {
    counter(id, u, 90)
}

const KINDS: [(&str, Cmd); 3] = [
    ("COUNTER", counter_cmd),
    ("ACCEPT", accept),
    ("REJECT", reject),
];

#[test]
fn unknown_user_is_checked_first() {
    for (_, cmd) in KINDS {
        let mut e = engine();
        assert_eq!(run(&mut e, cmd(9, 503)), "UNKNOWN_USER");
    }
}

#[test]
fn unknown_rfq() {
    for (_, cmd) in KINDS {
        let mut e = quoted();
        assert_eq!(run(&mut e, cmd(2, 500)), "UNKNOWN_RFQ");
    }
}

#[test]
fn created_rfq_is_an_invalid_transition_even_for_outsiders() {
    for (_, cmd) in KINDS {
        let mut e = engine();
        created(&mut e, 500);
        assert_eq!(run(&mut e, cmd(1, 500)), "INVALID_TRANSITION");
        assert_eq!(run(&mut e, cmd(1, 502)), "INVALID_TRANSITION");
    }
}

#[test]
fn terminal_rfqs_are_invalid_transitions() {
    for (_, cmd) in KINDS {
        for end in [accept(1, 500), reject(1, 500), cancel(1, 500)] {
            let mut e = quoted();
            assert_eq!(run(&mut e, end), "SUCCESS");
            assert_eq!(run(&mut e, cmd(1, 500)), "INVALID_TRANSITION");
            assert_eq!(run(&mut e, cmd(1, 501)), "INVALID_TRANSITION");
        }
    }
}

#[test]
fn outsiders_are_not_involved() {
    let expected = [
        "CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH",
        "CANNOT_ACCEPT_RFQ_NOT_INVOLVED_WITH",
        "CANNOT_REJECT_RFQ_NOT_INVOLVED_WITH",
    ];
    for ((_, cmd), want) in KINDS.iter().zip(expected) {
        let mut e = quoted();
        assert_eq!(run(&mut e, cmd(1, 502)), want);
    }
}

#[test]
fn responder_cannot_act_on_own_quote() {
    let expected = [
        "CANNOT_COUNTER_OWN_PRICE",
        "CANNOT_ACCEPT_OWN_PRICE",
        "CANNOT_REJECT_OWN_PRICE",
    ];
    for ((_, cmd), want) in KINDS.iter().zip(expected) {
        let mut e = quoted();
        assert_eq!(run(&mut e, cmd(1, 501)), want);
    }
}

#[test]
fn counterer_cannot_act_on_own_counter() {
    // D3/D4/D5: only the other side may counter, accept or reject a counter.
    let expected = [
        "CANNOT_COUNTER_OWN_PRICE",
        "CANNOT_ACCEPT_OWN_PRICE",
        "CANNOT_REJECT_OWN_PRICE",
    ];
    for ((_, cmd), want) in KINDS.iter().zip(expected) {
        let mut e = quoted();
        assert_eq!(run(&mut e, counter(1, 500, 95)), "SUCCESS");
        assert_eq!(run(&mut e, cmd(1, 500)), want);
        assert_eq!(e.rfq(1).unwrap().state(), RfqState::Countered);
    }
}

#[test]
fn alternating_counters_then_accept() {
    // D3: upstream only let the last counterer counter again.
    let mut e = quoted();
    assert_eq!(run(&mut e, counter(1, 500, 95)), "SUCCESS");
    assert_eq!(e.rfq(1).unwrap().price_setter(), 500);
    assert_eq!(run(&mut e, counter(1, 501, 98)), "SUCCESS");
    assert_eq!(e.rfq(1).unwrap().price_setter(), 501);
    assert_eq!(run(&mut e, counter(1, 500, 96)), "SUCCESS");
    assert_eq!(run(&mut e, counter(1, 500, 97)), "CANNOT_COUNTER_OWN_PRICE");
    let r = e.rfq(1).unwrap();
    assert_eq!(
        (r.state(), r.price(), r.last_counter_user()),
        (RfqState::Countered, 96, 500)
    );
    assert_eq!(run(&mut e, accept(1, 501)), "SUCCESS");
    let r = e.rfq(1).unwrap();
    assert_eq!(
        (r.state(), r.closed_by(), r.price()),
        (RfqState::Accepted, 501, 96)
    );
}

#[test]
fn counter_success_effects() {
    let mut e = quoted();
    let fx = e.handle(counter(1, 500, 95), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                CounterRfqConfirmEvent {
                    correlation: corr("counter-1-500"),
                    rfq_id: 1,
                    result: CounterRfqResult::Success
                }
                .into()
            ),
            Effect::Broadcast(
                RfqCounteredEvent {
                    rfq_id: 1,
                    price: 95
                }
                .into()
            ),
        ]
    );
}

#[test]
fn accept_success_effects() {
    let mut e = quoted();
    let fx = e.handle(accept(1, 500), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                AcceptRfqConfirmEvent {
                    correlation: corr("accept-1-500"),
                    rfq_id: 1,
                    result: AcceptRfqResult::Success
                }
                .into()
            ),
            Effect::Broadcast(
                RfqAcceptedEvent {
                    rfq_id: 1,
                    accepted_by_user_id: 500,
                    requester_user_id: 500,
                    responder_user_id: 501,
                    price: 100
                }
                .into()
            ),
            Effect::CancelTimer { correlation_id: 1 },
        ]
    );
    assert_eq!(e.rfq(1).unwrap().state(), RfqState::Accepted);
}

#[test]
fn reject_success_effects_ignore_price() {
    let mut e = quoted();
    assert_eq!(run(&mut e, counter(1, 500, 95)), "SUCCESS");
    let fx = e.handle(reject(1, 501), NOW);
    assert_eq!(
        fx,
        vec![
            Effect::Reply(
                RejectRfqConfirmEvent {
                    correlation: corr("reject-1-501"),
                    rfq_id: 1,
                    result: RejectRfqResult::Success
                }
                .into()
            ),
            Effect::Broadcast(
                RfqRejectedEvent {
                    correlation: corr("create-500"),
                    rfq_id: 1,
                    rejected_by_user_id: 501,
                    requester_user_id: 500,
                    responder_user_id: 501,
                    price: 95
                }
                .into()
            ),
            Effect::CancelTimer { correlation_id: 1 },
        ]
    );
    let r = e.rfq(1).unwrap();
    assert_eq!(
        (r.state(), r.closed_by(), r.price()),
        (RfqState::Rejected, 501, 95)
    );
}

#[test]
fn requester_can_cancel_a_countered_rfq() {
    let mut e = quoted();
    assert_eq!(run(&mut e, counter(1, 500, 95)), "SUCCESS");
    assert_eq!(
        run(&mut e, cancel(1, 501)),
        "CANNOT_CANCEL_USER_NOT_REQUESTER"
    );
    assert_eq!(run(&mut e, cancel(1, 500)), "SUCCESS");
    assert_eq!(e.rfq(1).unwrap().state(), RfqState::Canceled);
}

#[test]
fn only_requester_and_responder_negotiate() {
    // Req 7.4: a third user cannot take part once there is a responder.
    let mut e = quoted();
    assert_eq!(run(&mut e, quote(1, 502, 1)), "ANOTHER_USER_RESPONDED");
    assert_eq!(
        run(&mut e, counter(1, 502, 1)),
        "CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH"
    );
    assert_eq!(e.rfq(1).unwrap().responder(), 501);
}
