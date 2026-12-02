//! Expected confirm result of a command, written from the requirements (Req 6.1-11.1) against a
//! read-only pre-state, independently of the engine's handler code.

use rfq_example::domain::{is_valid_user, Command, RfqEngine, RfqState, NULL_USER};
use rfq_example::protocol::BooleanType;

/// The result name the confirm must carry, or `None` for commands without a result code.
pub fn expected(pre: &RfqEngine, c: &Command, now: i64) -> Option<&'static str> {
    Some(match c {
        Command::AddInstrument(_) => "SUCCESS",
        Command::ListInstruments(_) => return None,
        Command::SetInstrumentEnabledFlag(s) => {
            if pre.instruments().get(&s.cusip).is_some() {
                "SUCCESS"
            } else {
                "ERROR"
            }
        }
        Command::CreateRfq(x) => {
            let instrument = pre.instruments().get(&x.cusip);
            if !is_valid_user(x.requester_user_id) {
                "UNKNOWN_USER"
            } else if instrument.is_none() {
                "UNKNOWN_CUSIP"
            } else if x.expire_time_ms <= now {
                "RFQ_EXPIRES_IN_PAST"
            } else if !instrument.unwrap().enabled {
                "INSTRUMENT_NOT_ENABLED"
            } else if x.quantity < instrument.unwrap().min_size as i64 {
                "INSTRUMENT_MIN_SIZE_NOT_MET"
            } else {
                "SUCCESS"
            }
        }
        Command::QuoteRfq(x) => {
            let rfq = pre.rfq(x.rfq_id);
            let u = x.responder_user_id;
            if !is_valid_user(u) {
                "UNKNOWN_USER"
            } else if rfq.is_none() {
                "UNKNOWN_RFQ"
            } else if rfq.unwrap().responder() != NULL_USER {
                "ANOTHER_USER_RESPONDED"
            } else if rfq.unwrap().requester() == u {
                "CANNOT_QUOTE_OWN_RFQ"
            } else if rfq.unwrap().state() != RfqState::Created {
                "INVALID_TRANSITION"
            } else {
                "SUCCESS"
            }
        }
        Command::CancelRfq(x) => {
            let rfq = pre.rfq(x.rfq_id);
            if !is_valid_user(x.cancel_user_id) {
                "UNKNOWN_USER"
            } else if rfq.is_none() {
                "UNKNOWN_RFQ"
            } else if !matches!(
                rfq.unwrap().state(),
                RfqState::Created | RfqState::Quoted | RfqState::Countered
            ) {
                "INVALID_TRANSITION"
            } else if rfq.unwrap().requester() != x.cancel_user_id {
                "CANNOT_CANCEL_USER_NOT_REQUESTER"
            } else {
                "SUCCESS"
            }
        }
        Command::CounterRfq(x) => negotiation(pre, x.rfq_id, x.counter_user_id, "COUNTER"),
        Command::AcceptRfq(x) => negotiation(pre, x.rfq_id, x.accept_user_id, "ACCEPT"),
        Command::RejectRfq(x) => negotiation(pre, x.rfq_id, x.responder_user_id, "REJECT"),
    })
}

fn negotiation(pre: &RfqEngine, id: i32, u: i32, verb: &str) -> &'static str {
    let rfq = pre.rfq(id);
    if !is_valid_user(u) {
        return "UNKNOWN_USER";
    }
    let Some(rfq) = rfq else {
        return "UNKNOWN_RFQ";
    };
    if !matches!(rfq.state(), RfqState::Quoted | RfqState::Countered) {
        return "INVALID_TRANSITION";
    }
    if u != rfq.requester() && u != rfq.responder() {
        return match verb {
            "COUNTER" => "CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH",
            "ACCEPT" => "CANNOT_ACCEPT_RFQ_NOT_INVOLVED_WITH",
            _ => "CANNOT_REJECT_RFQ_NOT_INVOLVED_WITH",
        };
    }
    // The current price belongs to the last counterer, or the responder before any counter.
    let setter = if rfq.state() == RfqState::Countered {
        rfq.last_counter_user()
    } else {
        rfq.responder()
    };
    if u == setter {
        return match verb {
            "COUNTER" => "CANNOT_COUNTER_OWN_PRICE",
            "ACCEPT" => "CANNOT_ACCEPT_OWN_PRICE",
            _ => "CANNOT_REJECT_OWN_PRICE",
        };
    }
    "SUCCESS"
}

/// `enabled` flag of a command's boolean.
pub fn is_true(b: BooleanType) -> bool {
    b == BooleanType::True
}
