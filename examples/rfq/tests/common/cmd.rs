//! Builders for commands and expected messages used by engine and service tests.

use rfq_example::domain::{Command, Effect};
use rfq_example::protocol::*;

pub fn corr(s: &str) -> Correlation {
    Correlation::new(s).unwrap()
}

pub fn cusip(s: &str) -> Cusip {
    Cusip::new(s).unwrap()
}

pub fn flag(b: bool) -> BooleanType {
    if b {
        BooleanType::True
    } else {
        BooleanType::False
    }
}

pub fn add_instrument(c: &str, enabled: bool, min_size: i32) -> Command {
    Command::AddInstrument(AddInstrument {
        correlation: corr(&format!("add-{c}")),
        cusip: cusip(c),
        enabled: flag(enabled),
        min_size,
    })
}

pub fn set_enabled(c: &str, enabled: bool) -> Command {
    Command::SetInstrumentEnabledFlag(SetInstrumentEnabledFlag {
        correlation: corr(&format!("set-{c}")),
        cusip: cusip(c),
        enabled: flag(enabled),
    })
}

pub fn list() -> Command {
    Command::ListInstruments(ListInstrumentsCommand {
        correlation: corr("list"),
    })
}

/// The only message of a single-`Reply` effect list.
pub fn only_reply(effects: &[Effect]) -> &Message {
    match effects {
        [Effect::Reply(m)] => m,
        other => panic!("expected a single reply, got {other:?}"),
    }
}

pub const NOW: i64 = 1_000_000;
pub const EXPIRY: i64 = NOW + 30_000;

pub fn create(user: i32, c: &str, quantity: i64, expire_time_ms: i64) -> Command {
    Command::CreateRfq(CreateRfqCommand {
        correlation: corr(&format!("create-{user}")),
        expire_time_ms,
        quantity,
        requester_side: Side::Buy,
        cusip: cusip(c),
        requester_user_id: user,
    })
}

pub fn quote(rfq_id: i32, user: i32, price: i64) -> Command {
    Command::QuoteRfq(QuoteRfqCommand {
        correlation: corr(&format!("quote-{rfq_id}-{user}")),
        rfq_id,
        responder_user_id: user,
        price,
    })
}

pub fn cancel(rfq_id: i32, user: i32) -> Command {
    Command::CancelRfq(CancelRfqCommand {
        correlation: corr(&format!("cancel-{rfq_id}-{user}")),
        rfq_id,
        cancel_user_id: user,
    })
}

/// An engine with instruments AAA (enabled, min 10) and OFF (disabled, min 10).
pub fn engine() -> rfq_example::domain::RfqEngine {
    let mut e = rfq_example::domain::RfqEngine::new();
    e.handle(add_instrument("AAA", true, 10), 0);
    e.handle(add_instrument("OFF", false, 10), 0);
    e
}

/// Creates an RFQ on AAA by `user` and returns its id.
pub fn created(e: &mut rfq_example::domain::RfqEngine, user: i32) -> i32 {
    let fx = e.handle(create(user, "AAA", 100, EXPIRY), NOW);
    match &fx[0] {
        Effect::Reply(Message::CreateRfqConfirmEvent(c)) => {
            assert_eq!(c.result, CreateRfqResult::Success, "{fx:?}");
            c.rfq_id
        }
        other => panic!("{other:?}"),
    }
}
