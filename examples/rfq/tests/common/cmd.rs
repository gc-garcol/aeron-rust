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
