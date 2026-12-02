//! The RFQ engine: applies commands and timer events to the state and returns [`Effect`]s.

use std::collections::BTreeMap;

use super::{Instrument, Instruments, Rfq};
use crate::protocol::{
    AddInstrument, AddInstrumentResult, BooleanType, InstrumentEntry, InstrumentsList,
    ListInstrumentsCommand, Message, RequestResult, SetInstrumentEnabledFlag,
    SetInstrumentEnabledFlagResult,
};

/// An output of the engine, applied by the clustered service in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Send to the session that sent the command only.
    Reply(Message),
    /// Send to every open session.
    Broadcast(Message),
    /// Schedule (or reschedule) a cluster timer.
    ScheduleTimer {
        correlation_id: i64,
        deadline_ms: i64,
    },
    /// Cancel a cluster timer.
    CancelTimer { correlation_id: i64 },
    /// Something worth logging; never accompanies a state change.
    Diagnostic(String),
}

/// An inbound command the engine handles (Req 3.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    AddInstrument(AddInstrument),
    SetInstrumentEnabledFlag(SetInstrumentEnabledFlag),
    ListInstruments(ListInstrumentsCommand),
}

impl Command {
    /// The command carried by `m`, or `None` for messages that are not commands (Req 3.2, 5.6).
    pub fn from_message(m: Message) -> Option<Command> {
        Some(match m {
            Message::AddInstrument(c) => Command::AddInstrument(c),
            Message::SetInstrumentEnabledFlag(c) => Command::SetInstrumentEnabledFlag(c),
            Message::ListInstrumentsCommand(c) => Command::ListInstruments(c),
            _ => return None,
        })
    }
}

/// All replicated RFQ state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RfqEngine {
    pub(crate) instruments: Instruments,
    pub(crate) rfqs: BTreeMap<i32, Rfq>,
    pub(crate) last_rfq_id: i32,
}

impl RfqEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn instruments(&self) -> &Instruments {
        &self.instruments
    }

    pub fn rfq(&self, id: i32) -> Option<&Rfq> {
        self.rfqs.get(&id)
    }

    /// RFQs in ascending id order.
    pub fn rfqs(&self) -> impl Iterator<Item = &Rfq> {
        self.rfqs.values()
    }

    /// The id of the last RFQ created (0 before the first).
    pub fn last_rfq_id(&self) -> i32 {
        self.last_rfq_id
    }

    /// Applies `command` at cluster time `now_ms`.
    pub fn handle(&mut self, command: Command, now_ms: i64) -> Vec<Effect> {
        let _ = now_ms;
        match command {
            Command::AddInstrument(c) => self.add_instrument(c),
            Command::SetInstrumentEnabledFlag(c) => self.set_instrument_enabled(c),
            Command::ListInstruments(c) => self.list_instruments(c),
        }
    }

    fn add_instrument(&mut self, c: AddInstrument) -> Vec<Effect> {
        self.instruments.add(Instrument {
            cusip: c.cusip,
            enabled: c.enabled == BooleanType::True,
            min_size: c.min_size,
        });
        vec![Effect::Reply(
            AddInstrumentResult {
                correlation: c.correlation,
                result: RequestResult::Success,
            }
            .into(),
        )]
    }

    fn set_instrument_enabled(&mut self, c: SetInstrumentEnabledFlag) -> Vec<Effect> {
        let enabled = c.enabled == BooleanType::True;
        let found = self.instruments.set_enabled(&c.cusip, enabled);
        vec![Effect::Reply(
            SetInstrumentEnabledFlagResult {
                correlation: c.correlation,
                result: if found {
                    RequestResult::Success
                } else {
                    RequestResult::Error
                },
            }
            .into(),
        )]
    }

    fn list_instruments(&self, c: ListInstrumentsCommand) -> Vec<Effect> {
        let values = self
            .instruments
            .iter()
            .map(|i| InstrumentEntry {
                cusip: i.cusip.clone(),
                enabled: if i.enabled {
                    BooleanType::True
                } else {
                    BooleanType::False
                },
                min_size: i.min_size,
            })
            .collect();
        vec![Effect::Reply(
            InstrumentsList {
                correlation: c.correlation,
                values,
            }
            .into(),
        )]
    }
}
