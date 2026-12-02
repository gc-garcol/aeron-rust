//! The RFQ engine: applies commands and timer events to the state and returns [`Effect`]s.

use std::collections::BTreeMap;

use super::{is_valid_user, Instrument, Instruments, Rfq, RfqState};
use crate::protocol::{
    AddInstrument, AddInstrumentResult, BooleanType, CancelRfqCommand, CancelRfqConfirmEvent,
    CancelRfqResult, CreateRfqCommand, CreateRfqConfirmEvent, CreateRfqResult, InstrumentEntry,
    InstrumentsList, ListInstrumentsCommand, Message, QuoteRfqCommand, QuoteRfqConfirmEvent,
    QuoteRfqResult, RequestResult, RfqCanceledEvent, RfqCreatedEvent, RfqQuotedEvent,
    SetInstrumentEnabledFlag, SetInstrumentEnabledFlagResult,
};

/// rfq id sent in a confirm when the command failed.
pub const FAILED_RFQ_ID: i32 = -1;

/// Timer correlation id of an RFQ's expiry timer: the rfq id (design decision C4).
pub fn expiry_timer_id(rfq_id: i32) -> i64 {
    rfq_id as i64
}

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
    CreateRfq(CreateRfqCommand),
    QuoteRfq(QuoteRfqCommand),
    CancelRfq(CancelRfqCommand),
}

impl Command {
    /// The command carried by `m`, or `None` for messages that are not commands (Req 3.2, 5.6).
    pub fn from_message(m: Message) -> Option<Command> {
        Some(match m {
            Message::AddInstrument(c) => Command::AddInstrument(c),
            Message::SetInstrumentEnabledFlag(c) => Command::SetInstrumentEnabledFlag(c),
            Message::ListInstrumentsCommand(c) => Command::ListInstruments(c),
            Message::CreateRfqCommand(c) => Command::CreateRfq(c),
            Message::QuoteRfqCommand(c) => Command::QuoteRfq(c),
            Message::CancelRfqCommand(c) => Command::CancelRfq(c),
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
        match command {
            Command::AddInstrument(c) => self.add_instrument(c),
            Command::SetInstrumentEnabledFlag(c) => self.set_instrument_enabled(c),
            Command::ListInstruments(c) => self.list_instruments(c),
            Command::CreateRfq(c) => self.create_rfq(c, now_ms),
            Command::QuoteRfq(c) => self.quote_rfq(c),
            Command::CancelRfq(c) => self.cancel_rfq(c),
        }
    }

    /// Req 6: validate in order, then create, confirm, broadcast and schedule expiry.
    fn create_rfq(&mut self, c: CreateRfqCommand, now_ms: i64) -> Vec<Effect> {
        let fail = |result| {
            vec![Effect::Reply(
                CreateRfqConfirmEvent {
                    correlation: c.correlation.clone(),
                    rfq_id: FAILED_RFQ_ID,
                    result,
                }
                .into(),
            )]
        };
        if !is_valid_user(c.requester_user_id) {
            return fail(CreateRfqResult::UnknownUser);
        }
        let Some(instrument) = self.instruments.get(&c.cusip) else {
            return fail(CreateRfqResult::UnknownCusip);
        };
        if c.expire_time_ms <= now_ms {
            return fail(CreateRfqResult::RfqExpiresInPast);
        }
        if !instrument.enabled {
            return fail(CreateRfqResult::InstrumentNotEnabled);
        }
        if c.quantity < instrument.min_size as i64 {
            return fail(CreateRfqResult::InstrumentMinSizeNotMet);
        }
        let id = self.last_rfq_id + 1;
        self.last_rfq_id = id;
        let rfq = Rfq::new(
            id,
            c.correlation.clone(),
            c.expire_time_ms,
            c.quantity,
            c.requester_side,
            c.cusip.clone(),
            c.requester_user_id,
        );
        self.rfqs.insert(id, rfq);
        vec![
            Effect::Reply(
                CreateRfqConfirmEvent {
                    correlation: c.correlation,
                    rfq_id: id,
                    result: CreateRfqResult::Success,
                }
                .into(),
            ),
            Effect::Broadcast(
                RfqCreatedEvent {
                    cusip: c.cusip,
                    expire_time_ms: c.expire_time_ms,
                    quantity: c.quantity,
                    requester_side: c.requester_side,
                    rfq_id: id,
                }
                .into(),
            ),
            Effect::ScheduleTimer {
                correlation_id: expiry_timer_id(id),
                deadline_ms: c.expire_time_ms,
            },
        ]
    }

    /// Req 7: the first responder to quote gets exclusive rights to the RFQ.
    fn quote_rfq(&mut self, c: QuoteRfqCommand) -> Vec<Effect> {
        let fail = |result| {
            vec![Effect::Reply(
                QuoteRfqConfirmEvent {
                    correlation: c.correlation.clone(),
                    rfq_id: FAILED_RFQ_ID,
                    result,
                }
                .into(),
            )]
        };
        let user = c.responder_user_id;
        if !is_valid_user(user) {
            return fail(QuoteRfqResult::UnknownUser);
        }
        let Some(rfq) = self.rfqs.get_mut(&c.rfq_id) else {
            return fail(QuoteRfqResult::UnknownRfq);
        };
        if rfq.has_responder() {
            return fail(QuoteRfqResult::AnotherUserResponded);
        }
        if rfq.requester == user {
            return fail(QuoteRfqResult::CannotQuoteOwnRfq);
        }
        if !rfq.transition(RfqState::Quoted) {
            return fail(QuoteRfqResult::InvalidTransition);
        }
        rfq.responder = user;
        rfq.price = c.price;
        vec![
            Effect::Reply(
                QuoteRfqConfirmEvent {
                    correlation: c.correlation.clone(),
                    rfq_id: rfq.id,
                    result: QuoteRfqResult::Success,
                }
                .into(),
            ),
            Effect::Broadcast(
                RfqQuotedEvent {
                    correlation: c.correlation,
                    rfq_id: rfq.id,
                    price: rfq.price,
                    requester_user_id: rfq.requester,
                    responder_user_id: rfq.responder,
                }
                .into(),
            ),
        ]
    }

    /// Req 11: only the requester cancels, while the RFQ is live.
    fn cancel_rfq(&mut self, c: CancelRfqCommand) -> Vec<Effect> {
        let fail = |result| {
            vec![Effect::Reply(
                CancelRfqConfirmEvent {
                    correlation: c.correlation.clone(),
                    rfq_id: FAILED_RFQ_ID,
                    result,
                }
                .into(),
            )]
        };
        let user = c.cancel_user_id;
        if !is_valid_user(user) {
            return fail(CancelRfqResult::UnknownUser);
        }
        let Some(rfq) = self.rfqs.get_mut(&c.rfq_id) else {
            return fail(CancelRfqResult::UnknownRfq);
        };
        if !rfq.state.can_transition(RfqState::Canceled) {
            return fail(CancelRfqResult::InvalidTransition);
        }
        if rfq.requester != user {
            return fail(CancelRfqResult::CannotCancelUserNotRequester);
        }
        rfq.transition(RfqState::Canceled);
        let mut effects = vec![Effect::Reply(
            CancelRfqConfirmEvent {
                correlation: c.correlation,
                rfq_id: rfq.id,
                result: CancelRfqResult::Success,
            }
            .into(),
        )];
        effects.extend(canceled_effects(rfq));
        effects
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

/// Broadcast and timer cancel for an RFQ that was just canceled.
fn canceled_effects(rfq: &Rfq) -> [Effect; 2] {
    [
        Effect::Broadcast(
            RfqCanceledEvent {
                rfq_id: rfq.id,
                requester_user_id: rfq.requester,
                responder_user_id: rfq.responder,
            }
            .into(),
        ),
        Effect::CancelTimer {
            correlation_id: expiry_timer_id(rfq.id),
        },
    ]
}
