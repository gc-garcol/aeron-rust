//! proptest generators for every RFQ message, and a schema-name view of message fields.

use proptest::prelude::*;
use proptest::strategy::{BoxedStrategy, Union};
use rfq_example::protocol::*;

pub fn correlation() -> impl Strategy<Value = Correlation> {
    "[ -~]{0,36}".prop_map(|s| Correlation::new(&s).unwrap())
}

pub fn cusip() -> impl Strategy<Value = Cusip> {
    "[ -~]{0,9}".prop_map(|s| Cusip::new(&s).unwrap())
}

fn pick<T: Copy + std::fmt::Debug + 'static>(all: &'static [T]) -> impl Strategy<Value = T> {
    proptest::sample::select(all)
}

pub fn boolean() -> impl Strategy<Value = BooleanType> {
    pick(BooleanType::ALL)
}

pub fn side() -> impl Strategy<Value = Side> {
    pick(Side::ALL)
}

pub fn instrument_entry() -> impl Strategy<Value = InstrumentEntry> {
    (cusip(), boolean(), any::<i32>()).prop_map(|(cusip, enabled, min_size)| InstrumentEntry {
        cusip,
        enabled,
        min_size,
    })
}

macro_rules! confirm {
    ($t:ident, $r:ident) => {
        (correlation(), any::<i32>(), pick($r::ALL))
            .prop_map(|(correlation, rfq_id, result)| {
                Message::from($t {
                    correlation,
                    rfq_id,
                    result,
                })
            })
            .boxed()
    };
}

/// Any of the 28 messages with arbitrary valid field values.
pub fn message() -> BoxedStrategy<Message> {
    let i32s = any::<i32>;
    let i64s = any::<i64>;
    let arms: Vec<BoxedStrategy<Message>> = vec![
        (cusip(), boolean(), i32s())
            .prop_map(|(cusip, enabled, min_size)| {
                InstrumentRecord {
                    cusip,
                    enabled,
                    min_size,
                }
                .into()
            })
            .boxed(),
        (correlation(), cusip(), boolean(), i32s())
            .prop_map(|(correlation, cusip, enabled, min_size)| {
                AddInstrument {
                    correlation,
                    cusip,
                    enabled,
                    min_size,
                }
                .into()
            })
            .boxed(),
        (correlation(), cusip(), boolean())
            .prop_map(|(correlation, cusip, enabled)| {
                SetInstrumentEnabledFlag {
                    correlation,
                    cusip,
                    enabled,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s())
            .prop_map(|(correlation, rfq_id, accept_user_id)| {
                AcceptRfqCommand {
                    correlation,
                    rfq_id,
                    accept_user_id,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s())
            .prop_map(|(correlation, rfq_id, cancel_user_id)| {
                CancelRfqCommand {
                    correlation,
                    rfq_id,
                    cancel_user_id,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s(), i64s())
            .prop_map(|(correlation, rfq_id, counter_user_id, price)| {
                CounterRfqCommand {
                    correlation,
                    rfq_id,
                    counter_user_id,
                    price,
                }
                .into()
            })
            .boxed(),
        (correlation(), i64s(), i64s(), side(), cusip(), i32s())
            .prop_map(
                |(
                    correlation,
                    expire_time_ms,
                    quantity,
                    requester_side,
                    cusip,
                    requester_user_id,
                )| {
                    CreateRfqCommand {
                        correlation,
                        expire_time_ms,
                        quantity,
                        requester_side,
                        cusip,
                        requester_user_id,
                    }
                    .into()
                },
            )
            .boxed(),
        (correlation(), i32s())
            .prop_map(|(correlation, user_id)| {
                DisconnectRfqUserCommand {
                    correlation,
                    user_id,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s(), i64s())
            .prop_map(|(correlation, rfq_id, responder_user_id, price)| {
                QuoteRfqCommand {
                    correlation,
                    rfq_id,
                    responder_user_id,
                    price,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s(), i64s())
            .prop_map(|(correlation, rfq_id, responder_user_id, price)| {
                RejectRfqCommand {
                    correlation,
                    rfq_id,
                    responder_user_id,
                    price,
                }
                .into()
            })
            .boxed(),
        (i32s(), i32s(), i32s(), i32s(), i64s())
            .prop_map(|(rfq_id, a, r, s, price)| {
                RfqAcceptedEvent {
                    rfq_id,
                    accepted_by_user_id: a,
                    requester_user_id: r,
                    responder_user_id: s,
                    price,
                }
                .into()
            })
            .boxed(),
        (i32s(), i32s(), i32s())
            .prop_map(|(rfq_id, r, s)| {
                RfqCanceledEvent {
                    rfq_id,
                    requester_user_id: r,
                    responder_user_id: s,
                }
                .into()
            })
            .boxed(),
        (cusip(), i64s(), i64s(), side(), i32s())
            .prop_map(
                |(cusip, expire_time_ms, quantity, requester_side, rfq_id)| {
                    RfqCreatedEvent {
                        cusip,
                        expire_time_ms,
                        quantity,
                        requester_side,
                        rfq_id,
                    }
                    .into()
                },
            )
            .boxed(),
        (i32s(), i32s(), i32s())
            .prop_map(|(rfq_id, r, s)| {
                RfqExpiredEvent {
                    rfq_id,
                    requester_user_id: r,
                    responder_user_id: s,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i64s(), i32s(), i32s())
            .prop_map(|(correlation, rfq_id, price, r, s)| {
                RfqQuotedEvent {
                    correlation,
                    rfq_id,
                    price,
                    requester_user_id: r,
                    responder_user_id: s,
                }
                .into()
            })
            .boxed(),
        (correlation(), i32s(), i32s(), i32s(), i32s(), i64s())
            .prop_map(|(correlation, rfq_id, by, r, s, price)| {
                RfqRejectedEvent {
                    correlation,
                    rfq_id,
                    rejected_by_user_id: by,
                    requester_user_id: r,
                    responder_user_id: s,
                    price,
                }
                .into()
            })
            .boxed(),
        correlation()
            .prop_map(|correlation| ListInstrumentsCommand { correlation }.into())
            .boxed(),
        (correlation(), pick(RequestResult::ALL))
            .prop_map(|(correlation, result)| {
                ListInstrumentsResult {
                    correlation,
                    result,
                }
                .into()
            })
            .boxed(),
        (
            correlation(),
            proptest::collection::vec(instrument_entry(), 0..20),
        )
            .prop_map(|(correlation, values)| {
                InstrumentsList {
                    correlation,
                    values,
                }
                .into()
            })
            .boxed(),
        (correlation(), pick(RequestResult::ALL))
            .prop_map(|(correlation, result)| {
                AddInstrumentResult {
                    correlation,
                    result,
                }
                .into()
            })
            .boxed(),
        (correlation(), pick(RequestResult::ALL))
            .prop_map(|(correlation, result)| {
                SetInstrumentEnabledFlagResult {
                    correlation,
                    result,
                }
                .into()
            })
            .boxed(),
        confirm!(CreateRfqConfirmEvent, CreateRfqResult),
        confirm!(CancelRfqConfirmEvent, CancelRfqResult),
        confirm!(QuoteRfqConfirmEvent, QuoteRfqResult),
        confirm!(CounterRfqConfirmEvent, CounterRfqResult),
        (i32s(), i64s())
            .prop_map(|(rfq_id, price)| RfqCounteredEvent { rfq_id, price }.into())
            .boxed(),
        confirm!(AcceptRfqConfirmEvent, AcceptRfqResult),
        confirm!(RejectRfqConfirmEvent, RejectRfqResult),
    ];
    assert_eq!(arms.len(), 28);
    Union::new(arms).boxed()
}

/// A field value, independent of the codec's types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    I32(i32),
    I64(i64),
    Str(String),
}

fn s<const N: usize>(v: &FixedStr<N>) -> Value {
    Value::Str(v.as_str().to_string())
}

/// `(schema field name, value)` of the root block, and the group entries if any.
/// `(schema field name, value)` pairs of one block.
pub type Fields = Vec<(&'static str, Value)>;

pub fn fields(m: &Message) -> (Fields, Vec<Fields>) {
    use Value::{I32, I64};
    let root = match m {
        Message::InstrumentRecord(x) => vec![
            ("cusip", s(&x.cusip)),
            ("enabled", I32(x.enabled.value())),
            ("minSize", I32(x.min_size)),
        ],
        Message::AddInstrument(x) => vec![
            ("correlation", s(&x.correlation)),
            ("cusip", s(&x.cusip)),
            ("enabled", I32(x.enabled.value())),
            ("minSize", I32(x.min_size)),
        ],
        Message::SetInstrumentEnabledFlag(x) => vec![
            ("correlation", s(&x.correlation)),
            ("cusip", s(&x.cusip)),
            ("enabled", I32(x.enabled.value())),
        ],
        Message::AcceptRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("acceptUserId", I32(x.accept_user_id)),
        ],
        Message::CancelRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("cancelUserId", I32(x.cancel_user_id)),
        ],
        Message::CounterRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("counterUserId", I32(x.counter_user_id)),
            ("price", I64(x.price)),
        ],
        Message::CreateRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("expireTimeMs", I64(x.expire_time_ms)),
            ("quantity", I64(x.quantity)),
            ("requesterSide", I32(x.requester_side.value())),
            ("cusip", s(&x.cusip)),
            ("requesterUserId", I32(x.requester_user_id)),
        ],
        Message::DisconnectRfqUserCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("userId", I32(x.user_id)),
        ],
        Message::QuoteRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("responderUserId", I32(x.responder_user_id)),
            ("price", I64(x.price)),
        ],
        Message::RejectRfqCommand(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("responderUserId", I32(x.responder_user_id)),
            ("price", I64(x.price)),
        ],
        Message::RfqAcceptedEvent(x) => vec![
            ("rfqId", I32(x.rfq_id)),
            ("acceptedByUserId", I32(x.accepted_by_user_id)),
            ("requesterUserId", I32(x.requester_user_id)),
            ("responderUserId", I32(x.responder_user_id)),
            ("price", I64(x.price)),
        ],
        Message::RfqCanceledEvent(x) => vec![
            ("rfqId", I32(x.rfq_id)),
            ("requesterUserId", I32(x.requester_user_id)),
            ("responderUserId", I32(x.responder_user_id)),
        ],
        Message::RfqCreatedEvent(x) => vec![
            ("cusip", s(&x.cusip)),
            ("expireTimeMs", I64(x.expire_time_ms)),
            ("quantity", I64(x.quantity)),
            ("requesterSide", I32(x.requester_side.value())),
            ("rfqId", I32(x.rfq_id)),
        ],
        Message::RfqExpiredEvent(x) => vec![
            ("rfqId", I32(x.rfq_id)),
            ("requesterUserId", I32(x.requester_user_id)),
            ("responderUserId", I32(x.responder_user_id)),
        ],
        Message::RfqQuotedEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("price", I64(x.price)),
            ("requesterUserId", I32(x.requester_user_id)),
            ("responderUserId", I32(x.responder_user_id)),
        ],
        Message::RfqRejectedEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("rejectedByUserId", I32(x.rejected_by_user_id)),
            ("requesterUserId", I32(x.requester_user_id)),
            ("responderUserId", I32(x.responder_user_id)),
            ("price", I64(x.price)),
        ],
        Message::ListInstrumentsCommand(x) => vec![("correlation", s(&x.correlation))],
        Message::ListInstrumentsResult(x) => vec![
            ("correlation", s(&x.correlation)),
            ("result", I32(x.result.value())),
        ],
        Message::InstrumentsList(x) => vec![("correlation", s(&x.correlation))],
        Message::AddInstrumentResult(x) => vec![
            ("correlation", s(&x.correlation)),
            ("result", I32(x.result.value())),
        ],
        Message::SetInstrumentEnabledFlagResult(x) => vec![
            ("correlation", s(&x.correlation)),
            ("result", I32(x.result.value())),
        ],
        Message::CreateRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
        Message::CancelRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
        Message::QuoteRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
        Message::CounterRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
        Message::RfqCounteredEvent(x) => vec![("rfqId", I32(x.rfq_id)), ("price", I64(x.price))],
        Message::AcceptRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
        Message::RejectRfqConfirmEvent(x) => vec![
            ("correlation", s(&x.correlation)),
            ("rfqId", I32(x.rfq_id)),
            ("result", I32(x.result.value())),
        ],
    };
    let groups = match m {
        Message::InstrumentsList(x) => x
            .values
            .iter()
            .map(|e| {
                vec![
                    ("cusip", s(&e.cusip)),
                    ("enabled", I32(e.enabled.value())),
                    ("minSize", I32(e.min_size)),
                ]
            })
            .collect(),
        _ => Vec::new(),
    };
    (root, groups)
}
