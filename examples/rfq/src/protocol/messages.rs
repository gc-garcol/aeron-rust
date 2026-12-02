//! The 28 messages of the RFQ schema and the [`Message`] sum type.

use super::types::{
    AcceptRfqResult, BooleanType, CancelRfqResult, Correlation, CounterRfqResult, CreateRfqResult,
    Cusip, FixedStr, QuoteRfqResult, RejectRfqResult, RequestResult, Side,
};
use super::{
    check, get_i32, get_i64, get_u16, put_i32, put_i64, CodecError, MessageHeader, SCHEMA_ID,
    SCHEMA_VERSION,
};

/// A fixed-size field type of the schema.
pub trait Field: Sized {
    /// Encoded size in bytes.
    const SIZE: usize;
    /// Writes the field at `at`.
    fn put(&self, buf: &mut [u8], at: usize);
    /// Reads the field at `at` (the caller guarantees `buf` is long enough).
    fn get(buf: &[u8], at: usize) -> Result<Self, CodecError>;
}

impl Field for i32 {
    const SIZE: usize = 4;
    fn put(&self, buf: &mut [u8], at: usize) {
        put_i32(buf, at, *self);
    }
    fn get(buf: &[u8], at: usize) -> Result<Self, CodecError> {
        Ok(get_i32(buf, at))
    }
}

impl Field for i64 {
    const SIZE: usize = 8;
    fn put(&self, buf: &mut [u8], at: usize) {
        put_i64(buf, at, *self);
    }
    fn get(buf: &[u8], at: usize) -> Result<Self, CodecError> {
        Ok(get_i64(buf, at))
    }
}

impl<const N: usize> Field for FixedStr<N> {
    const SIZE: usize = N;
    fn put(&self, buf: &mut [u8], at: usize) {
        self.write(&mut buf[at..at + N]);
    }
    fn get(buf: &[u8], at: usize) -> Result<Self, CodecError> {
        FixedStr::read(&buf[at..at + N])
    }
}

macro_rules! enum_field {
    ($($t:ty),+) => {$(
        impl Field for $t {
            const SIZE: usize = 4;
            fn put(&self, buf: &mut [u8], at: usize) {
                put_i32(buf, at, self.value());
            }
            fn get(buf: &[u8], at: usize) -> Result<Self, CodecError> {
                <$t>::try_from(get_i32(buf, at))
            }
        }
    )+};
}

enum_field!(
    BooleanType,
    RequestResult,
    Side,
    CreateRfqResult,
    CounterRfqResult,
    AcceptRfqResult,
    RejectRfqResult,
    CancelRfqResult,
    QuoteRfqResult
);

/// Static description of a message type.
pub trait MessageType: Sized {
    /// Schema message name.
    const NAME: &'static str;
    /// Schema template id.
    const TEMPLATE_ID: u16;
    /// Root block length.
    const BLOCK_LENGTH: u16;
    /// `(schema field name, offset)` of every root field, in schema order.
    const OFFSETS: &'static [(&'static str, usize)];
}

macro_rules! flat_message {
    ($(#[$doc:meta])* $name:ident = $id:literal, block $block:literal {
        $($field:ident : $ty:ty = $schema:literal @ $off:literal),* $(,)?
    }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name {
            $(pub $field: $ty),*
        }

        impl MessageType for $name {
            const NAME: &'static str = stringify!($name);
            const TEMPLATE_ID: u16 = $id;
            const BLOCK_LENGTH: u16 = $block;
            const OFFSETS: &'static [(&'static str, usize)] = &[$(($schema, $off)),*];
        }

        impl $name {
            fn put_block(&self, block: &mut [u8]) {
                $(self.$field.put(block, $off);)*
                let _ = block;
            }

            fn get_block(block: &[u8]) -> Result<Self, CodecError> {
                let _ = block;
                Ok(Self { $($field: <$ty as Field>::get(block, $off)?),* })
            }
        }
    };
}

flat_message!(
    /// Instrument held in a snapshot (100).
    InstrumentRecord = 100, block 17 {
        cusip: Cusip = "cusip" @ 0,
        enabled: BooleanType = "enabled" @ 9,
        min_size: i32 = "minSize" @ 13,
    }
);
flat_message!(
    /// Adds or replaces an instrument (101).
    AddInstrument = 101, block 53 {
        correlation: Correlation = "correlation" @ 0,
        cusip: Cusip = "cusip" @ 36,
        enabled: BooleanType = "enabled" @ 45,
        min_size: i32 = "minSize" @ 49,
    }
);
flat_message!(
    /// Enables or disables an instrument (102).
    SetInstrumentEnabledFlag = 102, block 49 {
        correlation: Correlation = "correlation" @ 0,
        cusip: Cusip = "cusip" @ 36,
        enabled: BooleanType = "enabled" @ 45,
    }
);
flat_message!(
    /// Accepts the current price of an RFQ (103).
    AcceptRfqCommand = 103, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        accept_user_id: i32 = "acceptUserId" @ 40,
    }
);
flat_message!(
    /// Cancels an RFQ (104).
    CancelRfqCommand = 104, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        cancel_user_id: i32 = "cancelUserId" @ 40,
    }
);
flat_message!(
    /// Proposes a new price (105).
    CounterRfqCommand = 105, block 52 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        counter_user_id: i32 = "counterUserId" @ 40,
        price: i64 = "price" @ 44,
    }
);
flat_message!(
    /// Creates an RFQ (106).
    CreateRfqCommand = 106, block 69 {
        correlation: Correlation = "correlation" @ 0,
        expire_time_ms: i64 = "expireTimeMs" @ 36,
        quantity: i64 = "quantity" @ 44,
        requester_side: Side = "requesterSide" @ 52,
        cusip: Cusip = "cusip" @ 56,
        requester_user_id: i32 = "requesterUserId" @ 65,
    }
);
flat_message!(
    /// Disconnects a user (107); defined upstream but not handled.
    DisconnectRfqUserCommand = 107, block 40 {
        correlation: Correlation = "correlation" @ 0,
        user_id: i32 = "userId" @ 36,
    }
);
flat_message!(
    /// Quotes an RFQ (108).
    QuoteRfqCommand = 108, block 52 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        responder_user_id: i32 = "responderUserId" @ 40,
        price: i64 = "price" @ 44,
    }
);
flat_message!(
    /// Rejects the current price of an RFQ (109); `responder_user_id` is the rejecting user.
    RejectRfqCommand = 109, block 52 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        responder_user_id: i32 = "responderUserId" @ 40,
        price: i64 = "price" @ 44,
    }
);
flat_message!(
    /// Broadcast: an RFQ was accepted (110).
    RfqAcceptedEvent = 110, block 24 {
        rfq_id: i32 = "rfqId" @ 0,
        accepted_by_user_id: i32 = "acceptedByUserId" @ 4,
        requester_user_id: i32 = "requesterUserId" @ 8,
        responder_user_id: i32 = "responderUserId" @ 12,
        price: i64 = "price" @ 16,
    }
);
flat_message!(
    /// Broadcast: an RFQ was canceled (111).
    RfqCanceledEvent = 111, block 12 {
        rfq_id: i32 = "rfqId" @ 0,
        requester_user_id: i32 = "requesterUserId" @ 4,
        responder_user_id: i32 = "responderUserId" @ 8,
    }
);
flat_message!(
    /// Broadcast: an RFQ was created (112).
    RfqCreatedEvent = 112, block 33 {
        cusip: Cusip = "cusip" @ 0,
        expire_time_ms: i64 = "expireTimeMs" @ 9,
        quantity: i64 = "quantity" @ 17,
        requester_side: Side = "requesterSide" @ 25,
        rfq_id: i32 = "rfqId" @ 29,
    }
);
flat_message!(
    /// Broadcast: an RFQ expired (114).
    RfqExpiredEvent = 114, block 12 {
        rfq_id: i32 = "rfqId" @ 0,
        requester_user_id: i32 = "requesterUserId" @ 4,
        responder_user_id: i32 = "responderUserId" @ 8,
    }
);
flat_message!(
    /// Broadcast: an RFQ was quoted (115).
    RfqQuotedEvent = 115, block 56 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        price: i64 = "price" @ 40,
        requester_user_id: i32 = "requesterUserId" @ 48,
        responder_user_id: i32 = "responderUserId" @ 52,
    }
);
flat_message!(
    /// Broadcast: an RFQ was rejected (116).
    RfqRejectedEvent = 116, block 60 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        rejected_by_user_id: i32 = "rejectedByUserId" @ 40,
        requester_user_id: i32 = "requesterUserId" @ 44,
        responder_user_id: i32 = "responderUserId" @ 48,
        price: i64 = "price" @ 52,
    }
);
flat_message!(
    /// Lists all instruments (117).
    ListInstrumentsCommand = 117, block 36 {
        correlation: Correlation = "correlation" @ 0,
    }
);
flat_message!(
    /// Result of a list request (118); defined upstream, not sent by the service.
    ListInstrumentsResult = 118, block 40 {
        correlation: Correlation = "correlation" @ 0,
        result: RequestResult = "result" @ 36,
    }
);
flat_message!(
    /// Reply to [`AddInstrument`] (120).
    AddInstrumentResult = 120, block 40 {
        correlation: Correlation = "correlation" @ 0,
        result: RequestResult = "result" @ 36,
    }
);
flat_message!(
    /// Reply to [`SetInstrumentEnabledFlag`] (121).
    SetInstrumentEnabledFlagResult = 121, block 40 {
        correlation: Correlation = "correlation" @ 0,
        result: RequestResult = "result" @ 36,
    }
);
flat_message!(
    /// Reply to [`CreateRfqCommand`] (122).
    CreateRfqConfirmEvent = 122, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: CreateRfqResult = "result" @ 40,
    }
);
flat_message!(
    /// Reply to [`CancelRfqCommand`] (123).
    CancelRfqConfirmEvent = 123, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: CancelRfqResult = "result" @ 40,
    }
);
flat_message!(
    /// Reply to [`QuoteRfqCommand`] (124).
    QuoteRfqConfirmEvent = 124, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: QuoteRfqResult = "result" @ 40,
    }
);
flat_message!(
    /// Reply to [`CounterRfqCommand`] (125).
    CounterRfqConfirmEvent = 125, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: CounterRfqResult = "result" @ 40,
    }
);
flat_message!(
    /// Broadcast: an RFQ was countered (126).
    RfqCounteredEvent = 126, block 12 {
        rfq_id: i32 = "rfqId" @ 0,
        price: i64 = "price" @ 4,
    }
);
flat_message!(
    /// Reply to [`AcceptRfqCommand`] (127).
    AcceptRfqConfirmEvent = 127, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: AcceptRfqResult = "result" @ 40,
    }
);
flat_message!(
    /// Reply to [`RejectRfqCommand`] (128).
    RejectRfqConfirmEvent = 128, block 44 {
        correlation: Correlation = "correlation" @ 0,
        rfq_id: i32 = "rfqId" @ 36,
        result: RejectRfqResult = "result" @ 40,
    }
);

flat_message!(
    /// One entry of the [`InstrumentsList`] `values` group.
    InstrumentEntry = 119, block 17 {
        cusip: Cusip = "cusip" @ 0,
        enabled: BooleanType = "enabled" @ 9,
        min_size: i32 = "minSize" @ 13,
    }
);

/// Reply to [`ListInstrumentsCommand`] (119): the instruments as a repeating group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstrumentsList {
    pub correlation: Correlation,
    pub values: Vec<InstrumentEntry>,
}

impl MessageType for InstrumentsList {
    const NAME: &'static str = "InstrumentsList";
    const TEMPLATE_ID: u16 = 119;
    const BLOCK_LENGTH: u16 = 36;
    const OFFSETS: &'static [(&'static str, usize)] = &[("correlation", 0)];
}

impl InstrumentsList {
    /// Size of the `groupSizeEncoding` header.
    pub const GROUP_HEADER_LENGTH: usize = 4;

    fn put_block(&self, block: &mut [u8]) {
        self.correlation.put(block, 0);
    }

    fn put_groups(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let n = u16::try_from(self.values.len())
            .map_err(|_| CodecError::GroupTooLarge(self.values.len()))?;
        out.extend_from_slice(&InstrumentEntry::BLOCK_LENGTH.to_le_bytes());
        out.extend_from_slice(&n.to_le_bytes());
        for v in &self.values {
            let start = out.len();
            out.resize(start + InstrumentEntry::BLOCK_LENGTH as usize, 0);
            v.put_block(&mut out[start..]);
        }
        Ok(())
    }

    fn get_with_groups(block: &[u8], rest: &[u8]) -> Result<Self, CodecError> {
        let correlation = Correlation::get(block, 0)?;
        check(rest, Self::GROUP_HEADER_LENGTH)?;
        let entry_length = get_u16(rest, 0);
        let count = get_u16(rest, 2) as usize;
        if entry_length < InstrumentEntry::BLOCK_LENGTH {
            return Err(CodecError::BlockTooShort {
                template_id: Self::TEMPLATE_ID,
                block_length: entry_length,
            });
        }
        let stride = entry_length as usize;
        check(rest, Self::GROUP_HEADER_LENGTH + count * stride)?;
        let values = (0..count)
            .map(|i| {
                let at = Self::GROUP_HEADER_LENGTH + i * stride;
                InstrumentEntry::get_block(&rest[at..at + stride])
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            correlation,
            values,
        })
    }
}

macro_rules! messages {
    (flat: [$($flat:ident),+ $(,)?], grouped: [$($grouped:ident),+ $(,)?]) => {
        /// Any message of the RFQ schema.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum Message {
            $($flat($flat),)+
            $($grouped($grouped),)+
        }

        $(impl From<$flat> for Message {
            fn from(m: $flat) -> Self {
                Message::$flat(m)
            }
        })+
        $(impl From<$grouped> for Message {
            fn from(m: $grouped) -> Self {
                Message::$grouped(m)
            }
        })+

        /// `(name, template id, root block length)` of every message type.
        pub const MESSAGE_TYPES: &[(&str, u16, u16)] = &[
            $(($flat::NAME, $flat::TEMPLATE_ID, $flat::BLOCK_LENGTH),)+
            $(($grouped::NAME, $grouped::TEMPLATE_ID, $grouped::BLOCK_LENGTH),)+
        ];

        /// `(name, [(field, offset)])` of every message type's root block.
        pub const MESSAGE_OFFSETS: &[(&str, &[(&str, usize)])] = &[
            $(($flat::NAME, $flat::OFFSETS),)+
            $(($grouped::NAME, $grouped::OFFSETS),)+
        ];

        impl Message {
            /// Schema message name.
            pub fn name(&self) -> &'static str {
                match self {
                    $(Message::$flat(_) => $flat::NAME,)+
                    $(Message::$grouped(_) => $grouped::NAME,)+
                }
            }

            /// Schema template id.
            pub fn template_id(&self) -> u16 {
                match self {
                    $(Message::$flat(_) => $flat::TEMPLATE_ID,)+
                    $(Message::$grouped(_) => $grouped::TEMPLATE_ID,)+
                }
            }

            fn block_length(&self) -> u16 {
                match self {
                    $(Message::$flat(_) => $flat::BLOCK_LENGTH,)+
                    $(Message::$grouped(_) => $grouped::BLOCK_LENGTH,)+
                }
            }

            /// Appends header and body to `out`; returns the number of bytes written. On error
            /// `out` is left unchanged (Req 2.5).
            pub fn encode(&self, out: &mut Vec<u8>) -> Result<usize, CodecError> {
                let block_length = self.block_length();
                let mut buf = Vec::with_capacity(MessageHeader::ENCODED_LENGTH + block_length as usize);
                MessageHeader {
                    block_length,
                    template_id: self.template_id(),
                    schema_id: SCHEMA_ID,
                    version: SCHEMA_VERSION,
                }
                .encode(&mut buf);
                buf.resize(MessageHeader::ENCODED_LENGTH + block_length as usize, 0);
                let block = &mut buf[MessageHeader::ENCODED_LENGTH..];
                match self {
                    $(Message::$flat(m) => m.put_block(block),)+
                    $(Message::$grouped(m) => {
                        m.put_block(block);
                        m.put_groups(&mut buf)?;
                    })+
                }
                out.extend_from_slice(&buf);
                Ok(buf.len())
            }

            /// Encodes into a new buffer.
            pub fn to_bytes(&self) -> Result<Vec<u8>, CodecError> {
                let mut out = Vec::new();
                self.encode(&mut out)?;
                Ok(out)
            }

            /// Decodes one message from the start of `buf` (Req 2.7, 2.8). A root block longer
            /// than this version's (a newer schema version) is skipped; trailing bytes are ignored.
            pub fn decode(buf: &[u8]) -> Result<Message, CodecError> {
                let header = MessageHeader::decode(buf)?;
                if header.schema_id != SCHEMA_ID {
                    return Err(CodecError::WrongSchema(header.schema_id));
                }
                let expected = match header.template_id {
                    $($flat::TEMPLATE_ID => $flat::BLOCK_LENGTH,)+
                    $($grouped::TEMPLATE_ID => $grouped::BLOCK_LENGTH,)+
                    other => return Err(CodecError::UnknownTemplate(other)),
                };
                if header.block_length < expected {
                    return Err(CodecError::BlockTooShort {
                        template_id: header.template_id,
                        block_length: header.block_length,
                    });
                }
                let end = MessageHeader::ENCODED_LENGTH + header.block_length as usize;
                check(buf, end)?;
                let block = &buf[MessageHeader::ENCODED_LENGTH..end];
                let rest = &buf[end..];
                let _ = rest;
                Ok(match header.template_id {
                    $($flat::TEMPLATE_ID => Message::$flat($flat::get_block(block)?),)+
                    $($grouped::TEMPLATE_ID => Message::$grouped($grouped::get_with_groups(block, rest)?),)+
                    other => return Err(CodecError::UnknownTemplate(other)),
                })
            }
        }
    };
}

messages!(
    flat: [
        InstrumentRecord,
        AddInstrument,
        SetInstrumentEnabledFlag,
        AcceptRfqCommand,
        CancelRfqCommand,
        CounterRfqCommand,
        CreateRfqCommand,
        DisconnectRfqUserCommand,
        QuoteRfqCommand,
        RejectRfqCommand,
        RfqAcceptedEvent,
        RfqCanceledEvent,
        RfqCreatedEvent,
        RfqExpiredEvent,
        RfqQuotedEvent,
        RfqRejectedEvent,
        ListInstrumentsCommand,
        ListInstrumentsResult,
        AddInstrumentResult,
        SetInstrumentEnabledFlagResult,
        CreateRfqConfirmEvent,
        CancelRfqConfirmEvent,
        QuoteRfqConfirmEvent,
        CounterRfqConfirmEvent,
        RfqCounteredEvent,
        AcceptRfqConfirmEvent,
        RejectRfqConfirmEvent,
    ],
    grouped: [InstrumentsList]
);
