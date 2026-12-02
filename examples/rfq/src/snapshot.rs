//! Snapshot encoding of the RFQ state (Req 15, design decision C5).
//!
//! ```text
//! magic        8   b"RFQSNAP1"
//! last_rfq_id  4   i32
//! n_instr      4   u32,  then n_instr InstrumentRecord SBE messages (header 8 + block 17)
//! n_rfq        4   u32,  then n_rfq RfqRecords of 94 bytes
//! ```
//!
//! All integers little-endian. Pending timers are not stored: the consensus module keeps them in
//! its own snapshot, keyed by rfq id (C4).

use std::collections::BTreeMap;
use std::fmt;

use crate::domain::{Instrument, Instruments, Rfq, RfqEngine, RfqState, NULL_USER};
use crate::protocol::{
    get_i32, get_i64, put_i32, put_i64, BooleanType, CodecError, Correlation, Cusip,
    InstrumentRecord, Message, MessageHeader, Side,
};

/// First bytes of every snapshot.
pub const MAGIC: &[u8; 8] = b"RFQSNAP1";
/// Encoded size of one RFQ record.
pub const RFQ_RECORD_LENGTH: usize = 94;

const ID: usize = 0;
const CORRELATION: usize = 4;
const EXPIRE: usize = 40;
const QUANTITY: usize = 48;
const SIDE: usize = 56;
const CUSIP: usize = 60;
const REQUESTER: usize = 69;
const RESPONDER: usize = 73;
const PRICE: usize = 77;
const LAST_COUNTER: usize = 85;
const CLOSED_BY: usize = 89;
const STATE: usize = 93;

/// Why snapshot bytes were rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotError {
    BadMagic,
    Truncated {
        needed: usize,
        available: usize,
    },
    Codec(CodecError),
    /// A message other than `InstrumentRecord` in the instrument section.
    UnexpectedMessage(&'static str),
    BadState(u8),
    DuplicateInstrument(String),
    DuplicateRfq(i32),
    /// An RFQ id outside `1..=last_rfq_id`.
    BadRfqId {
        id: i32,
        last_rfq_id: i32,
    },
    /// Fields that cannot occur together, e.g. a CREATED RFQ with a responder.
    Inconsistent {
        id: i32,
        reason: &'static str,
    },
    TrailingBytes(usize),
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadMagic => write!(f, "bad magic"),
            Self::Truncated { needed, available } => {
                write!(f, "truncated: need {needed} bytes, have {available}")
            }
            Self::Codec(e) => write!(f, "{e}"),
            Self::UnexpectedMessage(name) => write!(f, "unexpected {name} in instrument section"),
            Self::BadState(s) => write!(f, "unknown RFQ state code {s}"),
            Self::DuplicateInstrument(c) => write!(f, "duplicate instrument {c}"),
            Self::DuplicateRfq(id) => write!(f, "duplicate RFQ {id}"),
            Self::BadRfqId { id, last_rfq_id } => {
                write!(f, "RFQ id {id} outside 1..={last_rfq_id}")
            }
            Self::Inconsistent { id, reason } => write!(f, "RFQ {id}: {reason}"),
            Self::TrailingBytes(n) => write!(f, "{n} trailing bytes"),
        }
    }
}

impl std::error::Error for SnapshotError {}

impl From<CodecError> for SnapshotError {
    fn from(e: CodecError) -> Self {
        Self::Codec(e)
    }
}

fn state_code(s: RfqState) -> u8 {
    match s {
        RfqState::Created => 0,
        RfqState::Quoted => 1,
        RfqState::Countered => 2,
        RfqState::Accepted => 3,
        RfqState::Rejected => 4,
        RfqState::Canceled => 5,
        RfqState::Expired => 6,
    }
}

fn state_of(code: u8) -> Result<RfqState, SnapshotError> {
    RfqState::ALL
        .get(code as usize)
        .copied()
        .ok_or(SnapshotError::BadState(code))
}

/// Encodes the whole engine state (Req 15.1).
pub fn encode(engine: &RfqEngine) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&engine.last_rfq_id.to_le_bytes());
    out.extend_from_slice(&(engine.instruments.len() as u32).to_le_bytes());
    for i in engine.instruments.iter() {
        Message::from(InstrumentRecord {
            cusip: i.cusip.clone(),
            enabled: if i.enabled {
                BooleanType::True
            } else {
                BooleanType::False
            },
            min_size: i.min_size,
        })
        .encode(&mut out)
        .expect("instrument records always encode");
    }
    out.extend_from_slice(&(engine.rfqs.len() as u32).to_le_bytes());
    for r in engine.rfqs.values() {
        let start = out.len();
        out.resize(start + RFQ_RECORD_LENGTH, 0);
        let b = &mut out[start..];
        put_i32(b, ID, r.id);
        r.correlation.write(&mut b[CORRELATION..]);
        put_i64(b, EXPIRE, r.expire_time_ms);
        put_i64(b, QUANTITY, r.quantity);
        put_i32(b, SIDE, r.side.value());
        r.cusip.write(&mut b[CUSIP..]);
        put_i32(b, REQUESTER, r.requester);
        put_i32(b, RESPONDER, r.responder);
        put_i64(b, PRICE, r.price);
        put_i32(b, LAST_COUNTER, r.last_counter_user);
        put_i32(b, CLOSED_BY, r.closed_by);
        b[STATE] = state_code(r.state);
    }
    out
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], SnapshotError> {
        let needed = self.pos.saturating_add(n);
        if needed > self.buf.len() {
            return Err(SnapshotError::Truncated {
                needed,
                available: self.buf.len(),
            });
        }
        let s = &self.buf[self.pos..needed];
        self.pos = needed;
        Ok(s)
    }

    fn u32(&mut self) -> Result<u32, SnapshotError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
}

/// Decodes and validates snapshot bytes (Req 15.2, 15.3).
pub fn decode(bytes: &[u8]) -> Result<RfqEngine, SnapshotError> {
    let mut r = Reader { buf: bytes, pos: 0 };
    if r.take(MAGIC.len())? != MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let last_rfq_id = get_i32(r.take(4)?, 0);
    let mut instruments = Instruments::new();
    for _ in 0..r.u32()? {
        let header = MessageHeader::decode(&bytes[r.pos..]).map_err(SnapshotError::from)?;
        let len = MessageHeader::ENCODED_LENGTH + header.block_length as usize;
        let message = Message::decode(r.take(len)?)?;
        let Message::InstrumentRecord(i) = message else {
            return Err(SnapshotError::UnexpectedMessage(message.name()));
        };
        if instruments.get(&i.cusip).is_some() {
            return Err(SnapshotError::DuplicateInstrument(i.cusip.to_string()));
        }
        instruments.add(Instrument {
            cusip: i.cusip,
            enabled: i.enabled == BooleanType::True,
            min_size: i.min_size,
        });
    }
    let mut rfqs = BTreeMap::new();
    for _ in 0..r.u32()? {
        let rfq = decode_rfq(r.take(RFQ_RECORD_LENGTH)?)?;
        if rfq.id < 1 || rfq.id > last_rfq_id {
            return Err(SnapshotError::BadRfqId {
                id: rfq.id,
                last_rfq_id,
            });
        }
        if rfqs.insert(rfq.id, rfq.clone()).is_some() {
            return Err(SnapshotError::DuplicateRfq(rfq.id));
        }
    }
    if r.pos != bytes.len() {
        return Err(SnapshotError::TrailingBytes(bytes.len() - r.pos));
    }
    Ok(RfqEngine {
        instruments,
        rfqs,
        last_rfq_id,
    })
}

fn decode_rfq(b: &[u8]) -> Result<Rfq, SnapshotError> {
    let rfq = Rfq {
        id: get_i32(b, ID),
        correlation: Correlation::read(&b[CORRELATION..])?,
        expire_time_ms: get_i64(b, EXPIRE),
        quantity: get_i64(b, QUANTITY),
        side: Side::try_from(get_i32(b, SIDE))?,
        cusip: Cusip::read(&b[CUSIP..])?,
        requester: get_i32(b, REQUESTER),
        responder: get_i32(b, RESPONDER),
        price: get_i64(b, PRICE),
        last_counter_user: get_i32(b, LAST_COUNTER),
        closed_by: get_i32(b, CLOSED_BY),
        state: state_of(b[STATE])?,
    };
    let fail = |reason| Err(SnapshotError::Inconsistent { id: rfq.id, reason });
    let has_responder = rfq.responder != NULL_USER;
    match rfq.state {
        RfqState::Created if has_responder => return fail("CREATED with a responder"),
        RfqState::Quoted | RfqState::Countered | RfqState::Accepted | RfqState::Rejected
            if !has_responder =>
        {
            return fail("negotiated without a responder")
        }
        _ => {}
    }
    if has_responder && rfq.responder == rfq.requester {
        return fail("responder is the requester");
    }
    Ok(rfq)
}
