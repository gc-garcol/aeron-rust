//! Codecs for the upstream RFQ SBE schema (`schema/protocol-codecs.xml`, id 101, version 1).
//!
//! Hand-written at fixed offsets (design decision C1): every message is an 8-byte
//! [`MessageHeader`] followed by its root block, little-endian, fields packed in schema order.

mod messages;
mod types;

pub use messages::*;

pub use types::{
    AcceptRfqResult, BooleanType, CancelRfqResult, Correlation, CounterRfqResult, CreateRfqResult,
    Cusip, FixedStr, QuoteRfqResult, RejectRfqResult, RequestResult, Side,
};

use std::fmt;

/// Schema id of the RFQ protocol.
pub const SCHEMA_ID: u16 = 101;
/// Schema version of the RFQ protocol.
pub const SCHEMA_VERSION: u16 = 1;

/// Encoding or decoding failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    /// The buffer ends before `needed` bytes.
    Truncated { needed: usize, available: usize },
    /// The header carries another schema id.
    WrongSchema(u16),
    /// The template id is not part of the schema.
    UnknownTemplate(u16),
    /// The header declares a root block shorter than the message's fields.
    BlockTooShort { template_id: u16, block_length: u16 },
    /// An enum field carries a value the schema does not define.
    UnknownEnumValue { type_name: &'static str, value: i32 },
    /// A fixed-length string holds a non-ASCII byte (or a NUL inside the value).
    NonAscii,
    /// A string is longer than its fixed-length field.
    TooLong { max: usize, actual: usize },
    /// A repeating group has more entries than `numInGroup` can carry.
    GroupTooLarge(usize),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { needed, available } => {
                write!(f, "truncated: need {needed} bytes, have {available}")
            }
            Self::WrongSchema(id) => write!(f, "wrong schema id {id} (expected {SCHEMA_ID})"),
            Self::UnknownTemplate(id) => write!(f, "unknown template id {id}"),
            Self::BlockTooShort {
                template_id,
                block_length,
            } => write!(
                f,
                "block length {block_length} too short for template {template_id}"
            ),
            Self::UnknownEnumValue { type_name, value } => {
                write!(f, "unknown {type_name} value {value}")
            }
            Self::NonAscii => write!(f, "non-ASCII character in fixed-length string"),
            Self::TooLong { max, actual } => {
                write!(f, "string of {actual} bytes exceeds field length {max}")
            }
            Self::GroupTooLarge(n) => write!(f, "group of {n} entries exceeds u16"),
        }
    }
}

impl std::error::Error for CodecError {}

/// The SBE message header (`messageHeader` composite).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageHeader {
    pub block_length: u16,
    pub template_id: u16,
    pub schema_id: u16,
    pub version: u16,
}

impl MessageHeader {
    /// Encoded length in bytes.
    pub const ENCODED_LENGTH: usize = 8;

    /// Appends the header.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.block_length.to_le_bytes());
        out.extend_from_slice(&self.template_id.to_le_bytes());
        out.extend_from_slice(&self.schema_id.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
    }

    /// Reads a header from the start of `buf`.
    pub fn decode(buf: &[u8]) -> Result<Self, CodecError> {
        check(buf, Self::ENCODED_LENGTH)?;
        Ok(Self {
            block_length: get_u16(buf, 0),
            template_id: get_u16(buf, 2),
            schema_id: get_u16(buf, 4),
            version: get_u16(buf, 6),
        })
    }
}

/// Fails with [`CodecError::Truncated`] unless `buf` holds `needed` bytes.
pub fn check(buf: &[u8], needed: usize) -> Result<(), CodecError> {
    if buf.len() < needed {
        return Err(CodecError::Truncated {
            needed,
            available: buf.len(),
        });
    }
    Ok(())
}

// Little-endian field access at fixed offsets. Callers check the length first (`check`);
// out-of-range offsets panic like slice indexing.

/// Reads a little-endian u16 at `at`.
pub fn get_u16(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([buf[at], buf[at + 1]])
}

/// Reads a little-endian i32 at `at`.
pub fn get_i32(buf: &[u8], at: usize) -> i32 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&buf[at..at + 4]);
    i32::from_le_bytes(b)
}

/// Reads a little-endian i64 at `at`.
pub fn get_i64(buf: &[u8], at: usize) -> i64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&buf[at..at + 8]);
    i64::from_le_bytes(b)
}

/// Writes a little-endian i32 at `at`.
pub fn put_i32(buf: &mut [u8], at: usize, v: i32) {
    buf[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

/// Writes a little-endian i64 at `at`.
pub fn put_i64(buf: &mut [u8], at: usize, v: i64) {
    buf[at..at + 8].copy_from_slice(&v.to_le_bytes());
}
