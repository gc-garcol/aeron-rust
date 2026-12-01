//! SBE codecs generated from the upstream Aeron Archive and Cluster schemas (Req 16).
//!
//! `build.rs` generates one module per vendored schema (`schemas/*.xml`, Aeron 1.53.0):
//! [`archive`], [`archive_mark`], [`cluster`] and [`cluster_mark`]. Each message is a plain
//! struct with `encode`/`decode`, fields in schema order and little-endian layout, repeating
//! groups as `Vec`s and var data as `String` (ASCII) or `Vec<u8>`.
//!
//! Decoding validates the schema id ([`SbeError::SchemaMismatch`], Req 16.3) and honours
//! the acting block length and version of the encoder: fields the encoder did not write
//! read as null, and trailing fields of a newer encoder are skipped (Req 16.4).

/// Errors encoding or decoding SBE messages.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SbeError {
    /// The message header names a different schema (Req 16.3).
    #[error("schema id mismatch: expected {expected}, got {actual}")]
    SchemaMismatch { expected: u16, actual: u16 },
    /// The message header names a different template than requested.
    #[error("template id mismatch: expected {expected}, got {actual}")]
    TemplateMismatch { expected: u16, actual: u16 },
    /// No message of the schema has this template id.
    #[error("unknown template id {0}")]
    UnknownTemplate(u16),
    /// The buffer ends before the message does.
    #[error("buffer too short: need {needed} bytes at offset {offset}, have {available}")]
    Truncated {
        offset: usize,
        needed: usize,
        available: usize,
    },
    /// A group or var data field is too large for its length encoding.
    #[error("{what} too large: {length}")]
    TooLarge { what: &'static str, length: usize },
}

/// The SBE message header (`messageHeader` composite): block length, template id, schema
/// id and version, each `uint16`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MessageHeader {
    pub block_length: u16,
    pub template_id: u16,
    pub schema_id: u16,
    pub version: u16,
}

impl MessageHeader {
    /// Encoded length of the header.
    pub const ENCODED_LENGTH: usize = 8;

    /// Appends the header to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.block_length.to_le_bytes());
        out.extend_from_slice(&self.template_id.to_le_bytes());
        out.extend_from_slice(&self.schema_id.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
    }

    /// Decodes the header at the start of `buf`.
    pub fn decode(buf: &[u8]) -> Result<Self, SbeError> {
        codec::check(buf, 0, Self::ENCODED_LENGTH)?;
        let u16_at = |o: usize| u16::from_le_bytes([buf[o], buf[o + 1]]);
        Ok(Self {
            block_length: u16_at(0),
            template_id: u16_at(2),
            schema_id: u16_at(4),
            version: u16_at(6),
        })
    }

    /// Fails with [`SbeError::SchemaMismatch`] unless the header is for `schema_id`.
    pub fn check_schema(&self, schema_id: u16) -> Result<(), SbeError> {
        if self.schema_id != schema_id {
            return Err(SbeError::SchemaMismatch {
                expected: schema_id,
                actual: self.schema_id,
            });
        }
        Ok(())
    }
}

/// Runtime helpers used by the generated code.
#[doc(hidden)]
pub mod codec {
    use super::SbeError;

    /// Ensures `buf[offset..offset + needed]` exists.
    #[inline]
    pub fn check(buf: &[u8], offset: usize, needed: usize) -> Result<(), SbeError> {
        if offset.checked_add(needed).is_none_or(|end| end > buf.len()) {
            return Err(SbeError::Truncated {
                offset,
                needed,
                available: buf.len(),
            });
        }
        Ok(())
    }

    /// Reads `N` bytes at `offset`.
    #[inline]
    pub fn array<const N: usize>(buf: &[u8], offset: usize) -> Result<[u8; N], SbeError> {
        check(buf, offset, N)?;
        Ok(buf[offset..offset + N].try_into().expect("checked length"))
    }

    /// Appends a `groupSizeEncoding` header.
    pub fn put_group_header(
        out: &mut Vec<u8>,
        block_length: u16,
        count: usize,
    ) -> Result<(), SbeError> {
        let count = u16::try_from(count).map_err(|_| SbeError::TooLarge {
            what: "group",
            length: count,
        })?;
        out.extend_from_slice(&block_length.to_le_bytes());
        out.extend_from_slice(&count.to_le_bytes());
        Ok(())
    }

    /// Reads a `groupSizeEncoding` header at `*pos`, advancing it.
    pub fn group_header(buf: &[u8], pos: &mut usize) -> Result<(usize, usize), SbeError> {
        let block = u16::from_le_bytes(array(buf, *pos)?) as usize;
        let count = u16::from_le_bytes(array(buf, *pos + 2)?) as usize;
        *pos += 4;
        Ok((block, count))
    }

    /// Max var data length (`maxValue` of the `uint32` length).
    pub const MAX_VAR_DATA_LENGTH: usize = 1_073_741_824;

    /// Appends var data with its `uint32` length prefix.
    pub fn put_var_data(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), SbeError> {
        if bytes.len() > MAX_VAR_DATA_LENGTH {
            return Err(SbeError::TooLarge {
                what: "var data",
                length: bytes.len(),
            });
        }
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
        Ok(())
    }

    /// Reads var data at `*pos`, advancing it.
    pub fn var_data<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8], SbeError> {
        let length = u32::from_le_bytes(array(buf, *pos)?) as usize;
        check(buf, *pos + 4, length)?;
        let bytes = &buf[*pos + 4..*pos + 4 + length];
        *pos += 4 + length;
        Ok(bytes)
    }
}

/// Archive control protocol, catalog and recording descriptors (`io.aeron.archive.codecs`,
/// schema id 101).
#[allow(clippy::all, missing_docs, unused_variables)]
pub mod archive {
    include!(concat!(env!("OUT_DIR"), "/archive.rs"));
}

/// Archive mark file (`io.aeron.archive.codecs.mark`).
#[allow(clippy::all, missing_docs, unused_variables)]
pub mod archive_mark {
    include!(concat!(env!("OUT_DIR"), "/archive_mark.rs"));
}

/// Cluster protocol, consensus, recording log and snapshots (`io.aeron.cluster.codecs`,
/// schema id 111).
#[allow(clippy::all, missing_docs, unused_variables)]
pub mod cluster {
    include!(concat!(env!("OUT_DIR"), "/cluster.rs"));
}

/// Cluster mark file (`io.aeron.cluster.codecs.mark`).
#[allow(clippy::all, missing_docs, unused_variables)]
pub mod cluster_mark {
    include!(concat!(env!("OUT_DIR"), "/cluster_mark.rs"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_and_known_layouts() {
        assert_eq!(archive::SCHEMA_ID, 101);
        assert_eq!(cluster::SCHEMA_ID, 111);
        // RecordingDescriptor: 13 fixed fields (7 x i64 + 6 x i32) = 80 bytes.
        assert_eq!(archive::RecordingDescriptor::BLOCK_LENGTH, 80);
        assert_eq!(archive::CatalogHeader::BLOCK_LENGTH, 32);
        assert_eq!(archive::RecordingDescriptorHeader::BLOCK_LENGTH, 32);
        assert_eq!(cluster_mark::MarkFileHeader::BLOCK_LENGTH, 128);
        let m = archive::ControlResponse {
            control_session_id: 1,
            correlation_id: 2,
            relevant_id: 3,
            code: archive::ControlResponseCode::Error,
            version: 7,
            error_message: "boom".into(),
        };
        let bytes = m.to_bytes().unwrap();
        assert_eq!(bytes.len(), m.encoded_length());
        let header = MessageHeader::decode(&bytes).unwrap();
        assert_eq!(header.template_id, archive::ControlResponse::TEMPLATE_ID);
        assert_eq!(header.schema_id, 101);
        assert_eq!(archive::ControlResponse::decode(&bytes).unwrap(), m);
        assert!(matches!(
            archive::Message::decode(&bytes).unwrap(),
            archive::Message::ControlResponse(_)
        ));
    }
}
