//! Aeron wire-protocol frames and their codec (Req 5.1-5.5).
//!
//! Layouts follow `io.aeron.protocol.*Flyweight` at 1.53.0. All fields are little-endian.
//! Every frame starts with the common 8-byte header:
//! `frame_length: i32 | version: u8 | flags: u8 | type: u16`.
//!
//! The constants in this module are the single source of truth for offsets; hot-path code
//! (driver sender/receiver, term appenders) uses them directly on buffers, while the
//! [`Frame`] enum and [`FrameCodec`] provide a typed, validated view for control frames,
//! diagnostics and tests.

/// Alignment of frames within a term (`FrameDescriptor.FRAME_ALIGNMENT`).
pub const FRAME_ALIGNMENT: usize = 32;
/// Current protocol version.
pub const CURRENT_VERSION: u8 = 0;
/// Length of the common header shared by all frames.
pub const MIN_HEADER_LENGTH: usize = 8;

/// Offset of the frame length field.
pub const FRAME_LENGTH_FIELD_OFFSET: usize = 0;
/// Offset of the version field.
pub const VERSION_FIELD_OFFSET: usize = 4;
/// Offset of the flags field.
pub const FLAGS_FIELD_OFFSET: usize = 5;
/// Offset of the type field.
pub const TYPE_FIELD_OFFSET: usize = 6;

/// Frame type ids (`HeaderFlyweight.HDR_TYPE_*`).
pub mod frame_type {
    /// Padding frame.
    pub const PAD: u16 = 0x00;
    /// Data frame.
    pub const DATA: u16 = 0x01;
    /// Negative acknowledgement.
    pub const NAK: u16 = 0x02;
    /// Status message.
    pub const SM: u16 = 0x03;
    /// Error.
    pub const ERR: u16 = 0x04;
    /// Stream setup.
    pub const SETUP: u16 = 0x05;
    /// RTT measurement.
    pub const RTTM: u16 = 0x06;
    /// Name resolution.
    pub const RES: u16 = 0x07;
    /// ATS data (not supported by this port).
    pub const ATS_DATA: u16 = 0x08;
    /// ATS status message (not supported by this port).
    pub const ATS_SM: u16 = 0x09;
    /// ATS setup (not supported by this port).
    pub const ATS_SETUP: u16 = 0x0A;
    /// Response setup.
    pub const RSP_SETUP: u16 = 0x0B;
    /// Extension (not supported by this port).
    pub const EXT: u16 = 0xFFFF;
}

/// Data (and pad) frame header layout (`DataHeaderFlyweight`).
pub mod data {
    /// Header length.
    pub const HEADER_LENGTH: usize = 32;
    /// Offset of the term offset.
    pub const TERM_OFFSET_FIELD_OFFSET: usize = 8;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 16;
    /// Offset of the term id.
    pub const TERM_ID_FIELD_OFFSET: usize = 20;
    /// Offset of the reserved value.
    pub const RESERVED_VALUE_OFFSET: usize = 24;
    /// Offset of the payload.
    pub const DATA_OFFSET: usize = HEADER_LENGTH;

    /// Begin-fragment flag.
    pub const BEGIN_FLAG: u8 = 0x80;
    /// End-fragment flag.
    pub const END_FLAG: u8 = 0x40;
    /// Begin and end flags: an unfragmented message.
    pub const BEGIN_AND_END_FLAGS: u8 = BEGIN_FLAG | END_FLAG;
    /// End-of-stream flag.
    pub const EOS_FLAG: u8 = 0x20;
    /// Default reserved value.
    pub const DEFAULT_RESERVE_VALUE: i64 = 0;
}

/// Setup frame layout (`SetupFlyweight`).
pub mod setup {
    /// Header length.
    pub const HEADER_LENGTH: usize = 40;
    /// Offset of the term offset.
    pub const TERM_OFFSET_FIELD_OFFSET: usize = 8;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 16;
    /// Offset of the initial term id.
    pub const INITIAL_TERM_ID_FIELD_OFFSET: usize = 20;
    /// Offset of the active term id.
    pub const ACTIVE_TERM_ID_FIELD_OFFSET: usize = 24;
    /// Offset of the term length.
    pub const TERM_LENGTH_FIELD_OFFSET: usize = 28;
    /// Offset of the MTU length.
    pub const MTU_LENGTH_FIELD_OFFSET: usize = 32;
    /// Offset of the multicast TTL.
    pub const TTL_FIELD_OFFSET: usize = 36;

    /// Subscriber should send a response setup.
    pub const SEND_RESPONSE_SETUP_FLAG: u8 = 0x80;
    /// Publication uses group (multicast) semantics.
    pub const GROUP_FLAG: u8 = 0x40;
}

/// Status message layout (`StatusMessageFlyweight`).
pub mod status_message {
    /// Header length (without application-specific feedback).
    pub const HEADER_LENGTH: usize = 36;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 8;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the consumption term id.
    pub const CONSUMPTION_TERM_ID_FIELD_OFFSET: usize = 16;
    /// Offset of the consumption term offset.
    pub const CONSUMPTION_TERM_OFFSET_FIELD_OFFSET: usize = 20;
    /// Offset of the receiver window length.
    pub const RECEIVER_WINDOW_FIELD_OFFSET: usize = 24;
    /// Offset of the receiver id.
    pub const RECEIVER_ID_FIELD_OFFSET: usize = 28;
    /// Offset of the application-specific feedback (and group tag).
    pub const APP_SPECIFIC_FEEDBACK_FIELD_OFFSET: usize = 36;
    /// Offset of the group tag.
    pub const GROUP_TAG_FIELD_OFFSET: usize = 36;

    /// Publisher should send a SETUP frame.
    pub const SEND_SETUP_FLAG: u8 = 0x80;
    /// Subscriber is going away.
    pub const END_OF_STREAM_FLAG: u8 = 0x40;
}

/// NAK layout (`NakFlyweight`).
pub mod nak {
    /// Header length.
    pub const HEADER_LENGTH: usize = 28;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 8;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the term id.
    pub const TERM_ID_FIELD_OFFSET: usize = 16;
    /// Offset of the term offset.
    pub const TERM_OFFSET_FIELD_OFFSET: usize = 20;
    /// Offset of the length.
    pub const LENGTH_FIELD_OFFSET: usize = 24;
}

/// RTT measurement layout (`RttMeasurementFlyweight`).
pub mod rttm {
    /// Header length.
    pub const HEADER_LENGTH: usize = 40;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 8;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the echo timestamp.
    pub const ECHO_TIMESTAMP_FIELD_OFFSET: usize = 16;
    /// Offset of the reception delta.
    pub const RECEPTION_DELTA_FIELD_OFFSET: usize = 24;
    /// Offset of the receiver id.
    pub const RECEIVER_ID_FIELD_OFFSET: usize = 32;

    /// Frame is a reply.
    pub const REPLY_FLAG: u8 = 0x80;
}

/// Error frame layout (`ErrorFlyweight`).
pub mod error {
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 8;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the receiver id.
    pub const RECEIVER_ID_FIELD_OFFSET: usize = 16;
    /// Offset of the group tag.
    pub const GROUP_TAG_FIELD_OFFSET: usize = 24;
    /// Offset of the error code.
    pub const ERROR_CODE_FIELD_OFFSET: usize = 32;
    /// Offset of the error string length prefix.
    pub const ERROR_STRING_FIELD_OFFSET: usize = 36;
    /// Header length (fixed fields plus the string length prefix).
    pub const HEADER_LENGTH: usize = 40;
    /// Max error message length.
    pub const MAX_ERROR_MESSAGE_LENGTH: usize = 1023;
    /// Max error frame length.
    pub const MAX_ERROR_FRAME_LENGTH: usize = HEADER_LENGTH + MAX_ERROR_MESSAGE_LENGTH;

    /// Group tag field is valid.
    pub const HAS_GROUP_ID_FLAG: u8 = 0x08;
}

/// Response setup layout (`ResponseSetupFlyweight`).
pub mod response_setup {
    /// Header length.
    pub const HEADER_LENGTH: usize = 20;
    /// Offset of the session id.
    pub const SESSION_ID_FIELD_OFFSET: usize = 8;
    /// Offset of the stream id.
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    /// Offset of the response session id.
    pub const RESPONSE_SESSION_ID_FIELD_OFFSET: usize = 16;
}

/// Resolution entry layout (`ResolutionEntryFlyweight`), relative to the entry start.
pub mod resolution {
    /// IPv4 name-to-address entry.
    pub const RES_TYPE_NAME_TO_IP4_MD: u8 = 0x01;
    /// IPv6 name-to-address entry.
    pub const RES_TYPE_NAME_TO_IP6_MD: u8 = 0x02;
    /// IPv4 address length.
    pub const ADDRESS_LENGTH_IP4: usize = 4;
    /// IPv6 address length.
    pub const ADDRESS_LENGTH_IP6: usize = 16;
    /// Entry describes the sender itself.
    pub const SELF_FLAG: u8 = 0x80;
    /// Offset of the resolution type.
    pub const RES_TYPE_FIELD_OFFSET: usize = 0;
    /// Offset of the entry flags.
    pub const RES_FLAGS_FIELD_OFFSET: usize = 1;
    /// Offset of the UDP port.
    pub const UDP_PORT_FIELD_OFFSET: usize = 2;
    /// Offset of the age in ms.
    pub const AGE_IN_MS_FIELD_OFFSET: usize = 4;
    /// Offset of the address.
    pub const ADDRESS_FIELD_OFFSET: usize = 8;
    /// Offset of the name (length-prefixed i16) for IPv4 entries.
    pub const NAME_FIELD_OFFSET_IP4: usize = ADDRESS_FIELD_OFFSET + ADDRESS_LENGTH_IP4;
    /// Offset of the name (length-prefixed i16) for IPv6 entries.
    pub const NAME_FIELD_OFFSET_IP6: usize = ADDRESS_FIELD_OFFSET + ADDRESS_LENGTH_IP6;
    /// Max name length.
    pub const MAX_NAME_LENGTH: usize = 512;
}

/// Errors produced when decoding frames.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    /// The bytes do not form a well-formed frame (Req 5.3).
    #[error("malformed frame: {0}")]
    Malformed(String),
    /// The version field is not supported (Req 5.4).
    #[error("unsupported frame version {0}")]
    UnsupportedVersion(u8),
    /// The type field is not a known frame type (Req 5.5).
    #[error("unknown frame type {0:#06x}")]
    UnknownType(u16),
}

/// Data or pad frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DataHeader {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub term_offset: i32,
    pub session_id: i32,
    pub stream_id: i32,
    pub term_id: i32,
    pub reserved_value: i64,
}

/// Setup frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SetupHeader {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub term_offset: i32,
    pub session_id: i32,
    pub stream_id: i32,
    pub initial_term_id: i32,
    pub active_term_id: i32,
    pub term_length: i32,
    pub mtu: i32,
    pub ttl: i32,
}

/// Status message frame. Bytes past the fixed header are application-specific feedback
/// (e.g. the 8-byte group tag used by tagged flow control).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StatusMessage {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub session_id: i32,
    pub stream_id: i32,
    pub consumption_term_id: i32,
    pub consumption_term_offset: i32,
    pub receiver_window: i32,
    pub receiver_id: i64,
    pub application_specific_feedback: Vec<u8>,
}

impl StatusMessage {
    /// Group tag carried in the feedback, if exactly 8 bytes are present.
    pub fn group_tag(&self) -> Option<i64> {
        <[u8; 8]>::try_from(self.application_specific_feedback.as_slice())
            .ok()
            .map(i64::from_le_bytes)
    }
}

/// NAK frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Nak {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub session_id: i32,
    pub stream_id: i32,
    pub term_id: i32,
    pub term_offset: i32,
    pub length: i32,
}

/// RTT measurement frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RttMeasurement {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub session_id: i32,
    pub stream_id: i32,
    pub echo_timestamp: i64,
    pub reception_delta: i64,
    pub receiver_id: i64,
}

/// Error frame.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ErrorFrame {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub session_id: i32,
    pub stream_id: i32,
    pub receiver_id: i64,
    pub group_tag: i64,
    pub error_code: i32,
    /// ASCII error message.
    pub error_message: Vec<u8>,
}

/// Response setup frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResponseSetup {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub session_id: i32,
    pub stream_id: i32,
    pub response_session_id: i32,
}

/// One entry of a resolution frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolutionEntry {
    /// [`resolution::RES_TYPE_NAME_TO_IP4_MD`] or [`resolution::RES_TYPE_NAME_TO_IP6_MD`].
    pub res_type: u8,
    pub flags: u8,
    pub udp_port: u16,
    pub age_in_ms: i32,
    /// 4 bytes (IPv4) or 16 bytes (IPv6).
    pub address: Vec<u8>,
    /// ASCII name.
    pub name: Vec<u8>,
}

impl ResolutionEntry {
    /// Offset of the name length prefix within the entry for a resolution type.
    pub fn name_offset(res_type: u8) -> Option<usize> {
        match res_type {
            resolution::RES_TYPE_NAME_TO_IP4_MD => Some(resolution::NAME_FIELD_OFFSET_IP4),
            resolution::RES_TYPE_NAME_TO_IP6_MD => Some(resolution::NAME_FIELD_OFFSET_IP6),
            _ => None,
        }
    }

    /// Encoded length of the entry (aligned to 8).
    pub fn encoded_length(&self) -> usize {
        let name_offset =
            Self::name_offset(self.res_type).unwrap_or(resolution::NAME_FIELD_OFFSET_IP4);
        align8(name_offset + 2 + self.name.len())
    }
}

/// Resolution frame: common header followed by entries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Resolution {
    pub frame_length: i32,
    pub version: u8,
    pub flags: u8,
    pub entries: Vec<ResolutionEntry>,
}

/// A decoded Aeron frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// DATA frame with its payload (`frame_length - 32` bytes; empty for heartbeats).
    Data {
        header: DataHeader,
        payload: Vec<u8>,
    },
    /// PAD frame (only the header is carried; `frame_length` covers the padded region).
    Pad(DataHeader),
    /// SETUP frame.
    Setup(SetupHeader),
    /// Status message.
    StatusMessage(StatusMessage),
    /// NAK.
    Nak(Nak),
    /// RTT measurement.
    Rttm(RttMeasurement),
    /// Error.
    Error(ErrorFrame),
    /// Response setup.
    ResponseSetup(ResponseSetup),
    /// Name resolution.
    Resolution(Resolution),
}

impl Frame {
    /// Wire frame type id.
    pub fn frame_type(&self) -> u16 {
        match self {
            Frame::Data { .. } => frame_type::DATA,
            Frame::Pad(_) => frame_type::PAD,
            Frame::Setup(_) => frame_type::SETUP,
            Frame::StatusMessage(_) => frame_type::SM,
            Frame::Nak(_) => frame_type::NAK,
            Frame::Rttm(_) => frame_type::RTTM,
            Frame::Error(_) => frame_type::ERR,
            Frame::ResponseSetup(_) => frame_type::RSP_SETUP,
            Frame::Resolution(_) => frame_type::RES,
        }
    }

    /// Short upstream name of the frame type.
    pub fn type_name(&self) -> &'static str {
        frame_type_name(self.frame_type())
    }

    /// `(frame_length, version, flags)` of the common header.
    pub fn common_header(&self) -> (i32, u8, u8) {
        match self {
            Frame::Data { header, .. } | Frame::Pad(header) => {
                (header.frame_length, header.version, header.flags)
            }
            Frame::Setup(h) => (h.frame_length, h.version, h.flags),
            Frame::StatusMessage(h) => (h.frame_length, h.version, h.flags),
            Frame::Nak(h) => (h.frame_length, h.version, h.flags),
            Frame::Rttm(h) => (h.frame_length, h.version, h.flags),
            Frame::Error(h) => (h.frame_length, h.version, h.flags),
            Frame::ResponseSetup(h) => (h.frame_length, h.version, h.flags),
            Frame::Resolution(h) => (h.frame_length, h.version, h.flags),
        }
    }

    /// Number of bytes produced by [`FrameCodec::encode`].
    pub fn encoded_length(&self) -> usize {
        match self {
            Frame::Data { payload, .. } => data::HEADER_LENGTH + payload.len(),
            Frame::Pad(_) => data::HEADER_LENGTH,
            Frame::Setup(_) => setup::HEADER_LENGTH,
            Frame::StatusMessage(sm) => {
                status_message::HEADER_LENGTH + sm.application_specific_feedback.len()
            }
            Frame::Nak(_) => nak::HEADER_LENGTH,
            Frame::Rttm(_) => rttm::HEADER_LENGTH,
            Frame::Error(e) => error::HEADER_LENGTH + e.error_message.len(),
            Frame::ResponseSetup(_) => response_setup::HEADER_LENGTH,
            Frame::Resolution(r) => {
                MIN_HEADER_LENGTH
                    + r.entries
                        .iter()
                        .map(ResolutionEntry::encoded_length)
                        .sum::<usize>()
            }
        }
    }
}

/// Upstream short name for a frame type id.
pub fn frame_type_name(frame_type: u16) -> &'static str {
    match frame_type {
        frame_type::PAD => "PAD",
        frame_type::DATA => "DATA",
        frame_type::NAK => "NAK",
        frame_type::SM => "SM",
        frame_type::ERR => "ERR",
        frame_type::SETUP => "SETUP",
        frame_type::RTTM => "RTTM",
        frame_type::RES => "RES",
        frame_type::ATS_DATA => "ATS_DATA",
        frame_type::ATS_SM => "ATS_SM",
        frame_type::ATS_SETUP => "ATS_SETUP",
        frame_type::RSP_SETUP => "RSP_SETUP",
        frame_type::EXT => "EXT",
        _ => "unknown",
    }
}

#[inline]
const fn align8(value: usize) -> usize {
    (value + 7) & !7
}

/// Little-endian reader over a byte slice with bounds already validated by the caller.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn u8(&self, offset: usize) -> u8 {
        self.0[offset]
    }

    fn u16(&self, offset: usize) -> u16 {
        u16::from_le_bytes([self.0[offset], self.0[offset + 1]])
    }

    fn i16(&self, offset: usize) -> i16 {
        self.u16(offset) as i16
    }

    fn i32(&self, offset: usize) -> i32 {
        i32::from_le_bytes(self.0[offset..offset + 4].try_into().expect("4 bytes"))
    }

    fn i64(&self, offset: usize) -> i64 {
        i64::from_le_bytes(self.0[offset..offset + 8].try_into().expect("8 bytes"))
    }
}

/// Little-endian writer appending to a `Vec<u8>`.
struct Writer<'a> {
    out: &'a mut Vec<u8>,
    start: usize,
}

impl Writer<'_> {
    fn put(&mut self, offset: usize, bytes: &[u8]) {
        let at = self.start + offset;
        if self.out.len() < at + bytes.len() {
            self.out.resize(at + bytes.len(), 0);
        }
        self.out[at..at + bytes.len()].copy_from_slice(bytes);
    }

    fn common(&mut self, frame_length: i32, version: u8, flags: u8, frame_type: u16) {
        self.put(FRAME_LENGTH_FIELD_OFFSET, &frame_length.to_le_bytes());
        self.put(VERSION_FIELD_OFFSET, &[version]);
        self.put(FLAGS_FIELD_OFFSET, &[flags]);
        self.put(TYPE_FIELD_OFFSET, &frame_type.to_le_bytes());
    }

    fn i32(&mut self, offset: usize, v: i32) {
        self.put(offset, &v.to_le_bytes());
    }

    fn i64(&mut self, offset: usize, v: i64) {
        self.put(offset, &v.to_le_bytes());
    }
}

/// Encoder/decoder for [`Frame`]s.
#[derive(Debug, Default, Clone, Copy)]
pub struct FrameCodec;

impl FrameCodec {
    /// Decodes the frame at the start of `bytes`. Returns the frame and the number of bytes
    /// it occupies in `bytes` (the next frame in a batched datagram starts at the aligned
    /// value of that length for DATA/PAD frames).
    pub fn decode(bytes: &[u8]) -> Result<(Frame, usize), FrameError> {
        if bytes.len() < MIN_HEADER_LENGTH {
            return Err(FrameError::Malformed(format!(
                "length {} shorter than common header {MIN_HEADER_LENGTH}",
                bytes.len()
            )));
        }
        let r = Reader(bytes);
        let frame_length = r.i32(FRAME_LENGTH_FIELD_OFFSET);
        let version = r.u8(VERSION_FIELD_OFFSET);
        let flags = r.u8(FLAGS_FIELD_OFFSET);
        let ftype = r.u16(TYPE_FIELD_OFFSET);

        if version != CURRENT_VERSION {
            return Err(FrameError::UnsupportedVersion(version));
        }
        if frame_length < 0 {
            return Err(FrameError::Malformed(format!(
                "negative frame length {frame_length}"
            )));
        }
        let declared = frame_length as usize;

        let require = |needed: usize, what: &str| -> Result<(), FrameError> {
            if bytes.len() < needed {
                return Err(FrameError::Malformed(format!(
                    "{what}: datagram length {} < required {needed}",
                    bytes.len()
                )));
            }
            Ok(())
        };
        let require_declared = |min: usize, what: &str| -> Result<(), FrameError> {
            if declared < min {
                return Err(FrameError::Malformed(format!(
                    "{what}: frame length {declared} < header length {min}"
                )));
            }
            Ok(())
        };

        match ftype {
            frame_type::DATA | frame_type::PAD => {
                require(data::HEADER_LENGTH, "DATA/PAD header")?;
                let header = DataHeader {
                    frame_length,
                    version,
                    flags,
                    term_offset: r.i32(data::TERM_OFFSET_FIELD_OFFSET),
                    session_id: r.i32(data::SESSION_ID_FIELD_OFFSET),
                    stream_id: r.i32(data::STREAM_ID_FIELD_OFFSET),
                    term_id: r.i32(data::TERM_ID_FIELD_OFFSET),
                    reserved_value: r.i64(data::RESERVED_VALUE_OFFSET),
                };
                if ftype == frame_type::PAD {
                    // Pad frames are sent header-only; frame_length covers the padded region.
                    require_declared(data::HEADER_LENGTH, "PAD")?;
                    return Ok((Frame::Pad(header), data::HEADER_LENGTH));
                }
                if declared == 0 {
                    // Heartbeat: header only, zero frame length.
                    return Ok((
                        Frame::Data {
                            header,
                            payload: Vec::new(),
                        },
                        data::HEADER_LENGTH,
                    ));
                }
                require_declared(data::HEADER_LENGTH, "DATA")?;
                require(declared, "DATA payload")?;
                Ok((
                    Frame::Data {
                        header,
                        payload: bytes[data::HEADER_LENGTH..declared].to_vec(),
                    },
                    declared,
                ))
            }
            frame_type::SETUP => {
                require_declared(setup::HEADER_LENGTH, "SETUP")?;
                require(setup::HEADER_LENGTH, "SETUP")?;
                Ok((
                    Frame::Setup(SetupHeader {
                        frame_length,
                        version,
                        flags,
                        term_offset: r.i32(setup::TERM_OFFSET_FIELD_OFFSET),
                        session_id: r.i32(setup::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(setup::STREAM_ID_FIELD_OFFSET),
                        initial_term_id: r.i32(setup::INITIAL_TERM_ID_FIELD_OFFSET),
                        active_term_id: r.i32(setup::ACTIVE_TERM_ID_FIELD_OFFSET),
                        term_length: r.i32(setup::TERM_LENGTH_FIELD_OFFSET),
                        mtu: r.i32(setup::MTU_LENGTH_FIELD_OFFSET),
                        ttl: r.i32(setup::TTL_FIELD_OFFSET),
                    }),
                    setup::HEADER_LENGTH,
                ))
            }
            frame_type::SM => {
                require_declared(status_message::HEADER_LENGTH, "SM")?;
                require(declared, "SM")?;
                Ok((
                    Frame::StatusMessage(StatusMessage {
                        frame_length,
                        version,
                        flags,
                        session_id: r.i32(status_message::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(status_message::STREAM_ID_FIELD_OFFSET),
                        consumption_term_id: r
                            .i32(status_message::CONSUMPTION_TERM_ID_FIELD_OFFSET),
                        consumption_term_offset: r
                            .i32(status_message::CONSUMPTION_TERM_OFFSET_FIELD_OFFSET),
                        receiver_window: r.i32(status_message::RECEIVER_WINDOW_FIELD_OFFSET),
                        receiver_id: r.i64(status_message::RECEIVER_ID_FIELD_OFFSET),
                        application_specific_feedback: bytes
                            [status_message::HEADER_LENGTH..declared]
                            .to_vec(),
                    }),
                    declared,
                ))
            }
            frame_type::NAK => {
                require_declared(nak::HEADER_LENGTH, "NAK")?;
                require(nak::HEADER_LENGTH, "NAK")?;
                Ok((
                    Frame::Nak(Nak {
                        frame_length,
                        version,
                        flags,
                        session_id: r.i32(nak::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(nak::STREAM_ID_FIELD_OFFSET),
                        term_id: r.i32(nak::TERM_ID_FIELD_OFFSET),
                        term_offset: r.i32(nak::TERM_OFFSET_FIELD_OFFSET),
                        length: r.i32(nak::LENGTH_FIELD_OFFSET),
                    }),
                    nak::HEADER_LENGTH,
                ))
            }
            frame_type::RTTM => {
                require_declared(rttm::HEADER_LENGTH, "RTTM")?;
                require(rttm::HEADER_LENGTH, "RTTM")?;
                Ok((
                    Frame::Rttm(RttMeasurement {
                        frame_length,
                        version,
                        flags,
                        session_id: r.i32(rttm::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(rttm::STREAM_ID_FIELD_OFFSET),
                        echo_timestamp: r.i64(rttm::ECHO_TIMESTAMP_FIELD_OFFSET),
                        reception_delta: r.i64(rttm::RECEPTION_DELTA_FIELD_OFFSET),
                        receiver_id: r.i64(rttm::RECEIVER_ID_FIELD_OFFSET),
                    }),
                    rttm::HEADER_LENGTH,
                ))
            }
            frame_type::ERR => {
                require_declared(error::HEADER_LENGTH, "ERR")?;
                require(error::HEADER_LENGTH, "ERR")?;
                let message_length = r.i32(error::ERROR_STRING_FIELD_OFFSET);
                if message_length < 0 {
                    return Err(FrameError::Malformed(format!(
                        "ERR: negative message length {message_length}"
                    )));
                }
                let end = error::HEADER_LENGTH + message_length as usize;
                if declared < end {
                    return Err(FrameError::Malformed(format!(
                        "ERR: frame length {declared} < header + message {end}"
                    )));
                }
                require(end, "ERR message")?;
                Ok((
                    Frame::Error(ErrorFrame {
                        frame_length,
                        version,
                        flags,
                        session_id: r.i32(error::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(error::STREAM_ID_FIELD_OFFSET),
                        receiver_id: r.i64(error::RECEIVER_ID_FIELD_OFFSET),
                        group_tag: r.i64(error::GROUP_TAG_FIELD_OFFSET),
                        error_code: r.i32(error::ERROR_CODE_FIELD_OFFSET),
                        error_message: bytes[error::HEADER_LENGTH..end].to_vec(),
                    }),
                    end,
                ))
            }
            frame_type::RSP_SETUP => {
                require_declared(response_setup::HEADER_LENGTH, "RSP_SETUP")?;
                require(response_setup::HEADER_LENGTH, "RSP_SETUP")?;
                Ok((
                    Frame::ResponseSetup(ResponseSetup {
                        frame_length,
                        version,
                        flags,
                        session_id: r.i32(response_setup::SESSION_ID_FIELD_OFFSET),
                        stream_id: r.i32(response_setup::STREAM_ID_FIELD_OFFSET),
                        response_session_id: r
                            .i32(response_setup::RESPONSE_SESSION_ID_FIELD_OFFSET),
                    }),
                    response_setup::HEADER_LENGTH,
                ))
            }
            frame_type::RES => {
                require_declared(MIN_HEADER_LENGTH, "RES")?;
                require(declared, "RES")?;
                let mut entries = Vec::new();
                let mut offset = MIN_HEADER_LENGTH;
                while offset < declared {
                    let entry = &bytes[offset..declared];
                    let er = Reader(entry);
                    let res_type = er.u8(resolution::RES_TYPE_FIELD_OFFSET);
                    let name_offset = ResolutionEntry::name_offset(res_type).ok_or_else(|| {
                        FrameError::Malformed(format!("RES: unknown resolution type {res_type}"))
                    })?;
                    if entry.len() < name_offset + 2 {
                        return Err(FrameError::Malformed("RES: truncated entry".into()));
                    }
                    let name_length = er.i16(name_offset);
                    if name_length < 0 || name_length as usize > resolution::MAX_NAME_LENGTH {
                        return Err(FrameError::Malformed(format!(
                            "RES: invalid name length {name_length}"
                        )));
                    }
                    let name_end = name_offset + 2 + name_length as usize;
                    let entry_length = align8(name_end);
                    if entry.len() < entry_length {
                        return Err(FrameError::Malformed("RES: truncated entry name".into()));
                    }
                    entries.push(ResolutionEntry {
                        res_type,
                        flags: er.u8(resolution::RES_FLAGS_FIELD_OFFSET),
                        udp_port: er.u16(resolution::UDP_PORT_FIELD_OFFSET),
                        age_in_ms: er.i32(resolution::AGE_IN_MS_FIELD_OFFSET),
                        address: entry[resolution::ADDRESS_FIELD_OFFSET..name_offset].to_vec(),
                        name: entry[name_offset + 2..name_end].to_vec(),
                    });
                    offset += entry_length;
                }
                Ok((
                    Frame::Resolution(Resolution {
                        frame_length,
                        version,
                        flags,
                        entries,
                    }),
                    declared,
                ))
            }
            other => Err(FrameError::UnknownType(other)),
        }
    }

    /// Appends the wire encoding of `frame` to `out` and returns the number of bytes written.
    /// Header fields are written exactly as given (including `frame_length`).
    pub fn encode(frame: &Frame, out: &mut Vec<u8>) -> usize {
        let start = out.len();
        let length = frame.encoded_length();
        out.resize(start + length, 0);
        let mut w = Writer { out, start };
        let (frame_length, version, flags) = frame.common_header();
        w.common(frame_length, version, flags, frame.frame_type());

        match frame {
            Frame::Data { header, .. } | Frame::Pad(header) => {
                w.i32(data::TERM_OFFSET_FIELD_OFFSET, header.term_offset);
                w.i32(data::SESSION_ID_FIELD_OFFSET, header.session_id);
                w.i32(data::STREAM_ID_FIELD_OFFSET, header.stream_id);
                w.i32(data::TERM_ID_FIELD_OFFSET, header.term_id);
                w.i64(data::RESERVED_VALUE_OFFSET, header.reserved_value);
                if let Frame::Data { payload, .. } = frame {
                    w.put(data::DATA_OFFSET, payload);
                }
            }
            Frame::Setup(h) => {
                w.i32(setup::TERM_OFFSET_FIELD_OFFSET, h.term_offset);
                w.i32(setup::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(setup::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i32(setup::INITIAL_TERM_ID_FIELD_OFFSET, h.initial_term_id);
                w.i32(setup::ACTIVE_TERM_ID_FIELD_OFFSET, h.active_term_id);
                w.i32(setup::TERM_LENGTH_FIELD_OFFSET, h.term_length);
                w.i32(setup::MTU_LENGTH_FIELD_OFFSET, h.mtu);
                w.i32(setup::TTL_FIELD_OFFSET, h.ttl);
            }
            Frame::StatusMessage(h) => {
                w.i32(status_message::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(status_message::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i32(
                    status_message::CONSUMPTION_TERM_ID_FIELD_OFFSET,
                    h.consumption_term_id,
                );
                w.i32(
                    status_message::CONSUMPTION_TERM_OFFSET_FIELD_OFFSET,
                    h.consumption_term_offset,
                );
                w.i32(
                    status_message::RECEIVER_WINDOW_FIELD_OFFSET,
                    h.receiver_window,
                );
                w.i64(status_message::RECEIVER_ID_FIELD_OFFSET, h.receiver_id);
                w.put(
                    status_message::APP_SPECIFIC_FEEDBACK_FIELD_OFFSET,
                    &h.application_specific_feedback,
                );
            }
            Frame::Nak(h) => {
                w.i32(nak::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(nak::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i32(nak::TERM_ID_FIELD_OFFSET, h.term_id);
                w.i32(nak::TERM_OFFSET_FIELD_OFFSET, h.term_offset);
                w.i32(nak::LENGTH_FIELD_OFFSET, h.length);
            }
            Frame::Rttm(h) => {
                w.i32(rttm::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(rttm::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i64(rttm::ECHO_TIMESTAMP_FIELD_OFFSET, h.echo_timestamp);
                w.i64(rttm::RECEPTION_DELTA_FIELD_OFFSET, h.reception_delta);
                w.i64(rttm::RECEIVER_ID_FIELD_OFFSET, h.receiver_id);
            }
            Frame::Error(h) => {
                w.i32(error::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(error::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i64(error::RECEIVER_ID_FIELD_OFFSET, h.receiver_id);
                w.i64(error::GROUP_TAG_FIELD_OFFSET, h.group_tag);
                w.i32(error::ERROR_CODE_FIELD_OFFSET, h.error_code);
                w.i32(
                    error::ERROR_STRING_FIELD_OFFSET,
                    h.error_message.len() as i32,
                );
                w.put(error::HEADER_LENGTH, &h.error_message);
            }
            Frame::ResponseSetup(h) => {
                w.i32(response_setup::SESSION_ID_FIELD_OFFSET, h.session_id);
                w.i32(response_setup::STREAM_ID_FIELD_OFFSET, h.stream_id);
                w.i32(
                    response_setup::RESPONSE_SESSION_ID_FIELD_OFFSET,
                    h.response_session_id,
                );
            }
            Frame::Resolution(h) => {
                let mut offset = MIN_HEADER_LENGTH;
                for entry in &h.entries {
                    let name_offset = ResolutionEntry::name_offset(entry.res_type)
                        .unwrap_or(resolution::NAME_FIELD_OFFSET_IP4);
                    w.put(
                        offset + resolution::RES_TYPE_FIELD_OFFSET,
                        &[entry.res_type],
                    );
                    w.put(offset + resolution::RES_FLAGS_FIELD_OFFSET, &[entry.flags]);
                    w.put(
                        offset + resolution::UDP_PORT_FIELD_OFFSET,
                        &entry.udp_port.to_le_bytes(),
                    );
                    w.i32(offset + resolution::AGE_IN_MS_FIELD_OFFSET, entry.age_in_ms);
                    let address_length = name_offset - resolution::ADDRESS_FIELD_OFFSET;
                    let mut address = entry.address.clone();
                    address.resize(address_length, 0);
                    w.put(offset + resolution::ADDRESS_FIELD_OFFSET, &address);
                    w.put(
                        offset + name_offset,
                        &(entry.name.len() as i16).to_le_bytes(),
                    );
                    w.put(offset + name_offset + 2, &entry.name);
                    offset += entry.encoded_length();
                }
            }
        }
        length
    }

    /// Encodes `frame` into a new vector.
    pub fn to_bytes(frame: &Frame) -> Vec<u8> {
        let mut out = Vec::with_capacity(frame.encoded_length());
        Self::encode(frame, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_frame_layout() {
        let frame = Frame::Data {
            header: DataHeader {
                frame_length: 36,
                version: 0,
                flags: data::BEGIN_AND_END_FLAGS,
                term_offset: 64,
                session_id: 1,
                stream_id: 2,
                term_id: 3,
                reserved_value: 4,
            },
            payload: vec![9, 8, 7, 6],
        };
        let bytes = FrameCodec::to_bytes(&frame);
        assert_eq!(bytes.len(), 36);
        assert_eq!(&bytes[0..4], &36i32.to_le_bytes());
        assert_eq!(bytes[5], 0xC0);
        assert_eq!(&bytes[6..8], &[1, 0]);
        assert_eq!(&bytes[8..12], &64i32.to_le_bytes());
        assert_eq!(&bytes[24..32], &4i64.to_le_bytes());
        assert_eq!(&bytes[32..], &[9, 8, 7, 6]);
        assert_eq!(FrameCodec::decode(&bytes).unwrap(), (frame, 36));
    }

    #[test]
    fn heartbeat_and_pad_frames_decode_header_only() {
        let mut bytes = vec![0u8; 32];
        bytes[6] = frame_type::DATA as u8;
        let (frame, used) = FrameCodec::decode(&bytes).unwrap();
        assert!(matches!(frame, Frame::Data { ref payload, .. } if payload.is_empty()));
        assert_eq!(used, 32);

        bytes[0..4].copy_from_slice(&1024i32.to_le_bytes());
        bytes[6] = frame_type::PAD as u8;
        let (frame, used) = FrameCodec::decode(&bytes).unwrap();
        assert!(matches!(
            frame,
            Frame::Pad(DataHeader {
                frame_length: 1024,
                ..
            })
        ));
        assert_eq!(used, 32);
    }
}
