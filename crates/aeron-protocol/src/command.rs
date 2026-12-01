//! Driver <-> client control protocol (Req 8.2, 8.3), following `io.aeron.command.*` at 1.53.0.
//!
//! Commands are written by clients to the to-driver ring buffer; responses are broadcast by
//! the driver on the to-clients buffer. Messages are SBE-less flyweights: little-endian
//! fixed fields followed by Agrona-style strings (`length: i32 | ASCII bytes`).

/// Message type ids (`ControlProtocolEvents`).
pub mod event {
    // Commands to the driver.
    pub const ADD_PUBLICATION: i32 = 0x01;
    pub const REMOVE_PUBLICATION: i32 = 0x02;
    pub const ADD_EXCLUSIVE_PUBLICATION: i32 = 0x03;
    pub const ADD_SUBSCRIPTION: i32 = 0x04;
    pub const REMOVE_SUBSCRIPTION: i32 = 0x05;
    pub const CLIENT_KEEPALIVE: i32 = 0x06;
    pub const ADD_DESTINATION: i32 = 0x07;
    pub const REMOVE_DESTINATION: i32 = 0x08;
    pub const ADD_COUNTER: i32 = 0x09;
    pub const REMOVE_COUNTER: i32 = 0x0A;
    pub const CLIENT_CLOSE: i32 = 0x0B;
    pub const ADD_RCV_DESTINATION: i32 = 0x0C;
    pub const REMOVE_RCV_DESTINATION: i32 = 0x0D;
    pub const TERMINATE_DRIVER: i32 = 0x0E;
    pub const ADD_STATIC_COUNTER: i32 = 0x0F;
    pub const REJECT_IMAGE: i32 = 0x10;
    pub const REMOVE_DESTINATION_BY_ID: i32 = 0x11;
    pub const GET_NEXT_AVAILABLE_SESSION_ID: i32 = 0x12;

    // Responses to clients.
    pub const ON_ERROR: i32 = 0x0F01;
    pub const ON_AVAILABLE_IMAGE: i32 = 0x0F02;
    pub const ON_PUBLICATION_READY: i32 = 0x0F03;
    pub const ON_OPERATION_SUCCESS: i32 = 0x0F04;
    pub const ON_UNAVAILABLE_IMAGE: i32 = 0x0F05;
    pub const ON_EXCLUSIVE_PUBLICATION_READY: i32 = 0x0F06;
    pub const ON_SUBSCRIPTION_READY: i32 = 0x0F07;
    pub const ON_COUNTER_READY: i32 = 0x0F08;
    pub const ON_UNAVAILABLE_COUNTER: i32 = 0x0F09;
    pub const ON_CLIENT_TIMEOUT: i32 = 0x0F0A;
    pub const ON_STATIC_COUNTER: i32 = 0x0F0B;
    pub const ON_PUBLICATION_ERROR: i32 = 0x0F0C;
    pub const ON_NEXT_AVAILABLE_SESSION_ID: i32 = 0x0F0D;
}

/// Control protocol semantic version (1.0.0).
pub const CONTROL_PROTOCOL_SEMANTIC_VERSION: i32 = crate::cnc::semantic_version_compose(1, 0, 0);

/// Error codes carried by `ON_ERROR` (`io.aeron.ErrorCode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum ErrorCode {
    Unused = 0,
    InvalidChannel = 1,
    UnknownSubscription = 2,
    UnknownPublication = 3,
    ChannelEndpointError = 4,
    UnknownCounter = 5,
    UnknownCommandTypeId = 6,
    MalformedCommand = 7,
    NotSupported = 8,
    UnknownHost = 9,
    ResourceTemporarilyUnavailable = 10,
    GenericError = 11,
    StorageSpace = 12,
    ImageRejected = 13,
    PublicationRevoked = 14,
    UnknownCodeValue = -1,
}

impl ErrorCode {
    /// Wire value.
    pub fn value(self) -> i32 {
        self as i32
    }

    /// Maps a wire value to a code (`UnknownCodeValue` when unrecognised).
    pub fn from_value(value: i32) -> Self {
        use ErrorCode::*;
        match value {
            0 => Unused,
            1 => InvalidChannel,
            2 => UnknownSubscription,
            3 => UnknownPublication,
            4 => ChannelEndpointError,
            5 => UnknownCounter,
            6 => UnknownCommandTypeId,
            7 => MalformedCommand,
            8 => NotSupported,
            9 => UnknownHost,
            10 => ResourceTemporarilyUnavailable,
            11 => GenericError,
            12 => StorageSpace,
            13 => ImageRejected,
            14 => PublicationRevoked,
            _ => UnknownCodeValue,
        }
    }
}

/// Errors from encoding or decoding control messages.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommandError {
    /// Message is too short or its string/byte fields overrun the message.
    #[error("malformed control message: {0}")]
    Malformed(String),
    /// Output buffer too small for the encoded message.
    #[error("buffer of {capacity} bytes too small for message of {required} bytes")]
    BufferTooSmall { required: usize, capacity: usize },
}

/// Result alias for control messages.
pub type CommandResult<T> = Result<T, CommandError>;

#[inline]
const fn align4(v: usize) -> usize {
    (v + 3) & !3
}

/// Little-endian field reader with bounds checks.
#[derive(Clone, Copy)]
struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn bytes(&self, offset: usize, len: usize) -> CommandResult<&'a [u8]> {
        offset
            .checked_add(len)
            .and_then(|end| self.buf.get(offset..end))
            .ok_or_else(|| {
                CommandError::Malformed(format!(
                    "field at {offset} of length {len} beyond message length {}",
                    self.buf.len()
                ))
            })
    }

    fn i32(&self, offset: usize) -> CommandResult<i32> {
        Ok(i32::from_le_bytes(
            self.bytes(offset, 4)?.try_into().expect("4 bytes"),
        ))
    }

    fn i64(&self, offset: usize) -> CommandResult<i64> {
        Ok(i64::from_le_bytes(
            self.bytes(offset, 8)?.try_into().expect("8 bytes"),
        ))
    }

    /// Length-prefixed byte field at `offset`; returns (bytes, offset after the field).
    fn var(&self, offset: usize) -> CommandResult<(&'a [u8], usize)> {
        let len = self.i32(offset)?;
        if len < 0 {
            return Err(CommandError::Malformed(format!(
                "negative length {len} at {offset}"
            )));
        }
        let bytes = self.bytes(offset + 4, len as usize)?;
        Ok((bytes, offset + 4 + len as usize))
    }

    fn string(&self, offset: usize) -> CommandResult<(&'a str, usize)> {
        let (bytes, end) = self.var(offset)?;
        let s = std::str::from_utf8(bytes)
            .map_err(|e| CommandError::Malformed(format!("invalid string at {offset}: {e}")))?;
        Ok((s, end))
    }
}

/// Little-endian field writer into a pre-sized slice.
struct Writer<'b> {
    buf: &'b mut [u8],
}

impl Writer<'_> {
    fn put(&mut self, offset: usize, bytes: &[u8]) {
        self.buf[offset..offset + bytes.len()].copy_from_slice(bytes);
    }

    fn i32(&mut self, offset: usize, v: i32) {
        self.put(offset, &v.to_le_bytes());
    }

    fn i64(&mut self, offset: usize, v: i64) {
        self.put(offset, &v.to_le_bytes());
    }

    fn var(&mut self, offset: usize, bytes: &[u8]) -> usize {
        self.i32(offset, bytes.len() as i32);
        self.put(offset + 4, bytes);
        offset + 4 + bytes.len()
    }
}

/// A control-protocol message with a fixed wire layout.
pub trait ControlMessage<'a>: Sized {
    /// Encoded length in bytes.
    fn encoded_length(&self) -> usize;

    /// Writes the message into the start of `out`; returns the encoded length.
    fn encode(&self, out: &mut [u8]) -> CommandResult<usize> {
        let length = self.encoded_length();
        if out.len() < length {
            return Err(CommandError::BufferTooSmall {
                required: length,
                capacity: out.len(),
            });
        }
        out[..length].fill(0);
        self.write(&mut Writer {
            buf: &mut out[..length],
        });
        Ok(length)
    }

    /// Encodes into a new vector.
    fn to_vec(&self) -> Vec<u8> {
        let mut out = vec![0u8; self.encoded_length()];
        self.write(&mut Writer { buf: &mut out });
        out
    }

    /// Decodes a message, validating its length like upstream `validateLength`.
    fn decode(buf: &'a [u8]) -> CommandResult<Self>;

    #[doc(hidden)]
    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>);
}

fn check_min(buf: &[u8], min: usize, what: &str) -> CommandResult<()> {
    if buf.len() < min {
        return Err(CommandError::Malformed(format!(
            "{what} too short: length={}",
            buf.len()
        )));
    }
    Ok(())
}

/// Correlated message layout (`CorrelatedMessageFlyweight`).
pub mod correlated {
    pub const CLIENT_ID_FIELD_OFFSET: usize = 0;
    pub const CORRELATION_ID_FIELD_OFFSET: usize = 8;
    pub const LENGTH: usize = 16;
}

/// `CLIENT_KEEPALIVE`, `CLIENT_CLOSE` and other messages carrying only ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CorrelatedMessage {
    pub client_id: i64,
    pub correlation_id: i64,
}

impl<'a> ControlMessage<'a> for CorrelatedMessage {
    fn encoded_length(&self) -> usize {
        correlated::LENGTH
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, correlated::LENGTH, "correlated message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
    }
}

/// `ADD_PUBLICATION` / `ADD_EXCLUSIVE_PUBLICATION` (`PublicationMessageFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationMessage<'a> {
    pub client_id: i64,
    pub correlation_id: i64,
    pub stream_id: i32,
    pub channel: &'a str,
}

impl PublicationMessage<'_> {
    pub const STREAM_ID_FIELD_OFFSET: usize = 16;
    pub const CHANNEL_OFFSET: usize = 20;
    pub const MINIMUM_LENGTH: usize = 24;
}

impl<'a> ControlMessage<'a> for PublicationMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::CHANNEL_OFFSET + 4 + self.channel.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "publication message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            stream_id: r.i32(Self::STREAM_ID_FIELD_OFFSET)?,
            channel: r.string(Self::CHANNEL_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.i32(Self::STREAM_ID_FIELD_OFFSET, self.stream_id);
        w.var(Self::CHANNEL_OFFSET, self.channel.as_bytes());
    }
}

/// `ADD_SUBSCRIPTION` (`SubscriptionMessageFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionMessage<'a> {
    pub client_id: i64,
    pub correlation_id: i64,
    pub registration_correlation_id: i64,
    pub stream_id: i32,
    pub channel: &'a str,
}

impl SubscriptionMessage<'_> {
    pub const REGISTRATION_CORRELATION_ID_OFFSET: usize = 16;
    pub const STREAM_ID_OFFSET: usize = 24;
    pub const CHANNEL_OFFSET: usize = 28;
    pub const MINIMUM_LENGTH: usize = 32;
}

impl<'a> ControlMessage<'a> for SubscriptionMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::CHANNEL_OFFSET + 4 + self.channel.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "subscription message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            registration_correlation_id: r.i64(Self::REGISTRATION_CORRELATION_ID_OFFSET)?,
            stream_id: r.i32(Self::STREAM_ID_OFFSET)?,
            channel: r.string(Self::CHANNEL_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.i64(
            Self::REGISTRATION_CORRELATION_ID_OFFSET,
            self.registration_correlation_id,
        );
        w.i32(Self::STREAM_ID_OFFSET, self.stream_id);
        w.var(Self::CHANNEL_OFFSET, self.channel.as_bytes());
    }
}

/// `REMOVE_SUBSCRIPTION` / `REMOVE_COUNTER` / `REMOVE_PUBLICATION` (`RemoveMessageFlyweight`,
/// `RemovePublicationFlyweight`). `flags` is only present for publications (`Some`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoveMessage {
    pub client_id: i64,
    pub correlation_id: i64,
    pub registration_id: i64,
    /// `RemovePublicationFlyweight` flags (`FLAG_REVOKE` = 1).
    pub flags: Option<i64>,
}

impl RemoveMessage {
    pub const REGISTRATION_ID_FIELD_OFFSET: usize = 16;
    pub const MINIMUM_LENGTH: usize = 24;
    pub const FLAGS_FIELD_OFFSET: usize = 24;
    pub const PUBLICATION_LENGTH: usize = 32;
    pub const FLAG_REVOKE: i64 = 1;

    /// `true` if the revoke flag is set.
    pub fn revoke(&self) -> bool {
        self.flags.is_some_and(|f| f & Self::FLAG_REVOKE != 0)
    }
}

impl<'a> ControlMessage<'a> for RemoveMessage {
    fn encoded_length(&self) -> usize {
        if self.flags.is_some() {
            Self::PUBLICATION_LENGTH
        } else {
            Self::MINIMUM_LENGTH
        }
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "remove message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            registration_id: r.i64(Self::REGISTRATION_ID_FIELD_OFFSET)?,
            flags: if buf.len() >= Self::PUBLICATION_LENGTH {
                Some(r.i64(Self::FLAGS_FIELD_OFFSET)?)
            } else {
                None
            },
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.i64(Self::REGISTRATION_ID_FIELD_OFFSET, self.registration_id);
        if let Some(flags) = self.flags {
            w.i64(Self::FLAGS_FIELD_OFFSET, flags);
        }
    }
}

/// `ADD/REMOVE_DESTINATION`, `ADD/REMOVE_RCV_DESTINATION` (`DestinationMessageFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DestinationMessage<'a> {
    pub client_id: i64,
    pub correlation_id: i64,
    pub registration_correlation_id: i64,
    pub channel: &'a str,
}

impl DestinationMessage<'_> {
    pub const REGISTRATION_CORRELATION_ID_OFFSET: usize = 16;
    pub const CHANNEL_OFFSET: usize = 24;
    pub const MINIMUM_LENGTH: usize = 28;
}

impl<'a> ControlMessage<'a> for DestinationMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::CHANNEL_OFFSET + 4 + self.channel.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "destination message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            registration_correlation_id: r.i64(Self::REGISTRATION_CORRELATION_ID_OFFSET)?,
            channel: r.string(Self::CHANNEL_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.i64(
            Self::REGISTRATION_CORRELATION_ID_OFFSET,
            self.registration_correlation_id,
        );
        w.var(Self::CHANNEL_OFFSET, self.channel.as_bytes());
    }
}

/// `ADD_COUNTER` (`CounterMessageFlyweight`): key padded to 4 bytes, then the label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CounterMessage<'a> {
    pub client_id: i64,
    pub correlation_id: i64,
    pub type_id: i32,
    pub key: &'a [u8],
    pub label: &'a [u8],
}

impl CounterMessage<'_> {
    pub const COUNTER_TYPE_ID_FIELD_OFFSET: usize = 16;
    pub const KEY_LENGTH_OFFSET: usize = 20;
    pub const KEY_BUFFER_OFFSET: usize = 24;
    pub const MINIMUM_LENGTH: usize = 28;

    fn label_length_offset(key_length: usize) -> usize {
        Self::KEY_BUFFER_OFFSET + align4(key_length)
    }
}

impl<'a> ControlMessage<'a> for CounterMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::label_length_offset(self.key.len()) + 4 + self.label.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "counter message")?;
        let r = Reader { buf };
        let key_length = r.i32(Self::KEY_LENGTH_OFFSET)?;
        if key_length < 0 {
            return Err(CommandError::Malformed(format!(
                "negative key length {key_length}"
            )));
        }
        let key = r.bytes(Self::KEY_BUFFER_OFFSET, key_length as usize)?;
        let label = r.var(Self::label_length_offset(key_length as usize))?.0;
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            type_id: r.i32(Self::COUNTER_TYPE_ID_FIELD_OFFSET)?,
            key,
            label,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.i32(Self::COUNTER_TYPE_ID_FIELD_OFFSET, self.type_id);
        w.var(Self::KEY_LENGTH_OFFSET, self.key);
        w.var(Self::label_length_offset(self.key.len()), self.label);
    }
}

/// `TERMINATE_DRIVER` (`TerminateDriverFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminateDriverMessage<'a> {
    pub client_id: i64,
    pub correlation_id: i64,
    pub token: &'a [u8],
}

impl TerminateDriverMessage<'_> {
    pub const TOKEN_LENGTH_OFFSET: usize = 16;
    pub const TOKEN_BUFFER_OFFSET: usize = 20;
    pub const MINIMUM_LENGTH: usize = 20;
}

impl<'a> ControlMessage<'a> for TerminateDriverMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::TOKEN_BUFFER_OFFSET + self.token.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::MINIMUM_LENGTH, "terminate driver message")?;
        let r = Reader { buf };
        Ok(Self {
            client_id: r.i64(correlated::CLIENT_ID_FIELD_OFFSET)?,
            correlation_id: r.i64(correlated::CORRELATION_ID_FIELD_OFFSET)?,
            token: r.var(Self::TOKEN_LENGTH_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(correlated::CLIENT_ID_FIELD_OFFSET, self.client_id);
        w.i64(correlated::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
        w.var(Self::TOKEN_LENGTH_OFFSET, self.token);
    }
}

/// `ON_ERROR` (`ErrorResponseFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorResponse<'a> {
    pub offending_command_correlation_id: i64,
    pub error_code: i32,
    pub error_message: &'a str,
}

impl ErrorResponse<'_> {
    pub const OFFENDING_COMMAND_CORRELATION_ID_OFFSET: usize = 0;
    pub const ERROR_CODE_OFFSET: usize = 8;
    pub const ERROR_MESSAGE_OFFSET: usize = 12;

    /// Typed error code.
    pub fn code(&self) -> ErrorCode {
        ErrorCode::from_value(self.error_code)
    }
}

impl<'a> ControlMessage<'a> for ErrorResponse<'a> {
    fn encoded_length(&self) -> usize {
        Self::ERROR_MESSAGE_OFFSET + 4 + self.error_message.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::ERROR_MESSAGE_OFFSET + 4, "error response")?;
        let r = Reader { buf };
        Ok(Self {
            offending_command_correlation_id: r
                .i64(Self::OFFENDING_COMMAND_CORRELATION_ID_OFFSET)?,
            error_code: r.i32(Self::ERROR_CODE_OFFSET)?,
            error_message: r.string(Self::ERROR_MESSAGE_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(
            Self::OFFENDING_COMMAND_CORRELATION_ID_OFFSET,
            self.offending_command_correlation_id,
        );
        w.i32(Self::ERROR_CODE_OFFSET, self.error_code);
        w.var(Self::ERROR_MESSAGE_OFFSET, self.error_message.as_bytes());
    }
}

/// `ON_AVAILABLE_IMAGE` (`ImageBuffersReadyFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageBuffersReady<'a> {
    pub correlation_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub subscription_registration_id: i64,
    pub subscriber_position_id: i32,
    pub log_file_name: &'a str,
    pub source_identity: &'a str,
}

impl ImageBuffersReady<'_> {
    pub const CORRELATION_ID_OFFSET: usize = 0;
    pub const SESSION_ID_OFFSET: usize = 8;
    pub const STREAM_ID_FIELD_OFFSET: usize = 12;
    pub const SUBSCRIPTION_REGISTRATION_ID_OFFSET: usize = 16;
    pub const SUBSCRIBER_POSITION_ID_OFFSET: usize = 24;
    pub const LOG_FILE_NAME_OFFSET: usize = 28;

    fn source_identity_offset(log_file_name_length: usize) -> usize {
        Self::LOG_FILE_NAME_OFFSET + 4 + align4(log_file_name_length)
    }
}

impl<'a> ControlMessage<'a> for ImageBuffersReady<'a> {
    fn encoded_length(&self) -> usize {
        Self::source_identity_offset(self.log_file_name.len()) + 4 + self.source_identity.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::LOG_FILE_NAME_OFFSET + 4, "image buffers ready")?;
        let r = Reader { buf };
        let (log_file_name, _) = r.string(Self::LOG_FILE_NAME_OFFSET)?;
        let (source_identity, _) = r.string(Self::source_identity_offset(log_file_name.len()))?;
        Ok(Self {
            correlation_id: r.i64(Self::CORRELATION_ID_OFFSET)?,
            session_id: r.i32(Self::SESSION_ID_OFFSET)?,
            stream_id: r.i32(Self::STREAM_ID_FIELD_OFFSET)?,
            subscription_registration_id: r.i64(Self::SUBSCRIPTION_REGISTRATION_ID_OFFSET)?,
            subscriber_position_id: r.i32(Self::SUBSCRIBER_POSITION_ID_OFFSET)?,
            log_file_name,
            source_identity,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_OFFSET, self.correlation_id);
        w.i32(Self::SESSION_ID_OFFSET, self.session_id);
        w.i32(Self::STREAM_ID_FIELD_OFFSET, self.stream_id);
        w.i64(
            Self::SUBSCRIPTION_REGISTRATION_ID_OFFSET,
            self.subscription_registration_id,
        );
        w.i32(
            Self::SUBSCRIBER_POSITION_ID_OFFSET,
            self.subscriber_position_id,
        );
        w.var(Self::LOG_FILE_NAME_OFFSET, self.log_file_name.as_bytes());
        w.var(
            Self::source_identity_offset(self.log_file_name.len()),
            self.source_identity.as_bytes(),
        );
    }
}

/// `ON_PUBLICATION_READY` / `ON_EXCLUSIVE_PUBLICATION_READY` (`PublicationBuffersReadyFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationBuffersReady<'a> {
    pub correlation_id: i64,
    pub registration_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub publication_limit_counter_id: i32,
    pub channel_status_indicator_id: i32,
    pub log_file_name: &'a str,
}

impl PublicationBuffersReady<'_> {
    pub const CORRELATION_ID_OFFSET: usize = 0;
    pub const REGISTRATION_ID_OFFSET: usize = 8;
    pub const SESSION_ID_OFFSET: usize = 16;
    pub const STREAM_ID_FIELD_OFFSET: usize = 20;
    pub const PUBLICATION_LIMIT_COUNTER_ID_OFFSET: usize = 24;
    pub const CHANNEL_STATUS_INDICATOR_ID_OFFSET: usize = 28;
    pub const LOGFILE_FIELD_OFFSET: usize = 32;
}

impl<'a> ControlMessage<'a> for PublicationBuffersReady<'a> {
    fn encoded_length(&self) -> usize {
        Self::LOGFILE_FIELD_OFFSET + 4 + self.log_file_name.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(
            buf,
            Self::LOGFILE_FIELD_OFFSET + 4,
            "publication buffers ready",
        )?;
        let r = Reader { buf };
        Ok(Self {
            correlation_id: r.i64(Self::CORRELATION_ID_OFFSET)?,
            registration_id: r.i64(Self::REGISTRATION_ID_OFFSET)?,
            session_id: r.i32(Self::SESSION_ID_OFFSET)?,
            stream_id: r.i32(Self::STREAM_ID_FIELD_OFFSET)?,
            publication_limit_counter_id: r.i32(Self::PUBLICATION_LIMIT_COUNTER_ID_OFFSET)?,
            channel_status_indicator_id: r.i32(Self::CHANNEL_STATUS_INDICATOR_ID_OFFSET)?,
            log_file_name: r.string(Self::LOGFILE_FIELD_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_OFFSET, self.correlation_id);
        w.i64(Self::REGISTRATION_ID_OFFSET, self.registration_id);
        w.i32(Self::SESSION_ID_OFFSET, self.session_id);
        w.i32(Self::STREAM_ID_FIELD_OFFSET, self.stream_id);
        w.i32(
            Self::PUBLICATION_LIMIT_COUNTER_ID_OFFSET,
            self.publication_limit_counter_id,
        );
        w.i32(
            Self::CHANNEL_STATUS_INDICATOR_ID_OFFSET,
            self.channel_status_indicator_id,
        );
        w.var(Self::LOGFILE_FIELD_OFFSET, self.log_file_name.as_bytes());
    }
}

/// `ON_OPERATION_SUCCESS` (`OperationSucceededFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationSucceeded {
    pub correlation_id: i64,
}

impl OperationSucceeded {
    pub const CORRELATION_ID_FIELD_OFFSET: usize = 0;
    pub const LENGTH: usize = 8;
}

impl<'a> ControlMessage<'a> for OperationSucceeded {
    fn encoded_length(&self) -> usize {
        Self::LENGTH
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::LENGTH, "operation succeeded")?;
        Ok(Self {
            correlation_id: Reader { buf }.i64(Self::CORRELATION_ID_FIELD_OFFSET)?,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_FIELD_OFFSET, self.correlation_id);
    }
}

/// `ON_UNAVAILABLE_IMAGE` (`ImageMessageFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageMessage<'a> {
    pub correlation_id: i64,
    pub subscription_registration_id: i64,
    pub stream_id: i32,
    pub channel: &'a str,
}

impl ImageMessage<'_> {
    pub const CORRELATION_ID_OFFSET: usize = 0;
    pub const SUBSCRIPTION_REGISTRATION_ID_OFFSET: usize = 8;
    pub const STREAM_ID_FIELD_OFFSET: usize = 16;
    pub const CHANNEL_OFFSET: usize = 20;
}

impl<'a> ControlMessage<'a> for ImageMessage<'a> {
    fn encoded_length(&self) -> usize {
        Self::CHANNEL_OFFSET + 4 + self.channel.len()
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::CHANNEL_OFFSET + 4, "image message")?;
        let r = Reader { buf };
        Ok(Self {
            correlation_id: r.i64(Self::CORRELATION_ID_OFFSET)?,
            subscription_registration_id: r.i64(Self::SUBSCRIPTION_REGISTRATION_ID_OFFSET)?,
            stream_id: r.i32(Self::STREAM_ID_FIELD_OFFSET)?,
            channel: r.string(Self::CHANNEL_OFFSET)?.0,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_OFFSET, self.correlation_id);
        w.i64(
            Self::SUBSCRIPTION_REGISTRATION_ID_OFFSET,
            self.subscription_registration_id,
        );
        w.i32(Self::STREAM_ID_FIELD_OFFSET, self.stream_id);
        w.var(Self::CHANNEL_OFFSET, self.channel.as_bytes());
    }
}

/// `ON_SUBSCRIPTION_READY` (`SubscriptionReadyFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionReady {
    pub correlation_id: i64,
    pub channel_status_indicator_id: i32,
}

impl SubscriptionReady {
    pub const CORRELATION_ID_OFFSET: usize = 0;
    pub const CHANNEL_STATUS_INDICATOR_ID_OFFSET: usize = 8;
    pub const LENGTH: usize = 12;
}

impl<'a> ControlMessage<'a> for SubscriptionReady {
    fn encoded_length(&self) -> usize {
        Self::LENGTH
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::LENGTH, "subscription ready")?;
        let r = Reader { buf };
        Ok(Self {
            correlation_id: r.i64(Self::CORRELATION_ID_OFFSET)?,
            channel_status_indicator_id: r.i32(Self::CHANNEL_STATUS_INDICATOR_ID_OFFSET)?,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_OFFSET, self.correlation_id);
        w.i32(
            Self::CHANNEL_STATUS_INDICATOR_ID_OFFSET,
            self.channel_status_indicator_id,
        );
    }
}

/// `ON_COUNTER_READY` / `ON_UNAVAILABLE_COUNTER` (`CounterUpdateFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CounterUpdate {
    pub correlation_id: i64,
    pub counter_id: i32,
}

impl CounterUpdate {
    pub const CORRELATION_ID_OFFSET: usize = 0;
    pub const COUNTER_ID_OFFSET: usize = 8;
    pub const LENGTH: usize = 12;
}

impl<'a> ControlMessage<'a> for CounterUpdate {
    fn encoded_length(&self) -> usize {
        Self::LENGTH
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::LENGTH, "counter update")?;
        let r = Reader { buf };
        Ok(Self {
            correlation_id: r.i64(Self::CORRELATION_ID_OFFSET)?,
            counter_id: r.i32(Self::COUNTER_ID_OFFSET)?,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CORRELATION_ID_OFFSET, self.correlation_id);
        w.i32(Self::COUNTER_ID_OFFSET, self.counter_id);
    }
}

/// `ON_CLIENT_TIMEOUT` (`ClientTimeoutFlyweight`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientTimeout {
    pub client_id: i64,
}

impl ClientTimeout {
    pub const CLIENT_ID_FIELD_OFFSET: usize = 0;
    pub const LENGTH: usize = 8;
}

impl<'a> ControlMessage<'a> for ClientTimeout {
    fn encoded_length(&self) -> usize {
        Self::LENGTH
    }

    fn decode(buf: &'a [u8]) -> CommandResult<Self> {
        check_min(buf, Self::LENGTH, "client timeout")?;
        Ok(Self {
            client_id: Reader { buf }.i64(Self::CLIENT_ID_FIELD_OFFSET)?,
        })
    }

    #[allow(private_interfaces)]
    fn write(&self, w: &mut Writer<'_>) {
        w.i64(Self::CLIENT_ID_FIELD_OFFSET, self.client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<'a, M: ControlMessage<'a> + PartialEq + std::fmt::Debug>(
        msg: &M,
        bytes: &'a mut Vec<u8>,
    ) {
        *bytes = msg.to_vec();
        assert_eq!(bytes.len(), msg.encoded_length());
        let decoded = M::decode(bytes).unwrap();
        assert_eq!(&decoded, msg);
    }

    #[test]
    fn upstream_type_ids() {
        assert_eq!(event::ADD_PUBLICATION, 1);
        assert_eq!(event::TERMINATE_DRIVER, 14);
        assert_eq!(event::ON_ERROR, 3841);
        assert_eq!(event::ON_CLIENT_TIMEOUT, 3850);
        assert_eq!(ErrorCode::GenericError.value(), 11);
        assert_eq!(ErrorCode::from_value(99), ErrorCode::UnknownCodeValue);
    }

    #[test]
    fn publication_message_layout() {
        let msg = PublicationMessage {
            client_id: 1,
            correlation_id: 2,
            stream_id: 1001,
            channel: "aeron:ipc",
        };
        let bytes = msg.to_vec();
        assert_eq!(bytes.len(), 20 + 4 + 9);
        assert_eq!(&bytes[16..20], &1001i32.to_le_bytes());
        assert_eq!(&bytes[20..24], &9i32.to_le_bytes());
        assert_eq!(&bytes[24..], b"aeron:ipc");
        let mut buf = Vec::new();
        round_trip(&msg, &mut buf);
    }

    #[test]
    fn variable_length_messages_round_trip() {
        let mut buf = Vec::new();
        round_trip(
            &SubscriptionMessage {
                client_id: 3,
                correlation_id: 4,
                registration_correlation_id: -1,
                stream_id: 7,
                channel: "aeron:udp?endpoint=localhost:40123",
            },
            &mut buf,
        );
        round_trip(
            &CounterMessage {
                client_id: 1,
                correlation_id: 2,
                type_id: 1001,
                key: &[1, 2, 3, 4, 5],
                label: b"my-counter",
            },
            &mut buf,
        );
        round_trip(
            &ImageBuffersReady {
                correlation_id: 1,
                session_id: 2,
                stream_id: 3,
                subscription_registration_id: 4,
                subscriber_position_id: 5,
                log_file_name: "/dev/shm/aeron/images/1.logbuffer",
                source_identity: "127.0.0.1:40123",
            },
            &mut buf,
        );
        round_trip(
            &ErrorResponse {
                offending_command_correlation_id: 9,
                error_code: ErrorCode::InvalidChannel.value(),
                error_message: "bad",
            },
            &mut buf,
        );
        round_trip(
            &RemoveMessage {
                client_id: 1,
                correlation_id: 2,
                registration_id: 3,
                flags: Some(RemoveMessage::FLAG_REVOKE),
            },
            &mut buf,
        );
        let counter_key_offset = CounterMessage::label_length_offset(5);
        assert_eq!(counter_key_offset, 32);
    }

    #[test]
    fn malformed_messages() {
        assert!(matches!(
            PublicationMessage::decode(&[0u8; 23]),
            Err(CommandError::Malformed(_))
        ));
        let mut bytes = PublicationMessage {
            client_id: 1,
            correlation_id: 2,
            stream_id: 3,
            channel: "aeron:ipc",
        }
        .to_vec();
        // Truncated string body.
        assert!(matches!(
            PublicationMessage::decode(&bytes[..bytes.len() - 1]),
            Err(CommandError::Malformed(_))
        ));
        bytes[20..24].copy_from_slice(&100i32.to_le_bytes());
        assert!(matches!(
            PublicationMessage::decode(&bytes),
            Err(CommandError::Malformed(_))
        ));

        let image = ImageBuffersReady {
            correlation_id: 1,
            session_id: 2,
            stream_id: 3,
            subscription_registration_id: 4,
            subscriber_position_id: 5,
            log_file_name: "log",
            source_identity: "src",
        }
        .to_vec();
        assert!(matches!(
            ImageBuffersReady::decode(&image[..image.len() - 1]),
            Err(CommandError::Malformed(_))
        ));

        // A remove-publication message without the optional flags decodes as plain remove.
        let remove = RemoveMessage {
            client_id: 1,
            correlation_id: 2,
            registration_id: 3,
            flags: Some(1),
        }
        .to_vec();
        assert_eq!(RemoveMessage::decode(&remove[..24]).unwrap().flags, None);
        assert!(RemoveMessage::decode(&remove).unwrap().revoke());

        let mut small = [0u8; 4];
        assert!(matches!(
            OperationSucceeded { correlation_id: 1 }.encode(&mut small),
            Err(CommandError::BufferTooSmall { .. })
        ));
    }
}
