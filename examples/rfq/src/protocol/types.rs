//! Schema types: fixed-length ASCII strings and int32 enums.

use std::fmt;

use super::CodecError;

/// A fixed-length `char` array field holding US-ASCII text of at most `N` bytes.
///
/// Encoded NUL-padded to `N` bytes; decoded up to the first NUL (Req 2.4). The constructor
/// rejects values that could not be encoded (Req 2.5), so an encoder never fails on them.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct FixedStr<const N: usize>(String);

/// 9-character CUSIP (`cusip` type).
pub type Cusip = FixedStr<9>;
/// 36-character correlation id (`uuidString` type).
pub type Correlation = FixedStr<36>;

impl<const N: usize> FixedStr<N> {
    /// Field length in bytes.
    pub const LENGTH: usize = N;

    /// Validates `s`: ASCII, no NUL, at most `N` bytes.
    pub fn new(s: &str) -> Result<Self, CodecError> {
        if s.len() > N {
            return Err(CodecError::TooLong {
                max: N,
                actual: s.len(),
            });
        }
        if !s.bytes().all(|b| b.is_ascii() && b != 0) {
            return Err(CodecError::NonAscii);
        }
        Ok(Self(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Writes the value NUL-padded into `out[..N]`.
    pub fn write(&self, out: &mut [u8]) {
        let field = &mut out[..N];
        field.fill(0);
        field[..self.0.len()].copy_from_slice(self.0.as_bytes());
    }

    /// Reads a value from `buf[..N]`, stopping at the first NUL.
    pub fn read(buf: &[u8]) -> Result<Self, CodecError> {
        let field = &buf[..N];
        let end = field.iter().position(|&b| b == 0).unwrap_or(N);
        let bytes = &field[..end];
        if !bytes.is_ascii() {
            return Err(CodecError::NonAscii);
        }
        // ASCII is valid UTF-8.
        Ok(Self(String::from_utf8_lossy(bytes).into_owned()))
    }
}

impl<const N: usize> fmt::Debug for FixedStr<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl<const N: usize> fmt::Display for FixedStr<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

macro_rules! int_enum {
    ($(#[$doc:meta])* $name:ident { $($variant:ident = $value:literal => $upstream:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name {
            $($variant = $value),+
        }

        impl $name {
            /// Every value, in schema order.
            pub const ALL: &'static [$name] = &[$($name::$variant),+];
            /// Schema type name.
            pub const TYPE_NAME: &'static str = stringify!($name);

            /// Encoded int32 value.
            pub fn value(self) -> i32 {
                self as i32
            }

            /// Upstream `validValue` name.
            pub fn name(self) -> &'static str {
                match self {
                    $($name::$variant => $upstream),+
                }
            }
        }

        impl TryFrom<i32> for $name {
            type Error = CodecError;
            fn try_from(value: i32) -> Result<Self, CodecError> {
                match value {
                    $($value => Ok($name::$variant),)+
                    _ => Err(CodecError::UnknownEnumValue { type_name: stringify!($name), value }),
                }
            }
        }
    };
}

int_enum!(
    /// `BooleanType`.
    BooleanType { False = 0 => "FALSE", True = 1 => "TRUE" }
);
int_enum!(
    /// `RequestResult`.
    RequestResult { Success = 0 => "SUCCESS", Error = 1 => "ERROR" }
);
int_enum!(
    /// `Side` of the requester.
    Side { Buy = 0 => "BUY", Sell = 1 => "SELL" }
);
int_enum!(
    /// `CreateRfqResult`.
    CreateRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownCusip = 2 => "UNKNOWN_CUSIP",
        InstrumentMinSizeNotMet = 3 => "INSTRUMENT_MIN_SIZE_NOT_MET",
        InstrumentNotEnabled = 4 => "INSTRUMENT_NOT_ENABLED",
        RfqExpiresInPast = 5 => "RFQ_EXPIRES_IN_PAST",
    }
);
int_enum!(
    /// `CounterRfqResult`.
    CounterRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownRfq = 2 => "UNKNOWN_RFQ",
        CannotCounterOwnPrice = 3 => "CANNOT_COUNTER_OWN_PRICE",
        CannotCounterRfqNotInvolvedWith = 4 => "CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH",
        InvalidTransition = 5 => "INVALID_TRANSITION",
    }
);
int_enum!(
    /// `AcceptRfqResult`.
    AcceptRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownRfq = 2 => "UNKNOWN_RFQ",
        CannotAcceptOwnPrice = 3 => "CANNOT_ACCEPT_OWN_PRICE",
        CannotAcceptRfqNotInvolvedWith = 4 => "CANNOT_ACCEPT_RFQ_NOT_INVOLVED_WITH",
        InvalidTransition = 5 => "INVALID_TRANSITION",
    }
);
int_enum!(
    /// `RejectRfqResult`.
    RejectRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownRfq = 2 => "UNKNOWN_RFQ",
        CannotRejectOwnPrice = 3 => "CANNOT_REJECT_OWN_PRICE",
        CannotRejectRfqNotInvolvedWith = 4 => "CANNOT_REJECT_RFQ_NOT_INVOLVED_WITH",
        InvalidTransition = 5 => "INVALID_TRANSITION",
    }
);
int_enum!(
    /// `CancelRfqResult`.
    CancelRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownRfq = 2 => "UNKNOWN_RFQ",
        InvalidTransition = 3 => "INVALID_TRANSITION",
        CannotCancelUserNotRequester = 4 => "CANNOT_CANCEL_USER_NOT_REQUESTER",
    }
);
int_enum!(
    /// `QuoteRfqResult`.
    QuoteRfqResult {
        Success = 0 => "SUCCESS",
        UnknownUser = 1 => "UNKNOWN_USER",
        UnknownRfq = 2 => "UNKNOWN_RFQ",
        InvalidTransition = 3 => "INVALID_TRANSITION",
        AnotherUserResponded = 4 => "ANOTHER_USER_RESPONDED",
        CannotQuoteOwnRfq = 5 => "CANNOT_QUOTE_OWN_RFQ",
    }
);
