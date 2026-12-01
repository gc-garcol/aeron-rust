//! Client errors.

use aeron_protocol::command::ErrorCode;

/// Errors reported by the client API and its error handler.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AeronError {
    /// The media driver did not respond or stopped heart-beating within the driver timeout
    /// (Req 8.5).
    #[error("driver timeout: {0}")]
    DriverTimeout(String),
    /// The CnC file was written by an incompatible driver version (Req 8.4).
    #[error("CnC version not compatible: {0}")]
    CncVersionMismatch(String),
    /// The CnC file could not be opened or is malformed.
    #[error("CnC file error: {0}")]
    Cnc(String),
    /// The driver rejected a command (`ON_ERROR`).
    #[error("registration error: code={code:?} {message}")]
    Registration { code: ErrorCode, message: String },
    /// The driver timed out this client.
    #[error("client timeout from driver")]
    ClientTimeout,
    /// The client has been closed.
    #[error("client is closed")]
    Closed,
    /// A log buffer could not be mapped.
    #[error("log buffer error: {0}")]
    LogBuffer(String),
    /// Unexpected conductor state (e.g. heartbeat counter closed).
    #[error("conductor error: {0}")]
    Conductor(String),
}

/// Result alias for client operations.
pub type AeronResult<T> = Result<T, AeronError>;
