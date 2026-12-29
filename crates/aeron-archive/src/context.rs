//! Archive configuration (`io.aeron.archive.Archive.Context`) and authentication
//! (`io.aeron.security.Authenticator`), Req 20.5.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Default segment file length (`SEGMENT_FILE_LENGTH_DEFAULT`).
pub const SEGMENT_FILE_LENGTH_DEFAULT: usize = 128 * 1024 * 1024;
/// Default local control channel (`LOCAL_CONTROL_CHANNEL_DEFAULT`).
pub const LOCAL_CONTROL_CHANNEL_DEFAULT: &str = "aeron:ipc?term-length=64k";
/// Default control stream id (`CONTROL_STREAM_ID_DEFAULT`).
pub const CONTROL_STREAM_ID_DEFAULT: i32 = 10;
/// Default recording events stream id.
pub const RECORDING_EVENTS_STREAM_ID_DEFAULT: i32 = 30;
/// Default connect timeout (`CONNECT_TIMEOUT_DEFAULT_NS`).
pub const CONNECT_TIMEOUT_DEFAULT_MS: i64 = 5_000;
/// Default session liveness check interval.
pub const SESSION_LIVENESS_CHECK_INTERVAL_DEFAULT_MS: i64 = 1_000;
/// Default max file I/O length per read/write (`FILE_IO_MAX_LENGTH_DEFAULT`).
pub const FILE_IO_MAX_LENGTH_DEFAULT: usize = 1024 * 1024;
/// Default mark file error buffer length.
pub const ERROR_BUFFER_LENGTH_DEFAULT: usize = 1024 * 1024;
/// Archive control protocol version 1.12.0 (`AeronArchive.Configuration.PROTOCOL_SEMANTIC_VERSION`).
pub const PROTOCOL_SEMANTIC_VERSION: i32 = (1 << 16) | (12 << 8);
/// Major version of the control protocol.
pub const PROTOCOL_MAJOR_VERSION: i32 = 1;

/// Actions an authenticator can take on a session (`io.aeron.security.SessionProxy`).
pub trait SessionProxy {
    /// Id of the session.
    fn session_id(&self) -> i64;
    /// Sends a challenge carrying `encoded_challenge`; the client answers with a
    /// ChallengeResponse.
    fn challenge(&mut self, encoded_challenge: &[u8]) -> bool;
    /// Accepts the session with an optional principal.
    fn authenticate(&mut self, encoded_principal: &[u8]) -> bool;
    /// Rejects the session.
    fn reject(&mut self);
}

/// Pluggable authenticator with the upstream challenge/response flow (Req 20.5).
pub trait Authenticator: Send {
    /// A connect request arrived with credentials.
    fn on_connect_request(&mut self, session_id: i64, encoded_credentials: &[u8], now_ms: i64);
    /// A challenge response arrived with credentials.
    fn on_challenge_response(&mut self, session_id: i64, encoded_credentials: &[u8], now_ms: i64);
    /// The session's response channel is connected: authenticate, challenge or reject.
    fn on_connected_session(&mut self, session: &mut dyn SessionProxy, now_ms: i64);
    /// A challenged session is waiting: authenticate or reject once the response arrived.
    fn on_challenged_session(&mut self, session: &mut dyn SessionProxy, now_ms: i64);
}

/// Accepts every session (`NullAuthenticator`).
#[derive(Debug, Default, Clone, Copy)]
pub struct NullAuthenticator;

impl Authenticator for NullAuthenticator {
    fn on_connect_request(&mut self, _: i64, _: &[u8], _: i64) {}
    fn on_challenge_response(&mut self, _: i64, _: &[u8], _: i64) {}
    fn on_connected_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        session.authenticate(&[]);
    }
    fn on_challenged_session(&mut self, session: &mut dyn SessionProxy, _: i64) {
        session.authenticate(&[]);
    }
}

/// Supplies one authenticator per archive.
pub type AuthenticatorSupplier = Arc<dyn Fn() -> Box<dyn Authenticator> + Send + Sync>;

/// Archive configuration.
#[derive(Clone)]
pub struct ArchiveContext {
    /// Directory holding the catalog, mark file and segment files (`aeron.archive.dir`).
    pub archive_dir: PathBuf,
    /// Media driver directory the archive's client connects to.
    pub aeron_dir: PathBuf,
    /// Remote control channel (`aeron.archive.control.channel`); `None` disables it.
    pub control_channel: Option<String>,
    pub control_stream_id: i32,
    /// Local (IPC) control channel.
    pub local_control_channel: String,
    pub local_control_stream_id: i32,
    /// Recording events channel, if enabled.
    pub recording_events_channel: Option<String>,
    pub recording_events_stream_id: i32,
    /// Channel used to receive replicated recordings (`aeron.archive.replication.channel`).
    pub replication_channel: String,
    /// Segment file length; rounded up to a power of two and at least the term length.
    pub segment_file_length: usize,
    /// 0: no fsync, 1: fsync data, 2: fsync data and metadata (Req 17.6).
    pub file_sync_level: i32,
    pub catalog_file_sync_level: i32,
    pub catalog_capacity: u64,
    pub connect_timeout_ms: i64,
    pub session_liveness_check_interval_ms: i64,
    pub file_io_max_length: usize,
    pub error_buffer_length: usize,
    /// Control response channel of replication sessions towards source archives
    /// (`aeron.archive.client.control.response.channel`); a wildcard port is resolved.
    pub replication_response_channel: String,
    pub replication_response_stream_id: i32,
    /// Maximum concurrent replays (`aeron.archive.max.concurrent.replays`).
    pub max_concurrent_replays: usize,
    /// Linger of replay publications in ns (`aeron.archive.replay.linger.timeout`).
    pub replay_linger_timeout_ns: i64,
    /// Archive id; defaults to the archive's client id.
    pub archive_id: Option<i64>,
    pub authenticator_supplier: AuthenticatorSupplier,
    /// Sleep of the archive thread when it finds no work. Zero yields instead: lower latency, for a
    /// core that is always busy.
    pub idle_sleep: Duration,
}

impl std::fmt::Debug for ArchiveContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchiveContext")
            .field("archive_dir", &self.archive_dir)
            .field("aeron_dir", &self.aeron_dir)
            .field("control_channel", &self.control_channel)
            .field("local_control_channel", &self.local_control_channel)
            .field("segment_file_length", &self.segment_file_length)
            .finish_non_exhaustive()
    }
}

impl ArchiveContext {
    /// Context for an archive in `archive_dir` using the driver in `aeron_dir`.
    pub fn new(archive_dir: impl Into<PathBuf>, aeron_dir: impl Into<PathBuf>) -> Self {
        Self {
            archive_dir: archive_dir.into(),
            aeron_dir: aeron_dir.into(),
            control_channel: None,
            control_stream_id: CONTROL_STREAM_ID_DEFAULT,
            local_control_channel: LOCAL_CONTROL_CHANNEL_DEFAULT.to_string(),
            local_control_stream_id: CONTROL_STREAM_ID_DEFAULT,
            recording_events_channel: None,
            recording_events_stream_id: RECORDING_EVENTS_STREAM_ID_DEFAULT,
            replication_channel: "aeron:udp?endpoint=localhost:0".to_string(),
            segment_file_length: SEGMENT_FILE_LENGTH_DEFAULT,
            file_sync_level: 0,
            catalog_file_sync_level: 0,
            catalog_capacity: crate::catalog::DEFAULT_CAPACITY,
            connect_timeout_ms: CONNECT_TIMEOUT_DEFAULT_MS,
            session_liveness_check_interval_ms: SESSION_LIVENESS_CHECK_INTERVAL_DEFAULT_MS,
            file_io_max_length: FILE_IO_MAX_LENGTH_DEFAULT,
            error_buffer_length: ERROR_BUFFER_LENGTH_DEFAULT,
            replication_response_channel: "aeron:udp?endpoint=localhost:0".to_string(),
            replication_response_stream_id: 20,
            max_concurrent_replays: 20,
            replay_linger_timeout_ns: 5_000_000_000,
            archive_id: None,
            authenticator_supplier: Arc::new(|| Box::new(NullAuthenticator)),
            idle_sleep: Duration::from_micros(100),
        }
    }
}
