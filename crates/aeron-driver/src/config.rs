//! Media driver configuration (Req 9.1, 9.2).
//!
//! Keys use the upstream property names (`io.aeron.driver.Configuration` at 1.53.0, e.g.
//! `aeron.dir`, `aeron.threading.mode`, `aeron.term.buffer.length`). Values are taken, in
//! order of precedence, from:
//! 1. explicit system-property-style entries ([`Properties::set`], `.properties` files),
//! 2. environment variables named like the C driver: upper-case with `.` replaced by `_`
//!    (`aeron.term.buffer.length` -> `AERON_TERM_BUFFER_LENGTH`),
//! 3. the upstream defaults.
//!
//! Sizes accept `k`/`m`/`g` suffixes and durations accept `ns`/`us`/`ms`/`s` suffixes
//! (plain numbers are nanoseconds), as Agrona's `SystemUtil.parseSize/parseDuration`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use aeron_agrona::{
    BackoffIdleStrategy, BusySpinIdleStrategy, IdleStrategy, NoOpIdleStrategy,
    SleepingIdleStrategy, YieldingIdleStrategy,
};
use aeron_protocol::frame::{data, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::{check_page_size, check_term_length};

/// Upstream property names.
pub mod prop {
    pub const AERON_DIR: &str = "aeron.dir";
    pub const DIR_DELETE_ON_START: &str = "aeron.dir.delete.on.start";
    pub const DIR_DELETE_ON_SHUTDOWN: &str = "aeron.dir.delete.on.shutdown";
    pub const DIR_WARN_IF_EXISTS: &str = "aeron.dir.warn.if.exists";
    pub const THREADING_MODE: &str = "aeron.threading.mode";
    pub const CONDUCTOR_IDLE_STRATEGY: &str = "aeron.conductor.idle.strategy";
    pub const SENDER_IDLE_STRATEGY: &str = "aeron.sender.idle.strategy";
    pub const RECEIVER_IDLE_STRATEGY: &str = "aeron.receiver.idle.strategy";
    pub const SHARED_IDLE_STRATEGY: &str = "aeron.shared.idle.strategy";
    pub const SHARED_NETWORK_IDLE_STRATEGY: &str = "aeron.sharednetwork.idle.strategy";
    pub const TERM_BUFFER_LENGTH: &str = "aeron.term.buffer.length";
    pub const IPC_TERM_BUFFER_LENGTH: &str = "aeron.ipc.term.buffer.length";
    pub const TERM_BUFFER_SPARSE_FILE: &str = "aeron.term.buffer.sparse.file";
    pub const MTU_LENGTH: &str = "aeron.mtu.length";
    pub const IPC_MTU_LENGTH: &str = "aeron.ipc.mtu.length";
    pub const INITIAL_WINDOW_LENGTH: &str = "aeron.rcv.initial.window.length";
    pub const PUBLICATION_TERM_WINDOW_LENGTH: &str = "aeron.publication.term.window.length";
    pub const IPC_PUBLICATION_TERM_WINDOW_LENGTH: &str = "aeron.ipc.publication.term.window.length";
    pub const PUBLICATION_LINGER_TIMEOUT: &str = "aeron.publication.linger.timeout";
    pub const CLIENT_LIVENESS_TIMEOUT: &str = "aeron.client.liveness.timeout";
    pub const IMAGE_LIVENESS_TIMEOUT: &str = "aeron.image.liveness.timeout";
    pub const PUBLICATION_CONNECTION_TIMEOUT: &str = "aeron.publication.connection.timeout";
    pub const PUBLICATION_UNBLOCK_TIMEOUT: &str = "aeron.publication.unblock.timeout";
    pub const STATUS_MESSAGE_TIMEOUT: &str = "aeron.rcv.status.message.timeout";
    pub const UNTETHERED_WINDOW_LIMIT_TIMEOUT: &str = "aeron.untethered.window.limit.timeout";
    pub const UNTETHERED_RESTING_TIMEOUT: &str = "aeron.untethered.resting.timeout";
    pub const UNTETHERED_LINGER_TIMEOUT: &str = "aeron.untethered.linger.timeout";
    pub const TIMER_INTERVAL: &str = "aeron.timer.interval";
    pub const COUNTERS_FREE_TO_REUSE_TIMEOUT: &str = "aeron.counters.free.to.reuse.timeout";
    pub const CONDUCTOR_BUFFER_LENGTH: &str = "aeron.conductor.buffer.length";
    pub const TO_CLIENTS_BUFFER_LENGTH: &str = "aeron.clients.buffer.length";
    pub const COUNTERS_VALUES_BUFFER_LENGTH: &str = "aeron.counters.buffer.length";
    pub const ERROR_BUFFER_LENGTH: &str = "aeron.error.buffer.length";
    pub const LOSS_REPORT_BUFFER_LENGTH: &str = "aeron.loss.report.buffer.length";
    pub const FILE_PAGE_SIZE: &str = "aeron.file.page.size";
    pub const SOCKET_SNDBUF: &str = "aeron.socket.so_sndbuf";
    pub const SOCKET_RCVBUF: &str = "aeron.socket.so_rcvbuf";
    pub const SOCKET_MULTICAST_TTL: &str = "aeron.socket.multicast.ttl";
    pub const UNICAST_FLOW_CONTROL_STRATEGY: &str = "aeron.unicast.flow.control.strategy";
    pub const MULTICAST_FLOW_CONTROL_STRATEGY: &str = "aeron.multicast.flow.control.strategy";
    pub const FLOW_CONTROL_GROUP_TAG: &str = "aeron.flow.control.group.tag";
    pub const FLOW_CONTROL_GROUP_MIN_SIZE: &str = "aeron.flow.control.group.min.size";
    pub const FLOW_CONTROL_RECEIVER_TIMEOUT: &str = "aeron.flow.control.receiver.timeout";
    pub const CONGESTION_CONTROL_SUPPLIER: &str = "aeron.CongestionControl.supplier";
    pub const NAK_UNICAST_DELAY: &str = "aeron.nak.unicast.delay";
    pub const NAK_UNICAST_RETRY_DELAY_RATIO: &str = "aeron.nak.unicast.retry.delay.ratio";
    pub const NAK_MULTICAST_GROUP_SIZE: &str = "aeron.nak.multicast.group.size";
    pub const NAK_MULTICAST_MAX_BACKOFF: &str = "aeron.nak.multicast.max.backoff";
    pub const RETRANSMIT_UNICAST_DELAY: &str = "aeron.retransmit.unicast.delay";
    pub const RETRANSMIT_UNICAST_LINGER: &str = "aeron.retransmit.unicast.linger";
    pub const MAX_RESEND: &str = "aeron.max.resend";
    pub const TETHER_SUBSCRIPTIONS: &str = "aeron.tether.subscriptions";
    pub const RELIABLE_STREAM: &str = "aeron.reliable.stream";
    pub const REJOIN_STREAM: &str = "aeron.rejoin.stream";
    pub const SPIES_SIMULATE_CONNECTION: &str = "aeron.spies.simulate.connection";
    pub const PUBLICATION_RESERVED_SESSION_ID_LOW: &str =
        "aeron.publication.reserved.session.id.low";
    pub const PUBLICATION_RESERVED_SESSION_ID_HIGH: &str =
        "aeron.publication.reserved.session.id.high";
    pub const SEND_TO_STATUS_POLL_RATIO: &str = "aeron.send.to.status.poll.ratio";
    pub const STREAM_SESSION_LIMIT: &str = "aeron.driver.stream.session.limit";
    pub const RESOURCE_FREE_LIMIT: &str = "aeron.driver.resource.free.limit";
    pub const TERMINATION_VALIDATOR: &str = "aeron.driver.termination.validator";
    pub const PRINT_CONFIGURATION: &str = "aeron.print.configuration";
    pub const PERFORM_STORAGE_CHECKS: &str = "aeron.perform.storage.checks";
    pub const LOW_FILE_STORE_WARNING_THRESHOLD: &str = "aeron.low.file.store.warning.threshold";
    pub const DRIVER_TIMEOUT: &str = "aeron.driver.timeout";
    pub const RECEIVER_GROUP_CONSIDERATION: &str = "aeron.receiver.group.consideration";
    pub const ENABLE_EXPERIMENTAL_FEATURES: &str = "aeron.enable.experimental.features";
    pub const CONDUCTOR_CYCLE_THRESHOLD: &str = "aeron.driver.conductor.cycle.threshold";
    pub const SENDER_CYCLE_THRESHOLD: &str = "aeron.driver.sender.cycle.threshold";
    pub const RECEIVER_CYCLE_THRESHOLD: &str = "aeron.driver.receiver.cycle.threshold";
}

/// Upstream defaults (values read from the 1.53.0 jar).
pub mod default {
    pub const CLIENT_LIVENESS_TIMEOUT_NS: i64 = 10_000_000_000;
    pub const CONDUCTOR_BUFFER_LENGTH: usize = 1_049_344; // 1 MiB + ring trailer
    pub const TO_CLIENTS_BUFFER_LENGTH: usize = 1_048_704; // 1 MiB + broadcast trailer
    pub const COUNTERS_VALUES_BUFFER_LENGTH: usize = 8 * 1024 * 1024;
    pub const COUNTER_FREE_TO_REUSE_TIMEOUT_NS: i64 = 1_000_000_000;
    pub const DRIVER_TIMEOUT_MS: i64 = 10_000;
    pub const TIMER_INTERVAL_NS: i64 = 1_000_000_000;
    pub const ERROR_BUFFER_LENGTH: usize = 4 * 1024 * 1024;
    pub const FILE_PAGE_SIZE: usize = 4096;
    pub const FLOW_CONTROL_RECEIVER_TIMEOUT_NS: i64 = 5_000_000_000;
    pub const IMAGE_LIVENESS_TIMEOUT_NS: i64 = 10_000_000_000;
    pub const INITIAL_WINDOW_LENGTH: usize = 128 * 1024;
    pub const IPC_MTU_LENGTH: usize = 1408;
    pub const LOSS_REPORT_BUFFER_LENGTH: usize = 1024 * 1024;
    pub const LOW_FILE_STORE_WARNING_THRESHOLD: u64 = 160 * 1024 * 1024;
    pub const MAX_RESEND: i32 = 16;
    pub const MTU_LENGTH: usize = 1408;
    pub const NAK_MAX_BACKOFF_NS: i64 = 10_000_000;
    pub const NAK_MULTICAST_GROUP_SIZE: i32 = 10;
    pub const NAK_UNICAST_DELAY_NS: i64 = 1_000;
    pub const NAK_UNICAST_RETRY_DELAY_RATIO: i64 = 100;
    pub const PUBLICATION_CONNECTION_TIMEOUT_NS: i64 = 5_000_000_000;
    pub const PUBLICATION_LINGER_NS: i64 = 5_000_000_000;
    pub const PUBLICATION_RESERVED_SESSION_ID_HIGH: i32 = 1000;
    pub const PUBLICATION_RESERVED_SESSION_ID_LOW: i32 = -1;
    pub const PUBLICATION_UNBLOCK_TIMEOUT_NS: i64 = 15_000_000_000;
    pub const RETRANSMIT_UNICAST_DELAY_NS: i64 = 0;
    pub const RETRANSMIT_UNICAST_LINGER_NS: i64 = 10_000_000;
    pub const SEND_TO_STATUS_POLL_RATIO: i32 = 6;
    pub const SOCKET_MULTICAST_TTL: i32 = 0;
    pub const SOCKET_RCVBUF_LENGTH: usize = 128 * 1024;
    pub const SOCKET_SNDBUF_LENGTH: usize = 0;
    pub const STATUS_MESSAGE_TIMEOUT_NS: i64 = 200_000_000;
    pub const STREAM_SESSION_LIMIT: i32 = i32::MAX;
    pub const TERM_BUFFER_IPC_LENGTH: usize = 64 * 1024 * 1024;
    pub const TERM_BUFFER_LENGTH: usize = 16 * 1024 * 1024;
    pub const UNTETHERED_RESTING_TIMEOUT_NS: i64 = 10_000_000_000;
    pub const UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS: i64 = 5_000_000_000;
    pub const RESOURCE_FREE_LIMIT: i32 = 1;
    pub const CYCLE_THRESHOLD_NS: i64 = 100_000_000;
    pub const UNICAST_FLOW_CONTROL_STRATEGY: &str = "io.aeron.driver.UnicastFlowControl";
    pub const MULTICAST_FLOW_CONTROL_STRATEGY: &str = "io.aeron.driver.MaxMulticastFlowControl";
    pub const CONGESTION_CONTROL_SUPPLIER: &str =
        "io.aeron.driver.DefaultCongestionControlSupplier";
}

/// Max UDP payload (`Configuration.MAX_UDP_PAYLOAD_LENGTH`).
pub const MAX_UDP_PAYLOAD_LENGTH: usize = 65504;

/// Configuration errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// A value could not be parsed.
    #[error("invalid value for {key}: '{value}' ({reason})")]
    InvalidValue {
        key: String,
        value: String,
        reason: String,
    },
    /// A value parsed but failed validation.
    #[error("invalid configuration {key}: {reason}")]
    Invalid { key: String, reason: String },
    /// Reading a properties file failed.
    #[error("failed to read properties file {path}: {reason}")]
    File { path: String, reason: String },
}

/// Environment variable name for an upstream property name.
pub fn env_var_name(property: &str) -> String {
    property.to_ascii_uppercase().replace('.', "_")
}

/// Parses a size with optional `k`, `m` or `g` suffix (powers of 1024).
pub fn parse_size(key: &str, value: &str) -> Result<u64, ConfigError> {
    let v = value.trim();
    let err = |reason: &str| ConfigError::InvalidValue {
        key: key.to_string(),
        value: value.to_string(),
        reason: reason.to_string(),
    };
    let (digits, multiplier) = match v.chars().last() {
        Some('k' | 'K') => (&v[..v.len() - 1], 1024u64),
        Some('m' | 'M') => (&v[..v.len() - 1], 1024 * 1024),
        Some('g' | 'G') => (&v[..v.len() - 1], 1024 * 1024 * 1024),
        _ => (v, 1),
    };
    let n: u64 = digits.trim().parse().map_err(|_| err("not a size"))?;
    n.checked_mul(multiplier)
        .ok_or_else(|| err("size overflow"))
}

/// Parses a duration in nanoseconds with optional `ns`, `us`, `ms` or `s` suffix.
pub fn parse_duration_ns(key: &str, value: &str) -> Result<i64, ConfigError> {
    let v = value.trim().to_ascii_lowercase();
    let err = |reason: &str| ConfigError::InvalidValue {
        key: key.to_string(),
        value: value.to_string(),
        reason: reason.to_string(),
    };
    let (digits, multiplier) = if let Some(d) = v.strip_suffix("ns") {
        (d, 1i64)
    } else if let Some(d) = v.strip_suffix("us") {
        (d, 1_000)
    } else if let Some(d) = v.strip_suffix("ms") {
        (d, 1_000_000)
    } else if let Some(d) = v.strip_suffix('s') {
        (d, 1_000_000_000)
    } else {
        (v.as_str(), 1)
    };
    let n: i64 = digits.trim().parse().map_err(|_| err("not a duration"))?;
    n.checked_mul(multiplier)
        .ok_or_else(|| err("duration overflow"))
}

/// Parses a boolean (`true`/`false`, case-insensitive).
pub fn parse_bool(key: &str, value: &str) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ConfigError::InvalidValue {
            key: key.to_string(),
            value: value.to_string(),
            reason: "expected true or false".into(),
        }),
    }
}

/// Source of configuration values (system-property style plus environment).
#[derive(Debug, Clone, Default)]
pub struct Properties {
    explicit: BTreeMap<String, String>,
    env: BTreeMap<String, String>,
}

impl Properties {
    /// Empty source (defaults only).
    pub fn new() -> Self {
        Self::default()
    }

    /// Source reading the process environment.
    pub fn from_env() -> Self {
        Self::from_env_vars(std::env::vars())
    }

    /// Source using the given environment variables (for tests and embedding).
    pub fn from_env_vars<I: IntoIterator<Item = (String, String)>>(vars: I) -> Self {
        Self {
            explicit: BTreeMap::new(),
            env: vars
                .into_iter()
                .filter(|(k, _)| k.starts_with("AERON_"))
                .collect(),
        }
    }

    /// Sets an explicit (system-property style) value, overriding the environment.
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.explicit.insert(key.into(), value.into());
        self
    }

    /// Loads `key=value` lines from a Java-style `.properties` file (`#`/`!` comments).
    pub fn load_file(&mut self, path: impl AsRef<Path>) -> Result<&mut Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|e| ConfigError::File {
            path: path.display().to_string(),
            reason: e.to_string(),
        })?;
        self.load_str(&text);
        Ok(self)
    }

    /// Loads `key=value` (or `key: value`) lines from a string.
    pub fn load_str(&mut self, text: &str) -> &mut Self {
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
                continue;
            }
            if let Some((k, v)) = line.split_once(['=', ':']) {
                self.explicit
                    .insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        self
    }

    /// Value for an upstream property name, explicit first then environment.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.explicit
            .get(key)
            .or_else(|| self.env.get(&env_var_name(key)))
            .map(String::as_str)
    }

    fn size(&self, key: &str, default: usize) -> Result<usize, ConfigError> {
        self.get(key)
            .map(|v| parse_size(key, v).map(|n| n as usize))
            .unwrap_or(Ok(default))
    }

    fn duration(&self, key: &str, default: i64) -> Result<i64, ConfigError> {
        self.get(key)
            .map(|v| parse_duration_ns(key, v))
            .unwrap_or(Ok(default))
    }

    fn bool(&self, key: &str, default: bool) -> Result<bool, ConfigError> {
        self.get(key)
            .map(|v| parse_bool(key, v))
            .unwrap_or(Ok(default))
    }

    fn int<T: std::str::FromStr>(&self, key: &str, default: T) -> Result<T, ConfigError> {
        match self.get(key) {
            None => Ok(default),
            Some(v) => v.trim().parse().map_err(|_| ConfigError::InvalidValue {
                key: key.to_string(),
                value: v.to_string(),
                reason: "not an integer".into(),
            }),
        }
    }

    fn string(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }
}

/// Threading mode of the driver agents (Req 9.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadingMode {
    /// Conductor, sender and receiver each on their own thread.
    Dedicated,
    /// Conductor on one thread, sender and receiver sharing another.
    SharedNetwork,
    /// All agents on one thread.
    Shared,
    /// All agents invoked inline by the embedding application.
    Invoker,
}

impl std::str::FromStr for ThreadingMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "DEDICATED" => Ok(Self::Dedicated),
            "SHARED_NETWORK" => Ok(Self::SharedNetwork),
            "SHARED" => Ok(Self::Shared),
            "INVOKER" => Ok(Self::Invoker),
            other => Err(format!("unknown threading mode {other}")),
        }
    }
}

/// Idle strategy selection, accepting Agrona aliases or class names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleStrategyConfig {
    NoOp,
    BusySpin,
    Yielding,
    Sleeping(Duration),
    Backoff,
}

impl IdleStrategyConfig {
    /// Parses an Agrona alias (`noop`, `spin`, `yield`, `sleep-ns`, `sleep-ms`, `backoff`) or
    /// the corresponding `org.agrona.concurrent.*IdleStrategy` class name.
    pub fn parse(value: &str) -> Option<Self> {
        let v = value.trim();
        let simple = v.rsplit('.').next().unwrap_or(v);
        Some(match (v, simple) {
            ("noop", _) | (_, "NoOpIdleStrategy") => Self::NoOp,
            ("spin", _) | (_, "BusySpinIdleStrategy") => Self::BusySpin,
            ("yield", _) | (_, "YieldingIdleStrategy") => Self::Yielding,
            ("sleep-ns", _) | (_, "SleepingIdleStrategy") => {
                Self::Sleeping(Duration::from_micros(1))
            }
            ("sleep-ms", _) | (_, "SleepingMillisIdleStrategy") => {
                Self::Sleeping(Duration::from_millis(1))
            }
            ("backoff", _) | (_, "BackoffIdleStrategy") => Self::Backoff,
            _ => return None,
        })
    }

    /// Builds the strategy.
    pub fn build(&self) -> Box<dyn IdleStrategy> {
        match *self {
            Self::NoOp => Box::new(NoOpIdleStrategy),
            Self::BusySpin => Box::new(BusySpinIdleStrategy),
            Self::Yielding => Box::new(YieldingIdleStrategy),
            Self::Sleeping(period) => Box::new(SleepingIdleStrategy::new(period)),
            Self::Backoff => Box::new(BackoffIdleStrategy::default()),
        }
    }
}

/// Default `aeron.dir`: `/dev/shm/aeron-<user>` on Linux when available, otherwise
/// `<tmpdir>/aeron-<user>` (as upstream `CommonContext.AERON_DIR_PROP_DEFAULT`).
pub fn default_aeron_dir() -> PathBuf {
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "default".into());
    let name = format!("aeron-{user}");
    let shm = Path::new("/dev/shm");
    if cfg!(target_os = "linux") && shm.is_dir() {
        shm.join(name)
    } else {
        std::env::temp_dir().join(name)
    }
}

/// Resolved driver configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct DriverConfig {
    pub aeron_dir: PathBuf,
    pub dir_delete_on_start: bool,
    pub dir_delete_on_shutdown: bool,
    pub dir_warn_if_exists: bool,
    pub threading_mode: ThreadingMode,
    pub conductor_idle_strategy: IdleStrategyConfig,
    pub sender_idle_strategy: IdleStrategyConfig,
    pub receiver_idle_strategy: IdleStrategyConfig,
    pub shared_idle_strategy: IdleStrategyConfig,
    pub shared_network_idle_strategy: IdleStrategyConfig,
    pub term_buffer_length: usize,
    pub ipc_term_buffer_length: usize,
    pub term_buffer_sparse_file: bool,
    pub mtu_length: usize,
    pub ipc_mtu_length: usize,
    pub initial_window_length: usize,
    /// 0 means half the term length.
    pub publication_term_window_length: usize,
    /// 0 means the IPC term length.
    pub ipc_publication_term_window_length: usize,
    pub publication_linger_timeout_ns: i64,
    pub client_liveness_timeout_ns: i64,
    pub image_liveness_timeout_ns: i64,
    pub publication_connection_timeout_ns: i64,
    pub publication_unblock_timeout_ns: i64,
    pub status_message_timeout_ns: i64,
    pub untethered_window_limit_timeout_ns: i64,
    pub untethered_resting_timeout_ns: i64,
    /// `None` means not set (upstream null).
    pub untethered_linger_timeout_ns: Option<i64>,
    pub timer_interval_ns: i64,
    pub counter_free_to_reuse_timeout_ns: i64,
    pub conductor_buffer_length: usize,
    pub to_clients_buffer_length: usize,
    pub counters_values_buffer_length: usize,
    pub error_buffer_length: usize,
    pub loss_report_buffer_length: usize,
    pub file_page_size: usize,
    pub socket_sndbuf_length: usize,
    pub socket_rcvbuf_length: usize,
    pub socket_multicast_ttl: i32,
    pub unicast_flow_control_strategy: String,
    pub multicast_flow_control_strategy: String,
    pub flow_control_group_tag: i64,
    pub flow_control_group_min_size: i32,
    pub flow_control_receiver_timeout_ns: i64,
    pub congestion_control_supplier: String,
    pub nak_unicast_delay_ns: i64,
    pub nak_unicast_retry_delay_ratio: i64,
    pub nak_multicast_group_size: i32,
    pub nak_multicast_max_backoff_ns: i64,
    pub retransmit_unicast_delay_ns: i64,
    pub retransmit_unicast_linger_ns: i64,
    pub max_resend: i32,
    pub tether_subscriptions: bool,
    pub reliable_stream: bool,
    pub rejoin_stream: bool,
    pub spies_simulate_connection: bool,
    pub publication_reserved_session_id_low: i32,
    pub publication_reserved_session_id_high: i32,
    pub send_to_status_poll_ratio: i32,
    pub stream_session_limit: i32,
    pub resource_free_limit: i32,
    /// Termination validator: `allow`, `deny` (default) or a class name (treated as deny).
    pub termination_validator: String,
    pub print_configuration: bool,
    pub perform_storage_checks: bool,
    pub low_file_store_warning_threshold: u64,
    pub driver_timeout_ms: i64,
    pub enable_experimental_features: bool,
    pub conductor_cycle_threshold_ns: i64,
    pub sender_cycle_threshold_ns: i64,
    pub receiver_cycle_threshold_ns: i64,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self::from_properties(&Properties::new()).expect("defaults are valid")
    }
}

impl DriverConfig {
    /// Reads configuration from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_properties(&Properties::from_env())
    }

    /// Reads configuration from `props`, validating it.
    pub fn from_properties(props: &Properties) -> Result<Self, ConfigError> {
        let idle = |key: &str| -> Result<IdleStrategyConfig, ConfigError> {
            match props.get(key) {
                None => Ok(IdleStrategyConfig::Backoff),
                Some(v) => IdleStrategyConfig::parse(v).ok_or_else(|| ConfigError::InvalidValue {
                    key: key.into(),
                    value: v.into(),
                    reason: "unknown idle strategy".into(),
                }),
            }
        };
        let threading_mode = match props.get(prop::THREADING_MODE) {
            None => ThreadingMode::Dedicated,
            Some(v) => v.parse().map_err(|reason| ConfigError::InvalidValue {
                key: prop::THREADING_MODE.into(),
                value: v.into(),
                reason,
            })?,
        };
        let untethered_linger_timeout_ns = props
            .get(prop::UNTETHERED_LINGER_TIMEOUT)
            .map(|v| parse_duration_ns(prop::UNTETHERED_LINGER_TIMEOUT, v))
            .transpose()?;

        let config = Self {
            aeron_dir: props
                .get(prop::AERON_DIR)
                .map(PathBuf::from)
                .unwrap_or_else(default_aeron_dir),
            dir_delete_on_start: props.bool(prop::DIR_DELETE_ON_START, false)?,
            dir_delete_on_shutdown: props.bool(prop::DIR_DELETE_ON_SHUTDOWN, false)?,
            dir_warn_if_exists: props.bool(prop::DIR_WARN_IF_EXISTS, true)?,
            threading_mode,
            conductor_idle_strategy: idle(prop::CONDUCTOR_IDLE_STRATEGY)?,
            sender_idle_strategy: idle(prop::SENDER_IDLE_STRATEGY)?,
            receiver_idle_strategy: idle(prop::RECEIVER_IDLE_STRATEGY)?,
            shared_idle_strategy: idle(prop::SHARED_IDLE_STRATEGY)?,
            shared_network_idle_strategy: idle(prop::SHARED_NETWORK_IDLE_STRATEGY)?,
            term_buffer_length: props
                .size(prop::TERM_BUFFER_LENGTH, default::TERM_BUFFER_LENGTH)?,
            ipc_term_buffer_length: props.size(
                prop::IPC_TERM_BUFFER_LENGTH,
                default::TERM_BUFFER_IPC_LENGTH,
            )?,
            term_buffer_sparse_file: props.bool(prop::TERM_BUFFER_SPARSE_FILE, false)?,
            mtu_length: props.size(prop::MTU_LENGTH, default::MTU_LENGTH)?,
            ipc_mtu_length: props.size(prop::IPC_MTU_LENGTH, default::IPC_MTU_LENGTH)?,
            initial_window_length: props
                .size(prop::INITIAL_WINDOW_LENGTH, default::INITIAL_WINDOW_LENGTH)?,
            publication_term_window_length: props.size(prop::PUBLICATION_TERM_WINDOW_LENGTH, 0)?,
            ipc_publication_term_window_length: props
                .size(prop::IPC_PUBLICATION_TERM_WINDOW_LENGTH, 0)?,
            publication_linger_timeout_ns: props.duration(
                prop::PUBLICATION_LINGER_TIMEOUT,
                default::PUBLICATION_LINGER_NS,
            )?,
            client_liveness_timeout_ns: props.duration(
                prop::CLIENT_LIVENESS_TIMEOUT,
                default::CLIENT_LIVENESS_TIMEOUT_NS,
            )?,
            image_liveness_timeout_ns: props.duration(
                prop::IMAGE_LIVENESS_TIMEOUT,
                default::IMAGE_LIVENESS_TIMEOUT_NS,
            )?,
            publication_connection_timeout_ns: props.duration(
                prop::PUBLICATION_CONNECTION_TIMEOUT,
                default::PUBLICATION_CONNECTION_TIMEOUT_NS,
            )?,
            publication_unblock_timeout_ns: props.duration(
                prop::PUBLICATION_UNBLOCK_TIMEOUT,
                default::PUBLICATION_UNBLOCK_TIMEOUT_NS,
            )?,
            status_message_timeout_ns: props.duration(
                prop::STATUS_MESSAGE_TIMEOUT,
                default::STATUS_MESSAGE_TIMEOUT_NS,
            )?,
            untethered_window_limit_timeout_ns: props.duration(
                prop::UNTETHERED_WINDOW_LIMIT_TIMEOUT,
                default::UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS,
            )?,
            untethered_resting_timeout_ns: props.duration(
                prop::UNTETHERED_RESTING_TIMEOUT,
                default::UNTETHERED_RESTING_TIMEOUT_NS,
            )?,
            untethered_linger_timeout_ns,
            timer_interval_ns: props.duration(prop::TIMER_INTERVAL, default::TIMER_INTERVAL_NS)?,
            counter_free_to_reuse_timeout_ns: props.duration(
                prop::COUNTERS_FREE_TO_REUSE_TIMEOUT,
                default::COUNTER_FREE_TO_REUSE_TIMEOUT_NS,
            )?,
            conductor_buffer_length: props.size(
                prop::CONDUCTOR_BUFFER_LENGTH,
                default::CONDUCTOR_BUFFER_LENGTH,
            )?,
            to_clients_buffer_length: props.size(
                prop::TO_CLIENTS_BUFFER_LENGTH,
                default::TO_CLIENTS_BUFFER_LENGTH,
            )?,
            counters_values_buffer_length: props.size(
                prop::COUNTERS_VALUES_BUFFER_LENGTH,
                default::COUNTERS_VALUES_BUFFER_LENGTH,
            )?,
            error_buffer_length: props
                .size(prop::ERROR_BUFFER_LENGTH, default::ERROR_BUFFER_LENGTH)?,
            loss_report_buffer_length: props.size(
                prop::LOSS_REPORT_BUFFER_LENGTH,
                default::LOSS_REPORT_BUFFER_LENGTH,
            )?,
            file_page_size: props.size(prop::FILE_PAGE_SIZE, default::FILE_PAGE_SIZE)?,
            socket_sndbuf_length: props.size(prop::SOCKET_SNDBUF, default::SOCKET_SNDBUF_LENGTH)?,
            socket_rcvbuf_length: props.size(prop::SOCKET_RCVBUF, default::SOCKET_RCVBUF_LENGTH)?,
            socket_multicast_ttl: props
                .int(prop::SOCKET_MULTICAST_TTL, default::SOCKET_MULTICAST_TTL)?,
            unicast_flow_control_strategy: props.string(
                prop::UNICAST_FLOW_CONTROL_STRATEGY,
                default::UNICAST_FLOW_CONTROL_STRATEGY,
            ),
            multicast_flow_control_strategy: props.string(
                prop::MULTICAST_FLOW_CONTROL_STRATEGY,
                default::MULTICAST_FLOW_CONTROL_STRATEGY,
            ),
            flow_control_group_tag: props.int(prop::FLOW_CONTROL_GROUP_TAG, -1)?,
            flow_control_group_min_size: props.int(prop::FLOW_CONTROL_GROUP_MIN_SIZE, 0)?,
            flow_control_receiver_timeout_ns: props.duration(
                prop::FLOW_CONTROL_RECEIVER_TIMEOUT,
                default::FLOW_CONTROL_RECEIVER_TIMEOUT_NS,
            )?,
            congestion_control_supplier: props.string(
                prop::CONGESTION_CONTROL_SUPPLIER,
                default::CONGESTION_CONTROL_SUPPLIER,
            ),
            nak_unicast_delay_ns: props
                .duration(prop::NAK_UNICAST_DELAY, default::NAK_UNICAST_DELAY_NS)?,
            nak_unicast_retry_delay_ratio: props.int(
                prop::NAK_UNICAST_RETRY_DELAY_RATIO,
                default::NAK_UNICAST_RETRY_DELAY_RATIO,
            )?,
            nak_multicast_group_size: props.int(
                prop::NAK_MULTICAST_GROUP_SIZE,
                default::NAK_MULTICAST_GROUP_SIZE,
            )?,
            nak_multicast_max_backoff_ns: props
                .duration(prop::NAK_MULTICAST_MAX_BACKOFF, default::NAK_MAX_BACKOFF_NS)?,
            retransmit_unicast_delay_ns: props.duration(
                prop::RETRANSMIT_UNICAST_DELAY,
                default::RETRANSMIT_UNICAST_DELAY_NS,
            )?,
            retransmit_unicast_linger_ns: props.duration(
                prop::RETRANSMIT_UNICAST_LINGER,
                default::RETRANSMIT_UNICAST_LINGER_NS,
            )?,
            max_resend: props.int(prop::MAX_RESEND, default::MAX_RESEND)?,
            tether_subscriptions: props.bool(prop::TETHER_SUBSCRIPTIONS, true)?,
            reliable_stream: props.bool(prop::RELIABLE_STREAM, true)?,
            rejoin_stream: props.bool(prop::REJOIN_STREAM, true)?,
            spies_simulate_connection: props.bool(prop::SPIES_SIMULATE_CONNECTION, false)?,
            publication_reserved_session_id_low: props.int(
                prop::PUBLICATION_RESERVED_SESSION_ID_LOW,
                default::PUBLICATION_RESERVED_SESSION_ID_LOW,
            )?,
            publication_reserved_session_id_high: props.int(
                prop::PUBLICATION_RESERVED_SESSION_ID_HIGH,
                default::PUBLICATION_RESERVED_SESSION_ID_HIGH,
            )?,
            send_to_status_poll_ratio: props.int(
                prop::SEND_TO_STATUS_POLL_RATIO,
                default::SEND_TO_STATUS_POLL_RATIO,
            )?,
            stream_session_limit: props
                .int(prop::STREAM_SESSION_LIMIT, default::STREAM_SESSION_LIMIT)?,
            resource_free_limit: props
                .int(prop::RESOURCE_FREE_LIMIT, default::RESOURCE_FREE_LIMIT)?,
            termination_validator: props.string(prop::TERMINATION_VALIDATOR, "deny"),
            print_configuration: props.bool(prop::PRINT_CONFIGURATION, false)?,
            perform_storage_checks: props.bool(prop::PERFORM_STORAGE_CHECKS, true)?,
            low_file_store_warning_threshold: props
                .get(prop::LOW_FILE_STORE_WARNING_THRESHOLD)
                .map(|v| parse_size(prop::LOW_FILE_STORE_WARNING_THRESHOLD, v))
                .unwrap_or(Ok(default::LOW_FILE_STORE_WARNING_THRESHOLD))?,
            driver_timeout_ms: props.int(prop::DRIVER_TIMEOUT, default::DRIVER_TIMEOUT_MS)?,
            enable_experimental_features: props.bool(prop::ENABLE_EXPERIMENTAL_FEATURES, false)?,
            conductor_cycle_threshold_ns: props
                .duration(prop::CONDUCTOR_CYCLE_THRESHOLD, default::CYCLE_THRESHOLD_NS)?,
            sender_cycle_threshold_ns: props
                .duration(prop::SENDER_CYCLE_THRESHOLD, default::CYCLE_THRESHOLD_NS)?,
            receiver_cycle_threshold_ns: props
                .duration(prop::RECEIVER_CYCLE_THRESHOLD, default::CYCLE_THRESHOLD_NS)?,
        };
        config.validate()?;
        Ok(config)
    }

    /// Validates the configuration (upstream `MediaDriver.Context.conclude` checks).
    pub fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |key: &str, reason: String| ConfigError::Invalid {
            key: key.into(),
            reason,
        };
        check_term_length(self.term_buffer_length as i64)
            .map_err(|e| invalid(prop::TERM_BUFFER_LENGTH, e.to_string()))?;
        check_term_length(self.ipc_term_buffer_length as i64)
            .map_err(|e| invalid(prop::IPC_TERM_BUFFER_LENGTH, e.to_string()))?;
        check_page_size(self.file_page_size as i64)
            .map_err(|e| invalid(prop::FILE_PAGE_SIZE, e.to_string()))?;
        validate_mtu_length(self.mtu_length).map_err(|r| invalid(prop::MTU_LENGTH, r))?;
        validate_mtu_length(self.ipc_mtu_length).map_err(|r| invalid(prop::IPC_MTU_LENGTH, r))?;
        if self.publication_term_window_length > self.term_buffer_length {
            return Err(invalid(
                prop::PUBLICATION_TERM_WINDOW_LENGTH,
                format!("must not exceed term length {}", self.term_buffer_length),
            ));
        }
        if self.ipc_publication_term_window_length > self.ipc_term_buffer_length {
            return Err(invalid(
                prop::IPC_PUBLICATION_TERM_WINDOW_LENGTH,
                format!(
                    "must not exceed IPC term length {}",
                    self.ipc_term_buffer_length
                ),
            ));
        }
        if self.initial_window_length == 0 {
            return Err(invalid(
                prop::INITIAL_WINDOW_LENGTH,
                "must be positive".into(),
            ));
        }
        if self.publication_unblock_timeout_ns <= self.client_liveness_timeout_ns {
            return Err(invalid(
                prop::PUBLICATION_UNBLOCK_TIMEOUT,
                format!(
                    "{} must be greater than client liveness timeout {}",
                    self.publication_unblock_timeout_ns, self.client_liveness_timeout_ns
                ),
            ));
        }
        if self.publication_reserved_session_id_low > self.publication_reserved_session_id_high {
            return Err(invalid(
                prop::PUBLICATION_RESERVED_SESSION_ID_LOW,
                "low must not exceed high".into(),
            ));
        }
        Ok(())
    }

    /// Publication term window length for network publications (`termLength / 2` when unset).
    pub fn network_publication_term_window_length(&self, term_length: usize) -> usize {
        if self.publication_term_window_length == 0 {
            term_length / 2
        } else {
            self.publication_term_window_length.min(term_length)
        }
    }

    /// Publication term window length for IPC publications (`termLength` when unset).
    pub fn ipc_publication_window_length(&self, term_length: usize) -> usize {
        if self.ipc_publication_term_window_length == 0 {
            term_length
        } else {
            self.ipc_publication_term_window_length.min(term_length)
        }
    }

    /// Counters metadata length (values length x 4, as upstream).
    pub fn counters_metadata_buffer_length(&self) -> usize {
        self.counters_values_buffer_length
            * (aeron_agrona::counters::METADATA_LENGTH / aeron_agrona::counters::COUNTER_LENGTH)
    }
}

/// Validates an MTU length: frame aligned, larger than a data header, at most the max UDP payload.
pub fn validate_mtu_length(mtu_length: usize) -> Result<(), String> {
    if mtu_length <= data::HEADER_LENGTH || mtu_length > MAX_UDP_PAYLOAD_LENGTH {
        return Err(format!(
            "mtuLength must be a > HEADER_LENGTH and <= MAX_UDP_PAYLOAD_LENGTH: mtuLength={mtu_length}"
        ));
    }
    if !mtu_length.is_multiple_of(FRAME_ALIGNMENT) {
        return Err(format!(
            "mtuLength must be a multiple of FRAME_ALIGNMENT: mtuLength={mtu_length}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_upstream() {
        let c = DriverConfig::default();
        assert_eq!(c.threading_mode, ThreadingMode::Dedicated);
        assert_eq!(c.term_buffer_length, 16 * 1024 * 1024);
        assert_eq!(c.ipc_term_buffer_length, 64 * 1024 * 1024);
        assert_eq!(c.mtu_length, 1408);
        assert_eq!(c.client_liveness_timeout_ns, 10_000_000_000);
        assert_eq!(c.publication_linger_timeout_ns, 5_000_000_000);
        assert_eq!(c.conductor_buffer_length, 1024 * 1024 + 768);
        assert_eq!(c.to_clients_buffer_length, 1024 * 1024 + 128);
        assert_eq!(
            c.counters_metadata_buffer_length(),
            4 * c.counters_values_buffer_length
        );
        assert_eq!(
            c.network_publication_term_window_length(c.term_buffer_length),
            8 * 1024 * 1024
        );
        assert!(c.tether_subscriptions && c.reliable_stream && c.rejoin_stream);
        assert_eq!(c.untethered_linger_timeout_ns, None);
        assert_eq!(c.termination_validator, "deny");
    }

    #[test]
    fn explicit_overrides_env_overrides_default() {
        let mut props = Properties::from_env_vars([
            ("AERON_DIR".to_string(), "/tmp/from-env".to_string()),
            ("AERON_TERM_BUFFER_LENGTH".to_string(), "128k".to_string()),
            ("AERON_THREADING_MODE".to_string(), "SHARED".to_string()),
            ("PATH".to_string(), "/usr/bin".to_string()),
        ]);
        props.set(prop::AERON_DIR, "/tmp/explicit");
        props.load_str("# comment\naeron.mtu.length = 8k\naeron.client.liveness.timeout=2s\n");
        let c = DriverConfig::from_properties(&props).unwrap();
        assert_eq!(c.aeron_dir, PathBuf::from("/tmp/explicit"));
        assert_eq!(c.term_buffer_length, 128 * 1024);
        assert_eq!(c.threading_mode, ThreadingMode::Shared);
        assert_eq!(c.mtu_length, 8192);
        assert_eq!(c.client_liveness_timeout_ns, 2_000_000_000);
    }

    #[test]
    fn parsing_helpers() {
        assert_eq!(
            env_var_name("aeron.term.buffer.length"),
            "AERON_TERM_BUFFER_LENGTH"
        );
        assert_eq!(parse_size("k", "64k").unwrap(), 65536);
        assert_eq!(parse_size("k", "2M").unwrap(), 2 << 20);
        assert_eq!(parse_size("k", "1g").unwrap(), 1 << 30);
        assert_eq!(parse_duration_ns("k", "5s").unwrap(), 5_000_000_000);
        assert_eq!(parse_duration_ns("k", "10ms").unwrap(), 10_000_000);
        assert_eq!(parse_duration_ns("k", "7us").unwrap(), 7_000);
        assert_eq!(parse_duration_ns("k", "42").unwrap(), 42);
        assert!(parse_size("k", "abc").is_err());
        assert_eq!(
            IdleStrategyConfig::parse("org.agrona.concurrent.BusySpinIdleStrategy"),
            Some(IdleStrategyConfig::BusySpin)
        );
        assert_eq!(
            IdleStrategyConfig::parse("yield"),
            Some(IdleStrategyConfig::Yielding)
        );
        assert_eq!(
            "shared_network".parse::<ThreadingMode>(),
            Ok(ThreadingMode::SharedNetwork)
        );
    }

    #[test]
    fn invalid_values_are_rejected() {
        let check = |key: &str, value: &str| {
            let mut props = Properties::new();
            props.set(key, value);
            DriverConfig::from_properties(&props).expect_err(&format!("{key}={value}"))
        };
        assert!(matches!(
            check(prop::TERM_BUFFER_LENGTH, "100000"),
            ConfigError::Invalid { .. }
        ));
        assert!(matches!(
            check(prop::TERM_BUFFER_LENGTH, "32k"),
            ConfigError::Invalid { .. }
        ));
        assert!(matches!(
            check(prop::MTU_LENGTH, "1000"),
            ConfigError::Invalid { .. }
        ));
        assert!(matches!(
            check(prop::MTU_LENGTH, "128k"),
            ConfigError::Invalid { .. }
        ));
        assert!(matches!(
            check(prop::THREADING_MODE, "FAST"),
            ConfigError::InvalidValue { .. }
        ));
        assert!(matches!(
            check(prop::CONDUCTOR_IDLE_STRATEGY, "nap"),
            ConfigError::InvalidValue { .. }
        ));
        assert!(matches!(
            check(prop::DIR_DELETE_ON_START, "yes"),
            ConfigError::InvalidValue { .. }
        ));
        assert!(matches!(
            check(prop::PUBLICATION_UNBLOCK_TIMEOUT, "1s"),
            ConfigError::Invalid { .. }
        ));
    }
}
