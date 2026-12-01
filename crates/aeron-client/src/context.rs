//! Client configuration (`Aeron.Context`).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::error::AeronError;
use crate::subscription::ImageHandler;

/// Shared error handler.
pub type ErrorHandler = Arc<dyn Fn(&AeronError) + Send + Sync>;

/// Runs one duty cycle of an embedded INVOKER-mode media driver and returns its work count
/// (`Aeron.Context.driverAgentInvoker`).
pub type DriverAgentInvoker = Arc<dyn Fn() -> usize + Send + Sync>;

/// Default client keepalive interval (500 ms, as upstream).
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_millis(500);
/// Default driver timeout (10 s, as upstream `aeron.driver.timeout`).
pub const DRIVER_TIMEOUT: Duration = Duration::from_secs(10);
/// Default conductor idle sleep (16 ms, as upstream).
pub const IDLE_SLEEP: Duration = Duration::from_millis(16);

/// Client context.
#[derive(Clone)]
pub struct Context {
    /// Directory of the driver's CnC file (`aeron.dir`).
    pub aeron_dir: PathBuf,
    /// Driver liveness timeout and await-response timeout.
    pub driver_timeout: Duration,
    /// Interval at which the client heartbeat is refreshed.
    pub keepalive_interval: Duration,
    /// Idle sleep of the conductor thread.
    pub idle_sleep: Duration,
    /// Run the conductor inline via [`crate::Aeron::conductor_invoke`] instead of a thread.
    pub use_conductor_agent_invoker: bool,
    /// Invoker of an embedded INVOKER-mode driver, serviced while awaiting driver responses.
    pub driver_agent_invoker: Option<DriverAgentInvoker>,
    /// Called for asynchronous errors (driver timeout, client timeout, ...).
    pub error_handler: ErrorHandler,
    /// Default handler for images becoming available.
    pub available_image_handler: Option<ImageHandler>,
    /// Default handler for images going away.
    pub unavailable_image_handler: Option<ImageHandler>,
    /// Client name appended to the heartbeat counter label.
    pub client_name: String,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context")
            .field("aeron_dir", &self.aeron_dir)
            .field("driver_timeout", &self.driver_timeout)
            .field("keepalive_interval", &self.keepalive_interval)
            .field(
                "use_conductor_agent_invoker",
                &self.use_conductor_agent_invoker,
            )
            .field("driver_agent_invoker", &self.driver_agent_invoker.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for Context {
    fn default() -> Self {
        let aeron_dir = std::env::var("AERON_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| default_aeron_dir());
        let driver_timeout = std::env::var("AERON_DRIVER_TIMEOUT")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(DRIVER_TIMEOUT);
        Self {
            aeron_dir,
            driver_timeout,
            keepalive_interval: KEEPALIVE_INTERVAL,
            idle_sleep: IDLE_SLEEP,
            use_conductor_agent_invoker: false,
            driver_agent_invoker: None,
            error_handler: Arc::new(|e| eprintln!("aeron client error: {e}")),
            available_image_handler: None,
            unavailable_image_handler: None,
            client_name: String::new(),
        }
    }
}

impl Context {
    /// Context for the driver in `aeron_dir`.
    pub fn new(aeron_dir: impl Into<PathBuf>) -> Self {
        Self {
            aeron_dir: aeron_dir.into(),
            ..Self::default()
        }
    }
}

/// Default `aeron.dir`, matching the driver default.
pub fn default_aeron_dir() -> PathBuf {
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "default".into());
    let name = format!("aeron-{user}");
    let shm = std::path::Path::new("/dev/shm");
    if cfg!(target_os = "linux") && shm.is_dir() {
        shm.join(name)
    } else {
        std::env::temp_dir().join(name)
    }
}
