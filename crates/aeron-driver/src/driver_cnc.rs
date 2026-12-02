//! Driver-side CnC file creation and active driver detection (Req 4.5, 4.6, 8.1, 8.7).

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aeron_agrona::ring_buffer::descriptor::{CONSUMER_HEARTBEAT_OFFSET, TRAILER_LENGTH};
use aeron_agrona::{
    AgentError, AtomicCounter, BroadcastTransmitter, CountersManager, DistinctErrorLog, EpochClock,
    ManyToOneRingBuffer, RingBuffer, SystemEpochClock,
};
use aeron_protocol::cnc::{CncError, CncFile, CncLayout, CncView, CNC_FILE, CNC_VERSION};

use crate::config::DriverConfig;
use crate::system_counters::{self, SystemCounters};

/// Errors starting the driver's shared-memory resources.
#[derive(Debug, thiserror::Error)]
pub enum DriverStartError {
    /// Another driver is active in the same directory (Req 8.7).
    #[error("active driver detected in {0}")]
    ActiveDriver(PathBuf),
    /// CnC creation failure.
    #[error(transparent)]
    Cnc(#[from] CncError),
    /// Buffer layout failure.
    #[error("invalid CnC region: {0}")]
    Layout(String),
    /// File system failure.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Reads the to-driver consumer heartbeat (ms since epoch) from an existing CnC file in `dir`.
/// Returns `None` when there is no readable, compatible CnC file.
pub fn driver_heartbeat_ms(dir: &Path) -> Option<i64> {
    let path = dir.join(CNC_FILE);
    if !path.is_file() {
        return None;
    }
    let cnc = CncFile::open(&path).ok()?;
    let to_driver = cnc.view().to_driver_buffer().ok()?;
    let capacity = to_driver.capacity().checked_sub(TRAILER_LENGTH)?;
    to_driver
        .get_i64_volatile(capacity + CONSUMER_HEARTBEAT_OFFSET)
        .ok()
}

/// `true` if a driver in `dir` has heart-beaten within `driver_timeout_ms` of `now_ms`
/// (upstream `CommonContext.isDriverActive`).
pub fn is_driver_active(dir: &Path, driver_timeout_ms: i64, now_ms: i64) -> bool {
    driver_heartbeat_ms(dir).is_some_and(|heartbeat| now_ms - heartbeat <= driver_timeout_ms)
}

/// The driver's CnC file with its regions wrapped by the driver-side primitives.
///
/// Views over the mapping are `'static` and kept valid by the `Arc<CncFile>` owned here and by
/// every handle that escapes (e.g. error handlers).
pub struct DriverCnc {
    to_driver: ManyToOneRingBuffer<'static>,
    to_clients: BroadcastTransmitter<'static>,
    counters: CountersManager<'static, SystemEpochClock>,
    system_counters: SystemCounters<'static>,
    error_log: Arc<DistinctErrorLog<'static, SystemEpochClock>>,
    view: CncView<'static>,
    dir: PathBuf,
    // Declared last so the mapping outlives every view above when dropped.
    cnc: Arc<CncFile>,
}

impl std::fmt::Debug for DriverCnc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriverCnc")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl DriverCnc {
    /// Prepares `aeron.dir` and creates `cnc.dat`:
    /// - refuses to start if an active driver heart-beats in the directory, unless
    ///   `dir_delete_on_start` is set;
    /// - otherwise removes a stale directory and recreates it;
    /// - initialises the ring, broadcast, counters (system counters first) and error log;
    /// - publishes the CnC version last to signal readiness.
    pub fn create(config: &DriverConfig) -> Result<Self, DriverStartError> {
        let clock = SystemEpochClock;
        let dir = config.aeron_dir.clone();
        let now_ms = clock.time();

        if dir.exists() {
            // `dir_delete_on_start` takes the directory over unconditionally (upstream
            // `MediaDriver.Context.dirDeleteOnStart`), e.g. after the owner was killed.
            if !config.dir_delete_on_start
                && is_driver_active(&dir, config.driver_timeout_ms, now_ms)
            {
                return Err(DriverStartError::ActiveDriver(dir));
            }
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;

        let layout = CncLayout {
            to_driver_buffer_length: config.conductor_buffer_length,
            to_clients_buffer_length: config.to_clients_buffer_length,
            counters_metadata_buffer_length: config.counters_metadata_buffer_length(),
            counters_values_buffer_length: config.counters_values_buffer_length,
            error_log_buffer_length: config.error_buffer_length,
        };
        let cnc = Arc::new(CncFile::create(
            dir.join(CNC_FILE),
            &layout,
            config.file_page_size,
            config.client_liveness_timeout_ns,
            now_ms,
            std::process::id() as i64,
            config.file_page_size as i32,
        )?);
        // SAFETY: `cnc` is stored in the returned struct (dropped after every view, being the
        // last field) and cloned into any handle that keeps a view beyond the struct.
        let view = unsafe { cnc.detached_view() };
        let layout_err = |e: &dyn std::fmt::Display| DriverStartError::Layout(e.to_string());

        let to_driver =
            ManyToOneRingBuffer::new(view.to_driver_buffer()?).map_err(|e| layout_err(&e))?;
        to_driver.set_consumer_heartbeat_time(now_ms);
        let to_clients =
            BroadcastTransmitter::new(view.to_clients_buffer()?).map_err(|e| layout_err(&e))?;
        let mut counters = CountersManager::new(
            view.counters_metadata_buffer()?,
            view.counters_values_buffer()?,
            SystemEpochClock,
            config.counter_free_to_reuse_timeout_ns / 1_000_000,
        )
        .map_err(|e| layout_err(&e))?;
        let system_counters =
            SystemCounters::allocate(&mut counters).map_err(|e| layout_err(&e))?;
        let error_log = Arc::new(
            DistinctErrorLog::new(view.error_log_buffer()?, SystemEpochClock)
                .map_err(|e| layout_err(&e))?,
        );

        view.signal_cnc_ready(CNC_VERSION);

        Ok(Self {
            to_driver,
            to_clients,
            counters,
            system_counters,
            error_log,
            view,
            dir,
            cnc,
        })
    }

    /// `aeron.dir` of this driver.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// CnC view.
    pub fn view(&self) -> CncView<'static> {
        self.view
    }

    /// Shared handle on the mapping (keep it alive alongside any detached view).
    pub fn file(&self) -> Arc<CncFile> {
        Arc::clone(&self.cnc)
    }

    /// To-driver command ring.
    pub fn to_driver(&self) -> &ManyToOneRingBuffer<'static> {
        &self.to_driver
    }

    /// To-clients broadcast transmitter.
    pub fn to_clients(&mut self) -> &mut BroadcastTransmitter<'static> {
        &mut self.to_clients
    }

    /// Counters manager.
    pub fn counters(&mut self) -> &mut CountersManager<'static, SystemEpochClock> {
        &mut self.counters
    }

    /// Counters manager (shared).
    pub fn counters_ref(&self) -> &CountersManager<'static, SystemEpochClock> {
        &self.counters
    }

    /// System counters.
    pub fn system_counters(&self) -> &SystemCounters<'static> {
        &self.system_counters
    }

    /// Distinct error log.
    pub fn error_log(&self) -> &Arc<DistinctErrorLog<'static, SystemEpochClock>> {
        &self.error_log
    }

    /// Updates the consumer heartbeat clients use to detect a live driver.
    pub fn heartbeat(&self, now_ms: i64) {
        self.to_driver.set_consumer_heartbeat_time(now_ms);
    }

    /// Error handler for agents: records into the error log and increments the `ERRORS`
    /// system counter (Req 4.6).
    pub fn error_handler(&self) -> aeron_agrona::ErrorHandler {
        let keep_alive = Arc::clone(&self.cnc);
        let error_log = Arc::clone(&self.error_log);
        let errors: AtomicCounter<'static> = self.system_counters.get(system_counters::ERRORS);
        Box::new(move |error: &AgentError| {
            let _keep_alive = &keep_alive;
            errors.increment();
            match error {
                AgentError::Failure(e) => {
                    error_log.record(e.as_ref());
                }
                AgentError::Terminated => {
                    error_log.record_message("agent terminated");
                }
            }
        })
    }

    /// Deletes `aeron.dir` (used for `aeron.dir.delete.on.shutdown`).
    pub fn delete_dir(&self) -> io::Result<()> {
        std::fs::remove_dir_all(&self.dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{prop, Properties};
    use aeron_agrona::{CountersReader, ErrorLogReader};

    fn config(dir: &Path) -> DriverConfig {
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, dir.to_str().unwrap())
            .set(prop::CONDUCTOR_BUFFER_LENGTH, "64k")
            .set(prop::TO_CLIENTS_BUFFER_LENGTH, "64k")
            .set(prop::COUNTERS_VALUES_BUFFER_LENGTH, "64k")
            .set(prop::ERROR_BUFFER_LENGTH, "64k");
        let mut c = DriverConfig::from_properties(&props).unwrap();
        c.conductor_buffer_length += TRAILER_LENGTH;
        c.to_clients_buffer_length += aeron_agrona::broadcast::descriptor::TRAILER_LENGTH;
        c
    }

    fn temp_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("aeron-rust-test-{name}-{}", std::process::id()))
    }

    #[test]
    fn creates_cnc_with_system_counters_and_detects_active_driver() {
        let dir = temp_dir("cnc");
        let cfg = config(&dir);
        let driver = DriverCnc::create(&cfg).unwrap();

        // Readable by a client-side reader with upstream layout.
        let cnc = CncFile::open(dir.join(CNC_FILE)).unwrap();
        let view = cnc.view();
        assert_eq!(view.cnc_version(), CNC_VERSION);
        assert_eq!(view.pid(), std::process::id() as i64);
        assert_eq!(
            view.client_liveness_timeout_ns(),
            cfg.client_liveness_timeout_ns
        );
        let reader = CountersReader::new(
            view.counters_metadata_buffer().unwrap(),
            view.counters_values_buffer().unwrap(),
        )
        .unwrap();
        let mut labels = Vec::new();
        reader
            .for_each(|id, type_id, key, label| {
                assert_eq!(type_id, 0);
                assert_eq!(i32::from_le_bytes(key[..4].try_into().unwrap()), id);
                labels.push(label.to_string());
            })
            .unwrap();
        assert_eq!(labels.len(), system_counters::ALL.len());
        assert_eq!(labels[0], "Bytes sent");
        assert!(labels[15].starts_with("Errors: version=1.53.0"));
        assert_eq!(
            reader
                .counter_value(system_counters::CONTROL_PROTOCOL_VERSION.id)
                .unwrap(),
            65536
        );

        // Active driver detected; second start refused.
        assert!(is_driver_active(
            &dir,
            cfg.driver_timeout_ms,
            SystemEpochClock.time()
        ));
        assert!(matches!(
            DriverCnc::create(&cfg),
            Err(DriverStartError::ActiveDriver(_))
        ));

        // Error handler records to the error log and counts errors.
        let mut handler = driver.error_handler();
        let err = AgentError::failure(io::Error::other("boom"));
        handler(&err);
        handler(&err);
        assert_eq!(reader.counter_value(system_counters::ERRORS.id).unwrap(), 2);
        let mut observed = Vec::new();
        ErrorLogReader::read(&view.error_log_buffer().unwrap(), 0, |o| observed.push(o));
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].observation_count, 2);
        assert_eq!(observed[0].encoded_error, "boom");

        // A stale heartbeat lets a new driver take over the directory.
        driver.heartbeat(SystemEpochClock.time() - cfg.driver_timeout_ms - 1_000);
        drop(handler);
        drop(driver);
        drop(cnc);
        let restarted = DriverCnc::create(&cfg).unwrap();
        restarted.delete_dir().unwrap();
    }

    #[test]
    fn dir_delete_on_start_replaces_a_recently_heartbeating_directory() {
        // A driver killed without shutdown leaves a fresh heartbeat behind (upstream
        // `dirDeleteOnStart` skips the active-driver check).
        let dir = temp_dir("delete-on-start");
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = config(&dir);
        let killed = DriverCnc::create(&cfg).unwrap();
        assert!(is_driver_active(
            &dir,
            cfg.driver_timeout_ms,
            SystemEpochClock.time()
        ));
        std::mem::forget(killed);

        cfg.dir_delete_on_start = true;
        let restarted = DriverCnc::create(&cfg).unwrap();
        restarted.delete_dir().unwrap();
    }
}
