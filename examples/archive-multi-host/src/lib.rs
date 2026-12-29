//! Rust version of the Aeron cookbook's [multi-host archive sample]: one host records a stream in
//! its archive, a client on another host finds the recording and has it replayed to itself.
//!
//! - [`host`]: the archive host, which writes a number every two seconds and records them.
//! - [`client`]: the client on the other host.
//! - [`remote`]: what a client needs to use an archive on another host.
//!
//! [multi-host archive sample]: https://aeron.io/docs/aeron-archive/multi-host-sample/

use std::path::Path;
use std::time::Duration;

use aeron_client::{Aeron, Context};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

pub mod client;
pub mod host;
pub mod remote;

/// Channel and stream that the host writes to and records.
pub const RECORDED_CHANNEL: &str = "aeron:ipc";
pub const RECORDED_STREAM_ID: i32 = 100;
/// Stream of a replay to a client.
pub const REPLAY_STREAM_ID: i32 = 200;
/// Port on which an archive takes requests.
pub const CONTROL_PORT: u16 = 17000;

/// How long an idle loop sleeps.
pub const IDLE: Duration = Duration::from_millis(1);

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Starts a media driver in `dir`, and a client of it.
pub fn launch_driver(dir: &Path) -> Result<(MediaDriver, Aeron)> {
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().ok_or("directory name")?)
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_LENGTH, "1m")
        .set(prop::IPC_TERM_BUFFER_LENGTH, "1m");
    let driver = MediaDriver::launch(DriverConfig::from_properties(&props)?)?;
    let aeron = Aeron::connect(Context::new(dir))?;
    Ok((driver, aeron))
}

/// The environment variable, or the default if it is not set.
pub fn env_or<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("bad {name}: {value}").into()),
        Err(_) => Ok(default),
    }
}
