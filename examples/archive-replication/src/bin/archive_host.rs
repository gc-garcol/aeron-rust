//! The host of the multi-host example. Environment: `ARCHIVEHOST`, `CONTROLPORT`, `DATA`.

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use archive_multi_host_example::host::{run, HostConfig};
use archive_multi_host_example::{env_or, Result, CONTROL_PORT};

fn main() -> Result<()> {
    let data = env_or("DATA", "target/archive-replication".to_string())?;
    let config = HostConfig {
        host: env_or("ARCHIVEHOST", "localhost".into())?,
        control_port: env_or("CONTROLPORT", CONTROL_PORT)?,
        dir: Path::new(&data).join("host"),
        interval: Duration::from_secs(1),
    };
    run(&config, &AtomicBool::new(true))
}
