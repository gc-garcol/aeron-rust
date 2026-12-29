//! Records a number every two seconds. Environment: `ARCHIVEHOST`, `CONTROLPORT`, `DATA`.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use archive_multi_host_example::host::{run, HostConfig};
use archive_multi_host_example::{env_or, Result, CONTROL_PORT};

fn main() -> Result<()> {
    let data = env_or("DATA", "target/archive-multi-host".to_string())?;
    let config = HostConfig {
        host: env_or("ARCHIVEHOST", "localhost".into())?,
        control_port: env_or("CONTROLPORT", CONTROL_PORT)?,
        dir: std::path::Path::new(&data).join("host"),
        interval: Duration::from_secs(2),
    };
    run(&config, &AtomicBool::new(true))
}
