//! Replays the recording of the archive host. Environment: `ARCHIVEHOST`, `CONTROLPORT`,
//! `THISHOST`, `DATA`.

use std::sync::atomic::AtomicBool;

use archive_multi_host_example::client::{run, ClientConfig};
use archive_multi_host_example::{env_or, Result, CONTROL_PORT};

fn main() -> Result<()> {
    let data = env_or("DATA", "target/archive-multi-host".to_string())?;
    let config = ClientConfig {
        archive_host: env_or("ARCHIVEHOST", "localhost".into())?,
        control_port: env_or("CONTROLPORT", CONTROL_PORT)?,
        this_host: env_or("THISHOST", "localhost".into())?,
        dir: std::path::Path::new(&data).join("client"),
    };
    run(&config, &AtomicBool::new(true), |number| {
        println!("client: received {number}");
    })
}
