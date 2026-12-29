//! Reads from the host, then from the backup. Environment: `ARCHIVEHOST`, `CONTROLPORT`,
//! `BACKUPHOST`, `BACKUPCONTROLPORT`, `THISHOST`, `DATA`.

use std::path::Path;
use std::sync::atomic::AtomicBool;

use archive_multi_host_example::{env_or, Result, CONTROL_PORT};
use archive_replication_example::client::{run, ClientConfig};
use archive_replication_example::BACKUP_CONTROL_PORT;

fn main() -> Result<()> {
    let data = env_or("DATA", "target/archive-replication".to_string())?;
    let config = ClientConfig {
        archive_host: env_or("ARCHIVEHOST", "localhost".into())?,
        archive_control_port: env_or("CONTROLPORT", CONTROL_PORT)?,
        backup_host: env_or("BACKUPHOST", "localhost".into())?,
        backup_control_port: env_or("BACKUPCONTROLPORT", BACKUP_CONTROL_PORT)?,
        this_host: env_or("THISHOST", "localhost".into())?,
        switch_after: 20,
        dir: Path::new(&data).join("client"),
    };
    run(&config, &AtomicBool::new(true), |source, number| {
        println!("client: received {number} from the {source:?}");
    })
}
