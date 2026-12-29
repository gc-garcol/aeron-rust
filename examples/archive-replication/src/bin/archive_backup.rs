//! Replicates the recording of the host. Environment: `ARCHIVEHOST`, `CONTROLPORT`, `THISHOST`,
//! `BACKUPCONTROLPORT`, `DATA`.

use std::path::Path;
use std::sync::atomic::AtomicBool;

use archive_multi_host_example::{env_or, Result, CONTROL_PORT};
use archive_replication_example::backup::{run, BackupConfig};
use archive_replication_example::BACKUP_CONTROL_PORT;

fn main() -> Result<()> {
    let data = env_or("DATA", "target/archive-replication".to_string())?;
    let config = BackupConfig {
        archive_host: env_or("ARCHIVEHOST", "localhost".into())?,
        archive_control_port: env_or("CONTROLPORT", CONTROL_PORT)?,
        this_host: env_or("THISHOST", "localhost".into())?,
        control_port: env_or("BACKUPCONTROLPORT", BACKUP_CONTROL_PORT)?,
        dir: Path::new(&data).join("backup"),
    };
    run(&config, &AtomicBool::new(true))
}
