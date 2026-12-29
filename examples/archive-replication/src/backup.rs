//! The backup: an archive of its own that replicates the recording of the host, and goes on
//! serving what it has when the host is gone.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use aeron_archive_client::{AeronArchive, ArchiveClientContext, ReplicationParams};
use archive_multi_host_example::host::launch_archive;
use archive_multi_host_example::{launch_driver, remote, Result};

/// `AeronArchive.Configuration.CONTROL_STREAM_ID_DEFAULT`.
const CONTROL_STREAM_ID: i32 = 10;
const REPORT_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct BackupConfig {
    pub archive_host: String,
    pub archive_control_port: u16,
    /// Name or address of this host, as the archive host and the client reach it.
    pub this_host: String,
    pub control_port: u16,
    /// For the files of the driver and the archive. Earlier recordings in it are deleted.
    pub dir: PathBuf,
}

/// Replicates the recording of the host, while `running`.
pub fn run(config: &BackupConfig, running: &AtomicBool) -> Result<()> {
    let aeron_dir = config.dir.join("aeron");
    let (_driver, aeron) = launch_driver(&aeron_dir)?;
    let _archive = launch_archive(
        &config.dir.join("archive"),
        &aeron_dir,
        &config.this_host,
        config.control_port,
    )?;
    let mut local = AeronArchive::connect(&aeron, ArchiveClientContext::default())?;

    let (host, port) = (&config.archive_host, config.archive_control_port);
    let connected = remote::retry("the archive host", running, || {
        remote::connect(&aeron, host, port, &config.this_host).map(Some)
    });
    let Some(mut source) = connected else {
        return Ok(());
    };
    let found = remote::retry("a recording", running, || {
        remote::find_recording(&mut source)
    });
    let Some(source_recording_id) = found else {
        return Ok(());
    };
    // The archive of this host does the work: it has the other one replay the recording to it, and
    // follows it for as long as it is recorded.
    local.replicate(
        source_recording_id,
        CONTROL_STREAM_ID,
        &format!("aeron:udp?endpoint={host}:{port}"),
        ReplicationParams::default(),
    )?;
    source.close();
    println!("backup: replicating recording {source_recording_id} of {host}:{port}");

    let mut recording_id = None;
    let mut reported = Instant::now();
    while running.load(Ordering::Relaxed) {
        local.poll_for_recording_signals(|s| {
            println!("backup: {:?} at position {}", s.signal, s.position);
            recording_id = Some(s.recording_id);
        });
        if let Some(error) = local.poll_for_error_response() {
            println!("backup: {error}");
        }
        if let (Some(id), true) = (recording_id, reported.elapsed() >= REPORT_INTERVAL) {
            reported = Instant::now();
            let position = local.get_max_recorded_position(id)?;
            println!("backup: recorded up to position {position}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}
