//! The archive host: a media driver, an archive that other hosts can reach, and a stream of
//! numbers that the archive records.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use aeron_archive::{Archive, ArchiveContext};
use aeron_archive_client::{RecordingSignal, SourceLocation};

use crate::{launch_driver, remote, Result, IDLE, RECORDED_CHANNEL, RECORDED_STREAM_ID};

#[derive(Debug, Clone)]
pub struct HostConfig {
    /// Name or address of this host, as other hosts reach it.
    pub host: String,
    pub control_port: u16,
    /// For the files of the driver and the archive. Earlier recordings in it are deleted.
    pub dir: PathBuf,
    /// Time between two numbers.
    pub interval: Duration,
}

/// Starts an empty archive in `dir` that takes requests on `host:control_port`.
pub fn launch_archive(
    dir: &Path,
    aeron_dir: &Path,
    host: &str,
    control_port: u16,
) -> Result<Archive> {
    if dir.exists() {
        std::fs::remove_dir_all(dir)?;
    }
    let mut ctx = ArchiveContext::new(dir, aeron_dir);
    // The address of this host, not localhost: that would be another host for the others.
    ctx.control_channel = Some(format!("aeron:udp?endpoint={host}:{control_port}"));
    // Where this archive gets the data and the answers of another one that it replicates.
    ctx.replication_channel = format!("aeron:udp?endpoint={host}:0");
    ctx.replication_response_channel = format!("aeron:udp?endpoint={host}:0");
    Ok(Archive::launch(ctx)?)
}

/// Writes 1, 2, 3... and records them, while `running`.
pub fn run(config: &HostConfig, running: &AtomicBool) -> Result<()> {
    let aeron_dir = config.dir.join("aeron");
    let (_driver, aeron) = launch_driver(&aeron_dir)?;
    let archive_dir = config.dir.join("archive");
    let _archive = launch_archive(&archive_dir, &aeron_dir, &config.host, config.control_port)?;

    let mut archive = remote::connect(&aeron, &config.host, config.control_port, &config.host)?;
    archive.start_recording(
        RECORDED_CHANNEL,
        RECORDED_STREAM_ID,
        SourceLocation::Local,
        false,
    )?;
    let mut publication = aeron.add_exclusive_publication(RECORDED_CHANNEL, RECORDED_STREAM_ID)?;
    let started = archive.wait_for_signal(|s| s.signal == RecordingSignal::Start)?;
    let recording_id = started.recording_id;
    println!("host: recording {recording_id} started");

    let mut next = 1i64;
    let mut due = Instant::now();
    while running.load(Ordering::Relaxed) {
        if Instant::now() < due {
            std::thread::sleep(IDLE);
            continue;
        }
        let result = publication.offer(&next.to_le_bytes())?;
        if !result.is_success() {
            // For example back pressured: the same number is tried again.
            std::thread::sleep(IDLE);
            continue;
        }
        let recorded = archive.get_recording_position(recording_id)?;
        println!("host: appended {next}, recorded up to position {recorded}");
        next += 1;
        due += config.interval;
        archive.poll_for_recording_signals(|s| {
            println!("host: {:?} of recording {}", s.signal, s.recording_id);
        });
    }
    Ok(())
}
