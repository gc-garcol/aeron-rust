//! The client: replays from the host, then goes on from the backup where it stopped.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use aeron_archive_client::AeronArchive;
use archive_multi_host_example::remote::{self, Replay};
use archive_multi_host_example::{launch_driver, Result, IDLE};

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub archive_host: String,
    pub archive_control_port: u16,
    pub backup_host: String,
    pub backup_control_port: u16,
    /// Name or address of this host, as the other two reach it.
    pub this_host: String,
    /// The number after which the client leaves the host.
    pub switch_after: i64,
    /// For the files of the driver.
    pub dir: PathBuf,
}

/// Where a number came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Host,
    Backup,
}

/// Reads up to `switch_after` from the host, then from the backup, while `running`. Fails when a
/// replay ends before that.
pub fn run(
    config: &ClientConfig,
    running: &AtomicBool,
    mut on_number: impl FnMut(Source, i64),
) -> Result<()> {
    let (_driver, aeron) = launch_driver(&config.dir.join("aeron"))?;
    // The position after the last message: where the next one starts, in every copy of the
    // recording.
    let mut position = 0;

    let (host, port) = (&config.archive_host, config.archive_control_port);
    let connected = remote::retry("the archive host", running, || {
        remote::connect(&aeron, host, port, &config.this_host).map(Some)
    });
    let Some(mut archive) = connected else {
        return Ok(());
    };
    if let Some(replay) = start(&mut archive, position, config, running)? {
        let last = config.switch_after;
        let done = read(&replay, &mut position, running, |number| {
            on_number(Source::Host, number);
            number >= last
        });
        if !done {
            return if running.load(Ordering::Relaxed) {
                Err(format!("lost the host at position {position}").into())
            } else {
                Ok(())
            };
        }
        println!("client: leaves the host after {last}, at position {position}");
        archive.stop_replay(replay.session_id)?;
    }
    archive.close();

    let (host, port) = (&config.backup_host, config.backup_control_port);
    let connected = remote::retry("the backup", running, || {
        remote::connect(&aeron, host, port, &config.this_host).map(Some)
    });
    let Some(mut archive) = connected else {
        return Ok(());
    };
    if let Some(replay) = start(&mut archive, position, config, running)? {
        read(&replay, &mut position, running, |number| {
            on_number(Source::Backup, number);
            false
        });
        if running.load(Ordering::Relaxed) {
            return Err("the replay of the backup ended".into());
        }
    }
    Ok(())
}

/// Starts a replay at `position`, once the archive has recorded that far: a backup may be behind
/// the host. `None` once not `running`.
fn start(
    archive: &mut AeronArchive<'_>,
    position: i64,
    config: &ClientConfig,
    running: &AtomicBool,
) -> Result<Option<Replay>> {
    let ready = remote::retry("the recording", running, || {
        let Some(recording_id) = remote::find_recording(archive)? else {
            return Ok(None);
        };
        let recorded = archive.get_max_recorded_position(recording_id)?;
        Ok((recorded >= position).then_some(recording_id))
    });
    ready
        .map(|id| remote::replay(archive, id, position, &config.this_host))
        .transpose()
}

/// Passes on numbers until one is the last (`true`), or the replay ends or this stops (`false`).
fn read(
    replay: &Replay,
    position: &mut i64,
    running: &AtomicBool,
    mut is_last: impl FnMut(i64) -> bool,
) -> bool {
    while running.load(Ordering::Relaxed) {
        let mut last = false;
        // One message at a time, so that none after the last one is taken.
        let polled = replay.subscription.poll(
            |message, header| {
                *position = header.position();
                last = remote::decode(message).is_some_and(&mut is_last);
            },
            1,
        );
        if last {
            return true;
        }
        if polled == 0 {
            if !replay.subscription.is_connected() {
                return false;
            }
            std::thread::sleep(IDLE);
        }
    }
    false
}
