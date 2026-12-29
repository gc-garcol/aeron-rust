//! The client: a media driver without an archive. It asks the archive of the other host.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{launch_driver, remote, Result, IDLE};

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub archive_host: String,
    pub control_port: u16,
    /// Name or address of this host, as the archive host reaches it.
    pub this_host: String,
    /// For the files of the driver.
    pub dir: PathBuf,
}

/// Replays the recording from its start and follows it, while `running`. Fails when the replay
/// ends, for example with the host.
pub fn run(
    config: &ClientConfig,
    running: &AtomicBool,
    mut on_number: impl FnMut(i64),
) -> Result<()> {
    let (_driver, aeron) = launch_driver(&config.dir.join("aeron"))?;
    let (host, port) = (&config.archive_host, config.control_port);
    let connected = remote::retry("the archive", running, || {
        remote::connect(&aeron, host, port, &config.this_host).map(Some)
    });
    let Some(mut archive) = connected else {
        return Ok(());
    };
    println!("client: connected to the archive on {host}:{port}");
    let found = remote::retry("a recording", running, || {
        remote::find_recording(&mut archive)
    });
    let Some(recording_id) = found else {
        return Ok(());
    };
    let replay = remote::replay(&mut archive, recording_id, 0, &config.this_host)?;
    while running.load(Ordering::Relaxed) {
        let polled = replay.subscription.poll(
            |message, _| {
                if let Some(number) = remote::decode(message) {
                    on_number(number);
                }
            },
            10,
        );
        if polled == 0 {
            if !replay.subscription.is_connected() {
                return Err("the replay ended".into());
            }
            std::thread::sleep(IDLE);
        }
    }
    Ok(())
}
