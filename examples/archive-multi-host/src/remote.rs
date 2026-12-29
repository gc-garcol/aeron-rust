//! Using an archive on another host. Everything the archive sends goes to an address of this
//! host, so requests name one: `this_host` must be reachable from the archive.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use aeron_archive_client::{AeronArchive, ArchiveClientContext, ReplayParams};
use aeron_client::{Aeron, Subscription};

use crate::{Result, IDLE, RECORDED_CHANNEL, RECORDED_STREAM_ID, REPLAY_STREAM_ID};

const TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// Connects to the archive on `archive_host`.
pub fn connect<'a>(
    aeron: &'a Aeron,
    archive_host: &str,
    control_port: u16,
    this_host: &str,
) -> Result<AeronArchive<'a>> {
    let ctx = ArchiveClientContext {
        control_request_channel: format!("aeron:udp?endpoint={archive_host}:{control_port}"),
        // Port 0: the driver picks a free one, which the client tells the archive.
        control_response_channel: format!("aeron:udp?endpoint={this_host}:0"),
        message_timeout: TIMEOUT,
        ..Default::default()
    };
    Ok(AeronArchive::connect(aeron, ctx)?)
}

/// Tries until `attempt` returns something. `None` once not `running`.
pub fn retry<T>(
    what: &str,
    running: &AtomicBool,
    mut attempt: impl FnMut() -> Result<Option<T>>,
) -> Option<T> {
    let mut last_error = String::new();
    while running.load(Ordering::Relaxed) {
        match attempt() {
            Ok(Some(value)) => return Some(value),
            Ok(None) => {}
            Err(e) => {
                let error = e.to_string();
                if error != last_error {
                    println!("waiting for {what}: {error}");
                    last_error = error;
                }
            }
        }
        std::thread::sleep(RETRY_INTERVAL);
    }
    None
}

/// The latest recording of the host's stream, if there is one yet.
pub fn find_recording(archive: &mut AeronArchive<'_>) -> Result<Option<i64>> {
    let mut last = None;
    archive.list_recordings_for_uri(0, 100, RECORDED_CHANNEL, RECORDED_STREAM_ID, |d| {
        last = Some(d.recording_id);
    })?;
    Ok(last)
}

/// A replay from an archive to this host.
#[derive(Debug)]
pub struct Replay {
    pub session_id: i64,
    pub subscription: Subscription,
}

/// Has the archive send the recording from `position` on, and what is recorded later.
pub fn replay(
    archive: &mut AeronArchive<'_>,
    recording_id: i64,
    position: i64,
    this_host: &str,
) -> Result<Replay> {
    let subscription = archive.aeron().add_subscription(
        &format!("aeron:udp?endpoint={this_host}:0"),
        REPLAY_STREAM_ID,
    )?;
    let deadline = Instant::now() + TIMEOUT;
    // The archive needs the port that the driver picked.
    let endpoint = loop {
        if let Some(endpoint) = subscription.resolved_endpoint() {
            break endpoint;
        }
        if Instant::now() >= deadline {
            return Err("no port for the replay".into());
        }
        std::thread::sleep(IDLE);
    };
    let session_id = archive.start_replay(
        recording_id,
        &format!("aeron:udp?endpoint={endpoint}"),
        REPLAY_STREAM_ID,
        ReplayParams {
            position,
            ..Default::default()
        },
    )?;
    while !subscription.is_connected() {
        if Instant::now() >= deadline {
            return Err("the replay did not start".into());
        }
        std::thread::sleep(IDLE);
    }
    println!("replaying recording {recording_id} from position {position} to {endpoint}");
    Ok(Replay {
        session_id,
        subscription,
    })
}

/// The number in a message.
pub fn decode(message: &[u8]) -> Option<i64> {
    message.first_chunk().map(|b| i64::from_le_bytes(*b))
}
