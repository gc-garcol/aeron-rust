//! Per-stream and per-client counters with upstream key/label layouts
//! (`io.aeron.driver.status.StreamCounter`, `io.aeron.status.HeartbeatTimestamp`).

use aeron_agrona::counters::MAX_LABEL_LENGTH;
use aeron_agrona::{AtomicCounter, CountersError, CountersManager, EpochClock};
use aeron_protocol::counter_types::{
    DRIVER_HEARTBEAT_TYPE_ID, DRIVER_PUBLISHER_LIMIT_TYPE_ID, DRIVER_PUBLISHER_POS_TYPE_ID,
    DRIVER_SUBSCRIBER_POSITION_TYPE_ID,
};

/// Key offset of the registration id.
pub const REGISTRATION_ID_OFFSET: usize = 0;
/// Key offset of the session id.
pub const SESSION_ID_OFFSET: usize = 8;
/// Key offset of the stream id.
pub const STREAM_ID_OFFSET: usize = 12;
/// Key offset of the (length-prefixed) channel.
pub const CHANNEL_OFFSET: usize = 16;
/// Max channel bytes stored in the key.
pub const MAX_CHANNEL_LENGTH: usize = aeron_agrona::counters::MAX_KEY_LENGTH - (CHANNEL_OFFSET + 4);

/// Publisher limit counter name.
pub const PUBLISHER_LIMIT_NAME: &str = "pub-lmt";
/// Concurrent publisher position counter name.
pub const PUBLISHER_POS_CONCURRENT_NAME: &str = "pub-pos (concurrent)";
/// Exclusive publisher position counter name.
pub const PUBLISHER_POS_EXCLUSIVE_NAME: &str = "pub-pos (exclusive)";
/// Subscriber position counter name.
pub const SUBSCRIBER_POSITION_NAME: &str = "sub-pos";
/// Client heartbeat counter name.
pub const CLIENT_HEARTBEAT_NAME: &str = "client-heartbeat";

fn ascii_truncated(s: &str, max: usize) -> String {
    s.chars()
        .map(|c| if c.is_ascii() { c } else { '?' })
        .take(max)
        .collect()
}

/// Allocates a stream counter (`StreamCounter.allocateCounterId`): key = registration id,
/// session id, stream id, channel; label = `name: regId sessionId streamId channel [@join]`.
#[allow(clippy::too_many_arguments)]
pub fn allocate_stream_counter<'a, C: EpochClock>(
    manager: &mut CountersManager<'a, C>,
    name: &str,
    type_id: i32,
    client_id: i64,
    registration_id: i64,
    session_id: i32,
    stream_id: i32,
    channel: &str,
    join_position: Option<i64>,
) -> Result<AtomicCounter<'a>, CountersError> {
    let channel_ascii = ascii_truncated(channel, MAX_CHANNEL_LENGTH);
    let mut key = Vec::with_capacity(CHANNEL_OFFSET + 4 + channel_ascii.len());
    key.extend_from_slice(&registration_id.to_le_bytes());
    key.extend_from_slice(&session_id.to_le_bytes());
    key.extend_from_slice(&stream_id.to_le_bytes());
    key.extend_from_slice(&(channel_ascii.len() as i32).to_le_bytes());
    key.extend_from_slice(channel_ascii.as_bytes());

    let mut label = format!("{name}: {registration_id} {session_id} {stream_id} ");
    let remaining = MAX_LABEL_LENGTH.saturating_sub(label.len());
    label.push_str(&ascii_truncated(channel, remaining));
    if let Some(position) = join_position {
        if label.len() < MAX_LABEL_LENGTH - 20 {
            label.push_str(&format!(" @{position}"));
        }
    }

    let id = manager.allocate_with_key(type_id, &key, &label)?;
    manager.set_counter_registration_id(id, registration_id)?;
    manager.set_counter_owner_id(id, client_id)?;
    AtomicCounter::new(manager.reader().values_buffer(), id)
}

/// Publisher limit counter.
pub fn allocate_publisher_limit<'a, C: EpochClock>(
    manager: &mut CountersManager<'a, C>,
    client_id: i64,
    registration_id: i64,
    session_id: i32,
    stream_id: i32,
    channel: &str,
) -> Result<AtomicCounter<'a>, CountersError> {
    allocate_stream_counter(
        manager,
        PUBLISHER_LIMIT_NAME,
        DRIVER_PUBLISHER_LIMIT_TYPE_ID,
        client_id,
        registration_id,
        session_id,
        stream_id,
        channel,
        None,
    )
}

/// Publisher position counter.
pub fn allocate_publisher_position<'a, C: EpochClock>(
    manager: &mut CountersManager<'a, C>,
    client_id: i64,
    registration_id: i64,
    session_id: i32,
    stream_id: i32,
    channel: &str,
    is_exclusive: bool,
) -> Result<AtomicCounter<'a>, CountersError> {
    allocate_stream_counter(
        manager,
        if is_exclusive {
            PUBLISHER_POS_EXCLUSIVE_NAME
        } else {
            PUBLISHER_POS_CONCURRENT_NAME
        },
        DRIVER_PUBLISHER_POS_TYPE_ID,
        client_id,
        registration_id,
        session_id,
        stream_id,
        channel,
        None,
    )
}

/// Subscriber position counter, labelled with the join position.
#[allow(clippy::too_many_arguments)]
pub fn allocate_subscriber_position<'a, C: EpochClock>(
    manager: &mut CountersManager<'a, C>,
    client_id: i64,
    registration_id: i64,
    session_id: i32,
    stream_id: i32,
    channel: &str,
    join_position: i64,
) -> Result<AtomicCounter<'a>, CountersError> {
    allocate_stream_counter(
        manager,
        SUBSCRIBER_POSITION_NAME,
        DRIVER_SUBSCRIBER_POSITION_TYPE_ID,
        client_id,
        registration_id,
        session_id,
        stream_id,
        channel,
        Some(join_position),
    )
}

/// Client heartbeat counter (`ClientHeartbeatTimestamp`): key = client id, label
/// `client-heartbeat: id=<clientId>`.
pub fn allocate_client_heartbeat<'a, C: EpochClock>(
    manager: &mut CountersManager<'a, C>,
    client_id: i64,
) -> Result<AtomicCounter<'a>, CountersError> {
    let id = manager.allocate_with_key(
        DRIVER_HEARTBEAT_TYPE_ID,
        &client_id.to_le_bytes(),
        &format!("{CLIENT_HEARTBEAT_NAME}: id={client_id}"),
    )?;
    manager.set_counter_registration_id(id, client_id)?;
    manager.set_counter_owner_id(id, client_id)?;
    AtomicCounter::new(manager.reader().values_buffer(), id)
}
