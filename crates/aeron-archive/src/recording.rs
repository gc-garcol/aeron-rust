//! Recording subscriptions and sessions (`ArchiveConductor.startRecording`,
//! `RecordingSession` at 1.53.0), Req 17.1-17.7.

use std::sync::Arc;

use aeron_agrona::AtomicCounter;
use aeron_client::{Aeron, ClientImage, Subscription};
use aeron_protocol::counter_types::ARCHIVE_RECORDING_POSITION_TYPE_ID;
use aeron_protocol::ChannelUri;

use crate::segment::RecordingWriter;

/// Name of the recording position counter.
pub const RECORDING_POSITION_NAME: &str = "rec-pos";

/// Channel parameters kept in a recording's stripped channel, in
/// `ArchiveConductor.strippedChannelBuilder` order.
const STRIPPED_PARAMS: &[&str] = &[
    "endpoint",
    "interface",
    "control",
    "control-mode",
    "tags",
    "rejoin",
    "group",
    "tether",
    "fc",
    "gtag",
    "cc",
    "so-rcvbuf",
    "so-sndbuf",
    "rcv-wnd",
    "channel-snd-ts-offset",
    "channel-rcv-ts-offset",
    "media-rcv-ts-offset",
    "session-id",
    "alias",
    "response-correlation-id",
    "response-endpoint",
    "ttl",
    "stream-id",
];

/// Strips a channel to the parameters that identify the stream (`strippedChannelBuilder`).
pub fn strip_channel(uri: &ChannelUri) -> String {
    let mut out = String::from("aeron:");
    out.push_str(uri.media.as_str());
    let mut first = true;
    for key in STRIPPED_PARAMS {
        if let Some(value) = uri.get(key) {
            out.push(if first { '?' } else { '|' });
            first = false;
            out.push_str(key);
            out.push('=');
            out.push_str(value);
        }
    }
    out
}

/// Recording position counter key and label (`RecordingPos.allocate`): key = recording id,
/// session id, source identity length + bytes, archive id.
pub fn recording_position_key_and_label(
    archive_id: i64,
    recording_id: i64,
    session_id: i32,
    stream_id: i32,
    stripped_channel: &str,
    source_identity: &str,
) -> (Vec<u8>, String) {
    let max_source = aeron_agrona::counters::MAX_KEY_LENGTH - 16 - 8;
    let source: Vec<u8> = source_identity.bytes().take(max_source).collect();
    let mut key = Vec::with_capacity(24 + source.len());
    key.extend_from_slice(&recording_id.to_le_bytes());
    key.extend_from_slice(&session_id.to_le_bytes());
    key.extend_from_slice(&(source.len() as i32).to_le_bytes());
    key.extend_from_slice(&source);
    key.extend_from_slice(&archive_id.to_le_bytes());
    let suffix = format!(" - archiveId={archive_id}");
    let mut label = format!("{RECORDING_POSITION_NAME}: {recording_id} {session_id} {stream_id} ");
    let room = aeron_agrona::counters::MAX_LABEL_LENGTH.saturating_sub(label.len() + suffix.len());
    label.extend(stripped_channel.chars().take(room));
    label.push_str(&suffix);
    (key, label)
}

/// What a recording subscription records into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingTarget {
    /// Every new image becomes a new recording.
    New,
    /// The first matching image extends this stopped recording.
    Extend(i64),
}

/// A subscription started by StartRecording/ExtendRecording.
pub struct RecordingSubscription {
    pub subscription_id: i64,
    pub subscription: Subscription,
    pub stream_id: i32,
    pub stripped_channel: String,
    pub original_channel: String,
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub auto_stop: bool,
    pub target: RecordingTarget,
    /// Correlation ids of images already handled.
    pub seen_images: Vec<i64>,
}

impl std::fmt::Debug for RecordingSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingSubscription")
            .field("subscription_id", &self.subscription_id)
            .field("stream_id", &self.stream_id)
            .field("stripped_channel", &self.stripped_channel)
            .finish_non_exhaustive()
    }
}

/// An image being recorded.
pub struct RecordingSession {
    pub recording_id: i64,
    pub subscription_id: i64,
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub image: Arc<ClientImage>,
    pub writer: RecordingWriter,
    pub position: AtomicCounter<'static>,
    pub position_registration_id: i64,
    pub auto_stop: bool,
    pub stopped: bool,
    pub error: Option<String>,
}

impl std::fmt::Debug for RecordingSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingSession")
            .field("recording_id", &self.recording_id)
            .field("subscription_id", &self.subscription_id)
            .field("position", &self.writer.position())
            .finish_non_exhaustive()
    }
}

impl RecordingSession {
    /// Records available blocks (`RecordingSession.doWork`). Returns bytes recorded.
    pub fn record(&mut self, file_io_max_length: usize) -> usize {
        if self.stopped {
            return 0;
        }
        let writer = &mut self.writer;
        let mut error = None;
        let bytes = self.image.block_poll(
            |block, _, _| {
                if let Err(e) = writer.on_block(block) {
                    error = Some(e.to_string());
                }
            },
            file_io_max_length,
        );
        if let Some(e) = error {
            self.error = Some(e);
            self.stopped = true;
        }
        if bytes > 0 {
            self.position.set_ordered(self.writer.position());
        }
        bytes
    }

    /// `true` when the image is gone or fully consumed at end of stream.
    pub fn is_image_done(&self) -> bool {
        self.image.is_closed() || self.image.is_end_of_stream()
    }

    /// Recorded position.
    pub fn recorded_position(&self) -> i64 {
        self.writer.position()
    }
}

/// Allocates a recording position counter and returns it with its registration id.
pub fn allocate_position_counter(
    aeron: &Aeron,
    archive_id: i64,
    recording_id: i64,
    session_id: i32,
    stream_id: i32,
    stripped_channel: &str,
    source_identity: &str,
) -> Result<(AtomicCounter<'static>, i64), aeron_client::AeronError> {
    let (key, label) = recording_position_key_and_label(
        archive_id,
        recording_id,
        session_id,
        stream_id,
        stripped_channel,
        source_identity,
    );
    let (registration_id, counter_id) =
        aeron.add_counter(ARCHIVE_RECORDING_POSITION_TYPE_ID, &key, &label)?;
    let counter = AtomicCounter::new(aeron.counters_reader().values_buffer(), counter_id)
        .map_err(|e| aeron_client::AeronError::Conductor(e.to_string()))?;
    Ok((counter, registration_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_transport_details_and_keeps_identity() {
        let uri = ChannelUri::parse(
            "aeron:udp?term-length=64k|endpoint=localhost:40123|mtu=1408|session-id=7|alias=x|linger=0",
        )
        .unwrap();
        assert_eq!(
            strip_channel(&uri),
            "aeron:udp?endpoint=localhost:40123|session-id=7|alias=x"
        );
        assert_eq!(
            strip_channel(&ChannelUri::parse("aeron:ipc?term-length=64k").unwrap()),
            "aeron:ipc"
        );
    }

    #[test]
    fn position_counter_key_layout() {
        let (key, label) =
            recording_position_key_and_label(9, 3, -5, 1001, "aeron:ipc", "aeron:ipc");
        assert_eq!(i64::from_le_bytes(key[0..8].try_into().unwrap()), 3);
        assert_eq!(i32::from_le_bytes(key[8..12].try_into().unwrap()), -5);
        assert_eq!(i32::from_le_bytes(key[12..16].try_into().unwrap()), 9);
        assert_eq!(&key[16..25], b"aeron:ipc");
        assert_eq!(i64::from_le_bytes(key[25..33].try_into().unwrap()), 9);
        assert_eq!(label, "rec-pos: 3 -5 1001 aeron:ipc - archiveId=9");
    }
}
