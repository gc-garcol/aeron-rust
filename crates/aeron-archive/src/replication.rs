//! Replication sessions (`io.aeron.archive.ReplicationSession` at 1.53.0), Req 21.
//!
//! A replication connects to the source archive with its own non-blocking control session,
//! fetches the source descriptor, extends (or creates) the destination recording from a
//! subscription on the replication channel, asks the source to replay into it and, with a
//! live destination, merges onto the live stream once the replay has caught up. The state
//! machine is driven by the archive conductor (`ArchiveConductor::do_replications`).

use std::collections::VecDeque;
use std::sync::Arc;

use aeron_client::{
    Aeron, ClientImage, ExclusivePublication, FragmentAssembler, Header, Subscription,
};
use aeron_sbe::archive::Message;

use crate::catalog::RecordingDescriptorEntry;

/// Retries of the live-join recording position query (`RETRY_ATTEMPTS`).
pub const RETRY_ATTEMPTS: u32 = 3;
/// `ReplayMerge.LIVE_ADD_MAX_WINDOW`.
pub const LIVE_ADD_MAX_WINDOW: i64 = 32 * 1024 * 1024;

/// Replication states (`ReplicationSession.State`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Connect,
    AwaitConnectResponse,
    ReplicateDescriptor,
    SrcRecordingPosition,
    Extend,
    Replay,
    AwaitImage,
    Replicate,
    Catchup,
    AttemptLiveJoin,
    Done,
}

/// The replication's control session with the source archive.
pub struct SourceArchive {
    pub request: ExclusivePublication,
    pub response: Subscription,
    /// The response channel announced to the source (wildcard port resolved).
    pub response_channel: Option<String>,
    pub control_session_id: i64,
    pending: VecDeque<Message>,
}

impl std::fmt::Debug for SourceArchive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceArchive")
            .field("control_session_id", &self.control_session_id)
            .finish_non_exhaustive()
    }
}

impl SourceArchive {
    pub fn new(request: ExclusivePublication, response: Subscription) -> Self {
        Self {
            request,
            response,
            response_channel: None,
            control_session_id: -1,
            pending: VecDeque::new(),
        }
    }

    /// One offer attempt; `false` when back pressured or not connected.
    pub fn offer(&mut self, message: &Message) -> bool {
        let mut bytes = Vec::new();
        message.encode(&mut bytes).is_ok()
            && matches!(self.request.offer(&bytes), Ok(r) if r.is_success())
    }

    /// Polls responses into the pending queue; returns fragments read.
    pub fn poll(&mut self) -> usize {
        let mut got = Vec::new();
        let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
            if let Ok(m) = Message::decode(b) {
                got.push(m);
            }
        });
        let fragments = self.response.poll(|b, h| assembler.on_fragment(b, h), 10);
        drop(assembler);
        for m in got {
            if !matches!(m, Message::Ping(_) | Message::RecordingSignalEvent(_)) {
                self.pending.push_back(m);
            }
        }
        while self.pending.len() > 1024 {
            self.pending.pop_front();
        }
        fragments
    }

    /// Takes the first pending message matching `pred`.
    pub fn take(&mut self, mut pred: impl FnMut(&Message) -> bool) -> Option<Message> {
        let index = self.pending.iter().position(&mut pred)?;
        self.pending.remove(index)
    }

    pub fn close(&mut self) {
        if self.control_session_id != -1 {
            let _ = self.offer(&Message::CloseSessionRequest(
                aeron_sbe::archive::CloseSessionRequest {
                    control_session_id: self.control_session_id,
                },
            ));
        }
        self.request.close();
        self.response.close();
    }
}

/// Parameters of a replication request after validation by the conductor.
#[derive(Debug, Clone)]
pub struct ReplicationRequest {
    pub replication_id: i64,
    pub control_session_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
    pub stop_position: i64,
    pub src_control_stream_id: i32,
    pub src_control_channel: String,
    pub live_destination: Option<String>,
    pub replication_channel: String,
    pub response_channel: String,
    pub response_stream_id: i32,
    pub file_io_max_length: i32,
    pub replication_session_id: i32,
    pub encoded_credentials: Vec<u8>,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    /// The destination recording when replicating into an existing one.
    pub dst_descriptor: Option<RecordingDescriptorEntry>,
}

/// One replication.
pub struct ReplicationSession {
    pub req: ReplicationRequest,
    pub state: State,
    pub src: Option<SourceArchive>,
    pub active_correlation_id: i64,
    pub deadline_ms: i64,
    pub dst_recording_id: i64,
    pub src_stop_position: i64,
    pub src_recording_position: i64,
    pub replay_position: i64,
    pub replay_stream_id: i32,
    pub replay_session_id: i32,
    pub src_replay_session_id: i64,
    pub recording_subscription_id: Option<i64>,
    pub replay_destination: Option<String>,
    pub image: Option<Arc<ClientImage>>,
    pub is_live_added: bool,
    pub retry_attempts: u32,
    pub merged: bool,
    pub aborted: bool,
    /// Error to report: `(error code, message)`.
    pub error: Option<(i64, String)>,
}

impl std::fmt::Debug for ReplicationSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicationSession")
            .field("replication_id", &self.req.replication_id)
            .field("state", &self.state)
            .field("dst_recording_id", &self.dst_recording_id)
            .finish_non_exhaustive()
    }
}

impl ReplicationSession {
    pub fn new(req: ReplicationRequest, now_ms: i64, action_timeout_ms: i64) -> Self {
        Self {
            dst_recording_id: req.dst_recording_id,
            req,
            state: State::Connect,
            src: None,
            active_correlation_id: -1,
            deadline_ms: now_ms + action_timeout_ms,
            src_stop_position: -1,
            src_recording_position: -1,
            replay_position: -1,
            replay_stream_id: 0,
            replay_session_id: 0,
            src_replay_session_id: -1,
            recording_subscription_id: None,
            replay_destination: None,
            image: None,
            is_live_added: false,
            retry_attempts: RETRY_ATTEMPTS,
            merged: false,
            aborted: false,
            error: None,
        }
    }

    pub fn is_done(&self) -> bool {
        self.state == State::Done
    }

    /// `true` for a tagged or live (MDS) replication.
    pub fn is_multi_destination(&self) -> bool {
        self.req.live_destination.is_some()
            || self.req.channel_tag_id != -1
            || self.req.subscription_tag_id != -1
    }

    /// Starts a new action with a fresh deadline.
    pub fn track_action(&mut self, correlation_id: i64, now_ms: i64, timeout_ms: i64) {
        self.active_correlation_id = correlation_id;
        self.deadline_ms = now_ms + timeout_ms;
    }

    pub fn should_add_live_destination(&self, position: i64) -> bool {
        let term_quarter = self
            .image
            .as_ref()
            .map(|i| (i.term_buffer_length() >> 2) as i64)
            .unwrap_or(0);
        !self.is_live_added
            && self.src_recording_position - position <= term_quarter.min(LIVE_ADD_MAX_WINDOW)
    }

    pub fn should_stop_replay(&self, position: i64) -> bool {
        self.is_live_added
            && self.src_recording_position - position <= 0
            && self
                .image
                .as_ref()
                .is_some_and(|i| i.active_transport_count() >= 2)
    }
}

/// Opens the source archive control session's publication and response subscription; the
/// response channel's wildcard port is resolved once the subscription is bound.
pub fn open_source_archive(
    aeron: &Aeron,
    req: &ReplicationRequest,
) -> Result<SourceArchive, String> {
    let response = aeron
        .add_subscription(&req.response_channel, req.response_stream_id)
        .map_err(|e| format!("replication response subscription: {e}"))?;
    let request = aeron
        .add_exclusive_publication(&req.src_control_channel, req.src_control_stream_id)
        .map_err(|e| format!("replication control publication: {e}"))?;
    Ok(SourceArchive::new(request, response))
}

/// `channel` with its endpoint's wildcard port replaced by the port of `resolved`
/// (`ChannelUri.replaceEndpointWildcardPort`).
pub fn replace_endpoint_wildcard_port(channel: &str, resolved: &str) -> Result<String, String> {
    use aeron_protocol::uri::param;
    let mut uri = aeron_protocol::ChannelUri::parse(channel).map_err(|e| e.to_string())?;
    if let Some(endpoint) = uri.get(param::ENDPOINT).map(str::to_string) {
        if endpoint.ends_with(":0") {
            let port = resolved
                .rsplit(':')
                .next()
                .ok_or_else(|| format!("invalid resolved endpoint {resolved}"))?;
            let host = &endpoint[..endpoint.len() - 2];
            uri.put(param::ENDPOINT, format!("{host}:{port}"));
        }
    }
    Ok(uri.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_only_wildcard_ports() {
        assert_eq!(
            replace_endpoint_wildcard_port("aeron:udp?endpoint=localhost:0", "127.0.0.1:40123")
                .unwrap(),
            "aeron:udp?endpoint=localhost:40123"
        );
        assert_eq!(
            replace_endpoint_wildcard_port("aeron:udp?endpoint=localhost:20", "127.0.0.1:40123")
                .unwrap(),
            "aeron:udp?endpoint=localhost:20"
        );
    }
}
