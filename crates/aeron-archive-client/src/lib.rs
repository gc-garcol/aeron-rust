//! Aeron Archive client (`io.aeron.archive.client.AeronArchive` at 1.53.0): a synchronous
//! client for the archive control protocol (Req 20.2-20.4).
//!
//! Every operation sends one SBE request on the control request publication and polls the
//! control response subscription until the matching `ControlResponse` arrives or the message
//! timeout elapses. Recording signals received meanwhile are queued and delivered through
//! [`AeronArchive::poll_for_recording_signals`].

use std::collections::VecDeque;
use std::thread;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, ExclusivePublication, FragmentAssembler, Header, Subscription};
use aeron_sbe::archive::{
    ArchiveIdRequest, AttachSegmentsRequest, AuthConnectRequest, BooleanType, BoundedReplayRequest,
    ChallengeResponse, CloseSessionRequest, ControlResponse, ControlResponseCode,
    DeleteDetachedSegmentsRequest, DetachSegmentsRequest, ExtendRecordingRequest2,
    FindLastMatchingRecordingRequest, KeepAliveRequest, ListRecordingRequest,
    ListRecordingSubscriptionsRequest, ListRecordingsForUriRequest, ListRecordingsRequest,
    MaxRecordedPositionRequest, Message, MigrateSegmentsRequest, PurgeRecordingRequest,
    PurgeSegmentsRequest, RecordingDescriptor, RecordingPositionRequest, RecordingSignalEvent,
    RecordingSubscriptionDescriptor, ReplayRequest, ReplicateRequest2, StartPositionRequest,
    StartRecordingRequest2, StopAllReplaysRequest, StopPositionRequest,
    StopRecordingByIdentityRequest, StopRecordingRequest, StopRecordingSubscriptionRequest,
    StopReplayRequest, StopReplicationRequest, TruncateRecordingRequest,
};

pub use aeron_sbe::archive::{RecordingSignal, SourceLocation};

/// `Aeron.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;
/// `AeronArchive.NULL_POSITION`.
pub const NULL_POSITION: i64 = -1;
/// `AeronArchive.NULL_LENGTH`.
pub const NULL_LENGTH: i64 = -1;
/// Replay the whole recording and keep following it while it is recorded.
pub const REPLAY_ALL_AND_FOLLOW: i64 = NULL_LENGTH;
/// Replay up to the position available when the replay starts.
pub const REPLAY_ALL_AND_STOP: i64 = -2;

/// Protocol version 1.12.0 (`AeronArchive.Configuration.PROTOCOL_SEMANTIC_VERSION`).
pub const PROTOCOL_SEMANTIC_VERSION: i32 = (1 << 16) | (12 << 8);

/// `ArchiveException` error codes carried as the relevant id of an ERROR response.
pub mod error_code {
    pub const GENERIC: i64 = 0;
    pub const ACTIVE_LISTING: i64 = 1;
    pub const ACTIVE_RECORDING: i64 = 2;
    pub const ACTIVE_SUBSCRIPTION: i64 = 3;
    pub const UNKNOWN_SUBSCRIPTION: i64 = 4;
    pub const UNKNOWN_RECORDING: i64 = 5;
    pub const UNKNOWN_REPLAY: i64 = 6;
    pub const MAX_REPLAYS: i64 = 7;
    pub const MAX_RECORDINGS: i64 = 8;
    pub const INVALID_EXTENSION: i64 = 9;
    pub const AUTHENTICATION_REJECTED: i64 = 10;
    pub const STORAGE_SPACE: i64 = 11;
    pub const UNKNOWN_REPLICATION: i64 = 12;
    pub const UNAUTHORISED_ACTION: i64 = 13;
    pub const REPLICATION_CONNECTION_FAILURE: i64 = 14;
    pub const EMPTY_RECORDING: i64 = 15;
    pub const INVALID_POSITION: i64 = 16;
}

/// Errors of archive client operations.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveClientError {
    #[error(transparent)]
    Aeron(#[from] aeron_client::AeronError),
    /// No response within the message timeout (Req 20.3).
    #[error("{0}")]
    Timeout(String),
    /// The archive answered ERROR; `code` is the `ArchiveException` error code.
    #[error("response for correlationId={correlation_id}, errorCode={code}, error: {message}")]
    Response {
        code: i64,
        correlation_id: i64,
        message: String,
    },
    /// The archive rejected the credentials.
    #[error("authentication rejected: {0}")]
    AuthenticationRejected(String),
    #[error("archive client is closed")]
    Closed,
    #[error("protocol error: {0}")]
    Protocol(String),
}

pub type Result<T> = std::result::Result<T, ArchiveClientError>;

/// Supplies credentials for the connect request and answers challenges.
pub trait CredentialsSupplier: Send {
    /// Credentials sent with the AuthConnectRequest.
    fn encoded_credentials(&mut self) -> Vec<u8> {
        Vec::new()
    }
    /// Answer to an authenticator challenge.
    fn on_challenge(&mut self, _encoded_challenge: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

/// No credentials (`NullCredentialsSupplier`).
#[derive(Debug, Default)]
pub struct NullCredentialsSupplier;
impl CredentialsSupplier for NullCredentialsSupplier {}

/// Client configuration (`AeronArchive.Context`).
pub struct ArchiveClientContext {
    pub control_request_channel: String,
    pub control_request_stream_id: i32,
    pub control_response_channel: String,
    pub control_response_stream_id: i32,
    /// Message timeout (default 10 s, Req 20.2).
    pub message_timeout: Duration,
    pub client_info: String,
    pub credentials_supplier: Box<dyn CredentialsSupplier>,
}

impl std::fmt::Debug for ArchiveClientContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchiveClientContext")
            .field("control_request_channel", &self.control_request_channel)
            .field("control_request_stream_id", &self.control_request_stream_id)
            .field("control_response_channel", &self.control_response_channel)
            .field(
                "control_response_stream_id",
                &self.control_response_stream_id,
            )
            .field("message_timeout", &self.message_timeout)
            .finish_non_exhaustive()
    }
}

impl Default for ArchiveClientContext {
    /// Local (IPC) control channels, as upstream's local defaults.
    fn default() -> Self {
        Self {
            control_request_channel: "aeron:ipc?term-length=64k".into(),
            control_request_stream_id: 10,
            control_response_channel: "aeron:ipc?term-length=64k".into(),
            control_response_stream_id: 20,
            message_timeout: Duration::from_secs(10),
            client_info: String::new(),
            credentials_supplier: Box::new(NullCredentialsSupplier),
        }
    }
}

/// Parameters of a replay (`ReplayParams`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayParams {
    /// Start position, or [`NULL_POSITION`] for the recording start.
    pub position: i64,
    /// Length, [`REPLAY_ALL_AND_FOLLOW`] or [`REPLAY_ALL_AND_STOP`].
    pub length: i64,
    /// Counter bounding the replay (BoundedReplay), if any.
    pub bounding_limit_counter_id: Option<i32>,
    /// Maximum file read length, or -1 for the archive default.
    pub file_io_max_length: i32,
}

impl Default for ReplayParams {
    fn default() -> Self {
        Self {
            position: NULL_POSITION,
            length: REPLAY_ALL_AND_FOLLOW,
            bounding_limit_counter_id: None,
            file_io_max_length: -1,
        }
    }
}

/// Parameters of a replication (`ReplicationParams`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationParams {
    pub dst_recording_id: i64,
    pub stop_position: i64,
    pub live_destination: String,
    pub replication_channel: String,
    pub src_response_channel: String,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    pub file_io_max_length: i32,
    pub replication_session_id: i32,
    pub encoded_credentials: Vec<u8>,
}

impl Default for ReplicationParams {
    fn default() -> Self {
        Self {
            dst_recording_id: NULL_VALUE,
            stop_position: NULL_POSITION,
            live_destination: String::new(),
            replication_channel: String::new(),
            src_response_channel: String::new(),
            channel_tag_id: NULL_VALUE,
            subscription_tag_id: NULL_VALUE,
            file_io_max_length: -1,
            replication_session_id: -1,
            encoded_credentials: Vec::new(),
        }
    }
}

/// A connected archive client.
pub struct AeronArchive<'a> {
    aeron: &'a Aeron,
    request: ExclusivePublication,
    response: Subscription,
    control_session_id: i64,
    archive_id: i64,
    message_timeout: Duration,
    pending: VecDeque<Message>,
    signals: VecDeque<RecordingSignalEvent>,
    closed: bool,
}

impl std::fmt::Debug for AeronArchive<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronArchive")
            .field("control_session_id", &self.control_session_id)
            .field("archive_id", &self.archive_id)
            .finish_non_exhaustive()
    }
}

impl<'a> AeronArchive<'a> {
    /// Connects: sends an AuthConnectRequest with the response channel and protocol version,
    /// answers challenges, and waits for a ControlResponse OK carrying the control session id
    /// within the message timeout (Req 20.2, 20.3).
    pub fn connect(aeron: &'a Aeron, mut ctx: ArchiveClientContext) -> Result<Self> {
        let deadline = Instant::now() + ctx.message_timeout;
        let response = aeron.add_subscription(
            &ctx.control_response_channel,
            ctx.control_response_stream_id,
        )?;
        let request = aeron.add_exclusive_publication(
            &ctx.control_request_channel,
            ctx.control_request_stream_id,
        )?;
        let mut archive = Self {
            aeron,
            request,
            response,
            control_session_id: NULL_VALUE,
            archive_id: NULL_VALUE,
            message_timeout: ctx.message_timeout,
            pending: VecDeque::new(),
            signals: VecDeque::new(),
            closed: false,
        };
        while !archive.request.is_connected() {
            if Instant::now() >= deadline {
                return Err(ArchiveClientError::Timeout(format!(
                    "archive connect timeout: request publication not connected, channel={} streamId={}",
                    ctx.control_request_channel, ctx.control_request_stream_id
                )));
            }
            thread::sleep(Duration::from_millis(1));
        }
        // A wildcard response port (`endpoint=host:0`) is announced with the bound port.
        let response_channel = match wildcard_endpoint_host(&ctx.control_response_channel) {
            Some(host) => loop {
                if let Some(resolved) = archive.response.resolved_endpoint() {
                    let port = resolved.rsplit(':').next().unwrap_or("0").to_string();
                    break ctx.control_response_channel.replacen(
                        &format!("endpoint={host}:0"),
                        &format!("endpoint={host}:{port}"),
                        1,
                    );
                }
                if Instant::now() >= deadline {
                    return Err(ArchiveClientError::Timeout(format!(
                        "archive connect timeout: response channel not bound: {}",
                        ctx.control_response_channel
                    )));
                }
                thread::sleep(Duration::from_millis(1));
            },
            None => ctx.control_response_channel.clone(),
        };
        let correlation_id = aeron.next_correlation_id();
        archive.offer(
            &Message::AuthConnectRequest(AuthConnectRequest {
                correlation_id,
                response_stream_id: ctx.control_response_stream_id,
                version: PROTOCOL_SEMANTIC_VERSION,
                response_channel,
                encoded_credentials: ctx.credentials_supplier.encoded_credentials(),
                client_info: ctx.client_info.clone(),
            }),
            deadline,
        )?;
        loop {
            let message = archive.next_message(deadline, |m| match m {
                Message::ControlResponse(r) => r.correlation_id == correlation_id,
                Message::Challenge(c) => c.correlation_id == correlation_id,
                _ => false,
            })?;
            match message {
                Message::Challenge(c) => {
                    archive.control_session_id = c.control_session_id;
                    let credentials = ctx.credentials_supplier.on_challenge(&c.encoded_challenge);
                    archive.offer(
                        &Message::ChallengeResponse(ChallengeResponse {
                            control_session_id: c.control_session_id,
                            correlation_id,
                            encoded_credentials: credentials,
                        }),
                        deadline,
                    )?;
                }
                Message::ControlResponse(r) => match r.code {
                    ControlResponseCode::Ok => {
                        archive.control_session_id = r.control_session_id;
                        break;
                    }
                    _ if r.relevant_id == error_code::AUTHENTICATION_REJECTED => {
                        return Err(ArchiveClientError::AuthenticationRejected(r.error_message))
                    }
                    _ => return Err(response_error(&r)),
                },
                _ => unreachable!("filtered by the predicate"),
            }
        }
        archive.archive_id = archive.call_with(|s, c| {
            Message::ArchiveIdRequest(ArchiveIdRequest {
                control_session_id: s,
                correlation_id: c,
            })
        })?;
        Ok(archive)
    }

    /// Control session id assigned by the archive.
    pub fn control_session_id(&self) -> i64 {
        self.control_session_id
    }

    /// Id of the connected archive.
    pub fn archive_id(&self) -> i64 {
        self.archive_id
    }

    /// The Aeron client used by this archive client.
    pub fn aeron(&self) -> &'a Aeron {
        self.aeron
    }

    /// Control response subscription (for diagnostics).
    pub fn control_response_subscription(&self) -> &Subscription {
        &self.response
    }

    // --- recording -----------------------------------------------------------------------

    /// Starts recording `channel`/`stream_id`; returns the recording subscription id.
    pub fn start_recording(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
    ) -> Result<i64> {
        self.call_with(|s, c| {
            Message::StartRecordingRequest2(StartRecordingRequest2 {
                control_session_id: s,
                correlation_id: c,
                stream_id,
                source_location,
                auto_stop: boolean(auto_stop),
                channel: channel.into(),
            })
        })
    }

    /// Extends a stopped recording with a new matching image; returns the subscription id.
    pub fn extend_recording(
        &mut self,
        recording_id: i64,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
    ) -> Result<i64> {
        self.call_with(|s, c| {
            Message::ExtendRecordingRequest2(ExtendRecordingRequest2 {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                stream_id,
                source_location,
                auto_stop: boolean(auto_stop),
                channel: channel.into(),
            })
        })
    }

    /// Stops the recording subscription for `channel`/`stream_id`.
    pub fn stop_recording(&mut self, channel: &str, stream_id: i32) -> Result<()> {
        self.call_with(|s, c| {
            Message::StopRecordingRequest(StopRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                stream_id,
                channel: channel.into(),
            })
        })
        .map(|_| ())
    }

    /// Stops a recording subscription by id.
    pub fn stop_recording_subscription(&mut self, subscription_id: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::StopRecordingSubscriptionRequest(StopRecordingSubscriptionRequest {
                control_session_id: s,
                correlation_id: c,
                subscription_id,
            })
        })
        .map(|_| ())
    }

    /// Stops the active recording `recording_id`; `true` if one was stopped.
    pub fn try_stop_recording_by_identity(&mut self, recording_id: i64) -> Result<bool> {
        self.call_with(|s, c| {
            Message::StopRecordingByIdentityRequest(StopRecordingByIdentityRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
        .map(|v| v != 0)
    }

    // --- replay --------------------------------------------------------------------------

    /// Starts a replay of `recording_id` to `channel`/`stream_id`; returns the replay session
    /// id, whose low 32 bits are the replay image's session id.
    pub fn start_replay(
        &mut self,
        recording_id: i64,
        channel: &str,
        stream_id: i32,
        params: ReplayParams,
    ) -> Result<i64> {
        self.call_with(|s, c| match params.bounding_limit_counter_id {
            Some(limit_counter_id) => Message::BoundedReplayRequest(BoundedReplayRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                position: params.position,
                length: params.length,
                limit_counter_id,
                replay_stream_id: stream_id,
                file_io_max_length: params.file_io_max_length,
                replay_token: NULL_VALUE,
                replay_channel: channel.into(),
            }),
            None => Message::ReplayRequest(ReplayRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                position: params.position,
                length: params.length,
                replay_stream_id: stream_id,
                file_io_max_length: params.file_io_max_length,
                replay_token: NULL_VALUE,
                replay_channel: channel.into(),
            }),
        })
    }

    /// Starts a replay and subscribes to it; returns the subscription once the replay image
    /// is available (`AeronArchive.replay`).
    pub fn replay(
        &mut self,
        recording_id: i64,
        channel: &str,
        stream_id: i32,
        params: ReplayParams,
    ) -> Result<Subscription> {
        let subscription = self.aeron.add_subscription(channel, stream_id)?;
        let replay_session_id = self.start_replay(recording_id, channel, stream_id, params)?;
        let deadline = Instant::now() + self.message_timeout;
        while subscription
            .image_by_session_id(replay_session_id as i32)
            .is_none()
        {
            if Instant::now() >= deadline {
                return Err(ArchiveClientError::Timeout(format!(
                    "replay image not available for replaySessionId={replay_session_id}"
                )));
            }
            self.poll_responses();
            thread::sleep(Duration::from_millis(1));
        }
        Ok(subscription)
    }

    /// Asks to stop a replay session without waiting for the answer.
    pub fn request_stop_replay(&mut self, replay_session_id: i64) -> Result<()> {
        self.ensure_open()?;
        let mut bytes = Vec::new();
        Message::StopReplayRequest(StopReplayRequest {
            control_session_id: self.control_session_id,
            correlation_id: self.aeron.next_correlation_id(),
            replay_session_id,
        })
        .encode(&mut bytes)
        .map_err(|e| ArchiveClientError::Protocol(e.to_string()))?;
        match self.request.offer(&bytes) {
            Ok(r) if r.is_success() => Ok(()),
            other => Err(ArchiveClientError::Protocol(format!(
                "stop replay not sent: {other:?}"
            ))),
        }
    }

    /// Stops a replay session.
    pub fn stop_replay(&mut self, replay_session_id: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::StopReplayRequest(StopReplayRequest {
                control_session_id: s,
                correlation_id: c,
                replay_session_id,
            })
        })
        .map(|_| ())
    }

    /// Stops all replays of `recording_id`, or all replays for [`NULL_VALUE`].
    pub fn stop_all_replays(&mut self, recording_id: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::StopAllReplaysRequest(StopAllReplaysRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
        .map(|_| ())
    }

    // --- listing and positions -----------------------------------------------------------

    /// Lists up to `record_count` recordings from `from_recording_id`; returns how many were
    /// delivered to `consumer`.
    pub fn list_recordings(
        &mut self,
        from_recording_id: i64,
        record_count: i32,
        consumer: impl FnMut(&RecordingDescriptor),
    ) -> Result<usize> {
        self.list_with(record_count, consumer, |s, c| {
            Message::ListRecordingsRequest(ListRecordingsRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id,
                record_count,
            })
        })
    }

    /// Lists recordings whose stripped channel contains `channel_fragment` on `stream_id`.
    pub fn list_recordings_for_uri(
        &mut self,
        from_recording_id: i64,
        record_count: i32,
        channel_fragment: &str,
        stream_id: i32,
        consumer: impl FnMut(&RecordingDescriptor),
    ) -> Result<usize> {
        self.list_with(record_count, consumer, |s, c| {
            Message::ListRecordingsForUriRequest(ListRecordingsForUriRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id,
                record_count,
                stream_id,
                channel: channel_fragment.into(),
            })
        })
    }

    /// Lists one recording; returns 0 if it is unknown.
    pub fn list_recording(
        &mut self,
        recording_id: i64,
        consumer: impl FnMut(&RecordingDescriptor),
    ) -> Result<usize> {
        self.list_with(1, consumer, |s, c| {
            Message::ListRecordingRequest(ListRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Lists recording subscriptions matching `channel_fragment` (and `stream_id` if
    /// `apply_stream_id`).
    pub fn list_recording_subscriptions(
        &mut self,
        pseudo_index: i32,
        subscription_count: i32,
        channel_fragment: &str,
        stream_id: i32,
        apply_stream_id: bool,
    ) -> Result<Vec<RecordingSubscriptionDescriptor>> {
        self.ensure_open()?;
        let correlation_id = self.request(|s, c| {
            Message::ListRecordingSubscriptionsRequest(ListRecordingSubscriptionsRequest {
                control_session_id: s,
                correlation_id: c,
                pseudo_index,
                subscription_count,
                apply_stream_id: boolean(apply_stream_id),
                stream_id,
                channel: channel_fragment.into(),
            })
        })?;
        let mut out = Vec::new();
        while out.len() < subscription_count.max(0) as usize {
            let deadline = Instant::now() + self.message_timeout;
            match self.next_message(deadline, |m| match m {
                Message::RecordingSubscriptionDescriptor(d) => d.correlation_id == correlation_id,
                Message::ControlResponse(r) => r.correlation_id == correlation_id,
                _ => false,
            })? {
                Message::RecordingSubscriptionDescriptor(d) => out.push(d),
                Message::ControlResponse(r)
                    if r.code == ControlResponseCode::SubscriptionUnknown =>
                {
                    break
                }
                Message::ControlResponse(r) if r.code == ControlResponseCode::Error => {
                    return Err(response_error(&r))
                }
                _ => break,
            }
        }
        Ok(out)
    }

    /// Position of an active recording, or [`NULL_POSITION`].
    pub fn get_recording_position(&mut self, recording_id: i64) -> Result<i64> {
        self.call_with(|s, c| {
            Message::RecordingPositionRequest(RecordingPositionRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Start position of a recording.
    pub fn get_start_position(&mut self, recording_id: i64) -> Result<i64> {
        self.call_position(recording_id, |s, c| {
            Message::StartPositionRequest(StartPositionRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Stop position of a recording ([`NULL_POSITION`] while active).
    pub fn get_stop_position(&mut self, recording_id: i64) -> Result<i64> {
        self.call_position(recording_id, |s, c| {
            Message::StopPositionRequest(StopPositionRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Recorded position of an active recording, else its stop position.
    pub fn get_max_recorded_position(&mut self, recording_id: i64) -> Result<i64> {
        self.call_position(recording_id, |s, c| {
            Message::MaxRecordedPositionRequest(MaxRecordedPositionRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Last recording at or after `min_recording_id` matching the criteria, or
    /// [`NULL_VALUE`].
    pub fn find_last_matching_recording(
        &mut self,
        min_recording_id: i64,
        channel_fragment: &str,
        stream_id: i32,
        session_id: i32,
    ) -> Result<i64> {
        self.call_with(|s, c| {
            Message::FindLastMatchingRecordingRequest(FindLastMatchingRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                min_recording_id,
                session_id,
                stream_id,
                channel: channel_fragment.into(),
            })
        })
    }

    // --- catalog and segments ------------------------------------------------------------

    /// Truncates a stopped recording to `position`.
    pub fn truncate_recording(&mut self, recording_id: i64, position: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::TruncateRecordingRequest(TruncateRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                position,
            })
        })
        .map(|_| ())
    }

    /// Deletes a stopped recording's segment files and marks it deleted.
    pub fn purge_recording(&mut self, recording_id: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::PurgeRecordingRequest(PurgeRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
        .map(|_| ())
    }

    /// Moves the start of a recording to `new_start_position` (a segment boundary).
    pub fn detach_segments(&mut self, recording_id: i64, new_start_position: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::DetachSegmentsRequest(DetachSegmentsRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                new_start_position,
            })
        })
        .map(|_| ())
    }

    /// Deletes detached segment files; returns how many were deleted.
    pub fn delete_detached_segments(&mut self, recording_id: i64) -> Result<i64> {
        self.call_with(|s, c| {
            Message::DeleteDetachedSegmentsRequest(DeleteDetachedSegmentsRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Detaches and deletes segments before `new_start_position`; returns the count.
    pub fn purge_segments(&mut self, recording_id: i64, new_start_position: i64) -> Result<i64> {
        self.call_with(|s, c| {
            Message::PurgeSegmentsRequest(PurgeSegmentsRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
                new_start_position,
            })
        })
    }

    /// Re-attaches detached segment files in front of the recording; returns the count.
    pub fn attach_segments(&mut self, recording_id: i64) -> Result<i64> {
        self.call_with(|s, c| {
            Message::AttachSegmentsRequest(AttachSegmentsRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id,
            })
        })
    }

    /// Migrates segments of `src_recording_id` to the front of `dst_recording_id`.
    pub fn migrate_segments(
        &mut self,
        src_recording_id: i64,
        dst_recording_id: i64,
    ) -> Result<i64> {
        self.call_with(|s, c| {
            Message::MigrateSegmentsRequest(MigrateSegmentsRequest {
                control_session_id: s,
                correlation_id: c,
                src_recording_id,
                dst_recording_id,
            })
        })
    }

    // --- replication ---------------------------------------------------------------------

    /// Replicates `src_recording_id` from the archive at `src_control_channel`; returns the
    /// replication id.
    pub fn replicate(
        &mut self,
        src_recording_id: i64,
        src_control_stream_id: i32,
        src_control_channel: &str,
        params: ReplicationParams,
    ) -> Result<i64> {
        self.call_with(|s, c| {
            Message::ReplicateRequest2(ReplicateRequest2 {
                control_session_id: s,
                correlation_id: c,
                src_recording_id,
                dst_recording_id: params.dst_recording_id,
                stop_position: params.stop_position,
                channel_tag_id: params.channel_tag_id,
                subscription_tag_id: params.subscription_tag_id,
                src_control_stream_id,
                file_io_max_length: params.file_io_max_length,
                replication_session_id: params.replication_session_id,
                src_control_channel: src_control_channel.into(),
                live_destination: params.live_destination,
                replication_channel: params.replication_channel,
                encoded_credentials: params.encoded_credentials,
                src_response_channel: params.src_response_channel,
            })
        })
    }

    /// Stops a replication.
    pub fn stop_replication(&mut self, replication_id: i64) -> Result<()> {
        self.call_with(|s, c| {
            Message::StopReplicationRequest(StopReplicationRequest {
                control_session_id: s,
                correlation_id: c,
                replication_id,
            })
        })
        .map(|_| ())
    }

    // --- session -------------------------------------------------------------------------

    /// Sends a keep-alive for the control session.
    pub fn keep_alive(&mut self) -> Result<()> {
        self.ensure_open()?;
        self.request(|s, c| {
            Message::KeepAliveRequest(KeepAliveRequest {
                control_session_id: s,
                correlation_id: c,
            })
        })
        .map(|_| ())
    }

    /// Polls the response channel and delivers queued recording signals; returns the number
    /// delivered.
    pub fn poll_for_recording_signals(
        &mut self,
        mut consumer: impl FnMut(&RecordingSignalEvent),
    ) -> usize {
        self.poll_responses();
        let mut n = 0;
        while let Some(signal) = self.signals.pop_front() {
            consumer(&signal);
            n += 1;
        }
        n
    }

    /// An error the archive sent for a request that is not waited for any more, such as a replay
    /// or replication that failed later, or a lost connection (`pollForErrorResponse`).
    pub fn poll_for_error_response(&mut self) -> Option<String> {
        if !self.response.is_connected() {
            return Some("not connected".into());
        }
        self.poll_responses();
        let i = self.pending.iter().position(
            |m| matches!(m, Message::ControlResponse(r) if r.code == ControlResponseCode::Error),
        )?;
        match self.pending.remove(i) {
            Some(Message::ControlResponse(r)) => Some(response_error(&r).to_string()),
            _ => None,
        }
    }

    /// Waits up to the message timeout for a signal matching `pred`.
    pub fn wait_for_signal(
        &mut self,
        mut pred: impl FnMut(&RecordingSignalEvent) -> bool,
    ) -> Result<RecordingSignalEvent> {
        let deadline = Instant::now() + self.message_timeout;
        loop {
            if let Some(i) = self.signals.iter().position(&mut pred) {
                return Ok(self.signals.remove(i).expect("index in range"));
            }
            if Instant::now() >= deadline {
                return Err(ArchiveClientError::Timeout(
                    "no matching recording signal within the message timeout".into(),
                ));
            }
            if self.poll_responses() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// Closes the control session (CloseSessionRequest) and the client's resources.
    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if self.control_session_id != NULL_VALUE {
            let mut bytes = Vec::new();
            let message = Message::CloseSessionRequest(CloseSessionRequest {
                control_session_id: self.control_session_id,
            });
            if message.encode(&mut bytes).is_ok() {
                let _ = self.request.offer(&bytes);
            }
        }
        self.request.close();
        self.response.close();
    }

    // --- internals -----------------------------------------------------------------------

    fn ensure_open(&self) -> Result<()> {
        if self.closed {
            Err(ArchiveClientError::Closed)
        } else {
            Ok(())
        }
    }

    fn offer(&mut self, message: &Message, deadline: Instant) -> Result<()> {
        let mut bytes = Vec::new();
        message
            .encode(&mut bytes)
            .map_err(|e| ArchiveClientError::Protocol(e.to_string()))?;
        loop {
            match self.request.offer(&bytes) {
                Ok(r) if r.is_success() => return Ok(()),
                Ok(aeron_client::OfferResult::Closed) => return Err(ArchiveClientError::Closed),
                Ok(_) => {}
                Err(e) => return Err(ArchiveClientError::Protocol(e.to_string())),
            }
            if Instant::now() >= deadline {
                return Err(ArchiveClientError::Timeout(
                    "failed to send request within the message timeout".into(),
                ));
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Sends a request built from the session and a fresh correlation id.
    fn request(&mut self, build: impl FnOnce(i64, i64) -> Message) -> Result<i64> {
        let correlation_id = self.aeron.next_correlation_id();
        let message = build(self.control_session_id, correlation_id);
        let deadline = Instant::now() + self.message_timeout;
        self.offer(&message, deadline)?;
        Ok(correlation_id)
    }

    /// Sends a request and waits for its OK, returning the relevant id.
    fn call_with(&mut self, build: impl FnOnce(i64, i64) -> Message) -> Result<i64> {
        self.ensure_open()?;
        let correlation_id = self.request(build)?;
        let response = self.response_for(correlation_id)?;
        match response.code {
            ControlResponseCode::Ok => Ok(response.relevant_id),
            _ => Err(response_error(&response)),
        }
    }

    /// Like [`call_with`](Self::call_with), mapping RECORDING_UNKNOWN to an error.
    fn call_position(
        &mut self,
        recording_id: i64,
        build: impl FnOnce(i64, i64) -> Message,
    ) -> Result<i64> {
        self.ensure_open()?;
        let correlation_id = self.request(build)?;
        let response = self.response_for(correlation_id)?;
        match response.code {
            ControlResponseCode::Ok => Ok(response.relevant_id),
            ControlResponseCode::RecordingUnknown => Err(ArchiveClientError::Response {
                code: error_code::UNKNOWN_RECORDING,
                correlation_id,
                message: format!("unknown recording id: {recording_id}"),
            }),
            _ => Err(response_error(&response)),
        }
    }

    fn response_for(&mut self, correlation_id: i64) -> Result<ControlResponse> {
        let deadline = Instant::now() + self.message_timeout;
        match self.next_message(
            deadline,
            |m| matches!(m, Message::ControlResponse(r) if r.correlation_id == correlation_id),
        )? {
            Message::ControlResponse(r) => Ok(r),
            _ => unreachable!("filtered by the predicate"),
        }
    }

    fn list_with(
        &mut self,
        record_count: i32,
        mut consumer: impl FnMut(&RecordingDescriptor),
        build: impl FnOnce(i64, i64) -> Message,
    ) -> Result<usize> {
        self.ensure_open()?;
        let correlation_id = self.request(build)?;
        let mut count = 0usize;
        while count < record_count.max(0) as usize {
            // The timeout restarts with every descriptor, as upstream's list poller.
            let deadline = Instant::now() + self.message_timeout;
            match self.next_message(deadline, |m| match m {
                Message::RecordingDescriptor(d) => d.correlation_id == correlation_id,
                Message::ControlResponse(r) => r.correlation_id == correlation_id,
                _ => false,
            })? {
                Message::RecordingDescriptor(d) => {
                    consumer(&d);
                    count += 1;
                }
                Message::ControlResponse(r) if r.code == ControlResponseCode::RecordingUnknown => {
                    break
                }
                Message::ControlResponse(r) if r.code == ControlResponseCode::Error => {
                    return Err(response_error(&r))
                }
                _ => break,
            }
        }
        Ok(count)
    }

    /// Polls the response subscription once, queueing messages for this session.
    fn poll_responses(&mut self) -> usize {
        let mut got = Vec::new();
        let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
            if let Ok(m) = Message::decode(b) {
                got.push(m);
            }
        });
        let fragments = self.response.poll(|b, h| assembler.on_fragment(b, h), 10);
        drop(assembler);
        let session = self.control_session_id;
        for m in got {
            match m {
                Message::Ping(_) => {}
                Message::RecordingSignalEvent(e) => {
                    if session == NULL_VALUE || e.control_session_id == session {
                        self.signals.push_back(e);
                    }
                }
                other => self.pending.push_back(other),
            }
        }
        fragments
    }

    /// Next queued or received message matching `pred`, waiting until `deadline`.
    fn next_message(
        &mut self,
        deadline: Instant,
        mut pred: impl FnMut(&Message) -> bool,
    ) -> Result<Message> {
        loop {
            if let Some(i) = self.pending.iter().position(&mut pred) {
                return Ok(self.pending.remove(i).expect("index in range"));
            }
            if Instant::now() >= deadline {
                return Err(ArchiveClientError::Timeout(format!(
                    "no response from the archive within the message timeout of {:?}",
                    self.message_timeout
                )));
            }
            if self.poll_responses() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            // Bound memory: drop stale unmatched messages beyond a generous backlog.
            while self.pending.len() > 4096 {
                self.pending.pop_front();
            }
        }
    }
}

impl Drop for AeronArchive<'_> {
    fn drop(&mut self) {
        self.close();
    }
}

/// The host of `endpoint=<host>:0` in a channel, if its port is a wildcard.
fn wildcard_endpoint_host(channel: &str) -> Option<String> {
    let params = channel.split_once('?')?.1;
    params
        .split('|')
        .find_map(|p| p.strip_prefix("endpoint="))
        .and_then(|e| e.strip_suffix(":0"))
        .map(str::to_string)
}

fn boolean(value: bool) -> BooleanType {
    if value {
        BooleanType::True
    } else {
        BooleanType::False
    }
}

fn response_error(r: &ControlResponse) -> ArchiveClientError {
    ArchiveClientError::Response {
        code: r.relevant_id,
        correlation_id: r.correlation_id,
        message: r.error_message.clone(),
    }
}
