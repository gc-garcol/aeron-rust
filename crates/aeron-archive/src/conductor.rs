//! Archive conductor (`io.aeron.archive.ArchiveConductor` at 1.53.0): polls the control
//! channels, manages control sessions and dispatches archive control requests (Req 20.1).

use std::sync::{Arc, Mutex};

use aeron_agrona::{Agent, AgentError, AgentResult, EpochClock, SystemEpochClock};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, Subscription};
use aeron_sbe::archive::Message;
use aeron_sbe::SbeError;

use aeron_protocol::ChannelUri;
use aeron_sbe::archive::{
    BooleanType, RecordingSignal, RecordingSubscriptionDescriptor, SourceLocation,
};

use crate::catalog::{Catalog, CatalogError, RecordingDescriptorEntry, NULL_VALUE};
use crate::context::{ArchiveContext, Authenticator};
use crate::control::{
    ControlSession, ACTIVE_RECORDING, ACTIVE_SUBSCRIPTION, EMPTY_RECORDING, GENERIC_ERROR,
    INVALID_EXTENSION, INVALID_POSITION, MAX_REPLAYS, UNKNOWN_RECORDING, UNKNOWN_REPLICATION,
    UNKNOWN_SUBSCRIPTION,
};
use crate::mark_file::ArchiveMarkFile;
use crate::recording::{
    allocate_position_counter, strip_channel, RecordingSession, RecordingSubscription,
    RecordingTarget,
};
use crate::replay::{LimitValue, ReplayEvent, ReplayLimit, ReplayParams, ReplaySession};
use crate::replication::{
    open_source_archive, replace_endpoint_wildcard_port, ReplicationRequest, ReplicationSession,
    State as ReplicationState,
};
use crate::segment::{segment_length_for, RecordingWriter};

/// Errors starting an archive.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error("archive client error: {0}")]
    Client(#[from] aeron_client::AeronError),
    #[error("archive I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid archive configuration: {0}")]
    Config(String),
}

type RequestHandler = Box<dyn FnMut(&[u8], &Header<'_>) + Send>;

/// The archive conductor agent.
pub struct ArchiveConductor {
    pub(crate) ctx: ArchiveContext,
    pub(crate) aeron: Aeron,
    pub(crate) catalog: Catalog,
    pub(crate) archive_id: i64,
    mark_file: ArchiveMarkFile,
    control_subscriptions: Vec<(Subscription, FragmentAssembler<RequestHandler>)>,
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
    pub(crate) sessions: Vec<ControlSession>,
    pub(crate) recording_subscriptions: Vec<RecordingSubscription>,
    pub(crate) recording_sessions: Vec<RecordingSession>,
    pub(crate) replay_sessions: Vec<ReplaySession>,
    replay_id: i64,
    pub(crate) replication_sessions: Vec<ReplicationSession>,
    authenticator: Box<dyn Authenticator>,
    clock: SystemEpochClock,
    mark_deadline_ms: i64,
}

impl std::fmt::Debug for ArchiveConductor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchiveConductor")
            .field("archive_id", &self.archive_id)
            .field("sessions", &self.sessions.len())
            .finish_non_exhaustive()
    }
}

impl ArchiveConductor {
    /// Connects to the driver, opens the catalog and mark file and subscribes to the
    /// control channels.
    pub fn new(ctx: ArchiveContext) -> Result<Self, ArchiveError> {
        if !ctx.segment_file_length.is_power_of_two() {
            return Err(ArchiveError::Config(format!(
                "segment file length {} is not a power of two",
                ctx.segment_file_length
            )));
        }
        std::fs::create_dir_all(&ctx.archive_dir)?;
        let mut client_ctx = Context::new(&ctx.aeron_dir);
        client_ctx.client_name = "archive".into();
        client_ctx.idle_sleep = std::time::Duration::from_millis(1);
        let aeron = Aeron::connect(client_ctx)?;
        let archive_id = ctx.archive_id.unwrap_or_else(|| aeron.client_id());
        let clock = SystemEpochClock;
        let now_ms = clock.time();
        let mut mark_file = ArchiveMarkFile::create(&ctx, archive_id, now_ms)?;
        let mut catalog = Catalog::open(
            &ctx.archive_dir,
            ctx.catalog_capacity,
            None,
            ctx.catalog_file_sync_level,
        )?;
        // Repair recordings left unstopped by an unclean shutdown before any control
        // request can see them as active (`Catalog.refreshCatalog(fixOnRefresh = true)`).
        catalog.refresh_catalog(&ctx.archive_dir, now_ms)?;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut control_subscriptions = Vec::new();
        let mut channels = vec![(
            ctx.local_control_channel.clone(),
            ctx.local_control_stream_id,
        )];
        if let Some(control) = &ctx.control_channel {
            channels.push((control.clone(), ctx.control_stream_id));
        }
        for (channel, stream_id) in channels {
            let subscription = aeron.add_subscription(&channel, stream_id)?;
            let sink = Arc::clone(&requests);
            let handler: RequestHandler = Box::new(move |bytes: &[u8], _: &Header<'_>| {
                sink.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(bytes.to_vec());
            });
            control_subscriptions.push((subscription, FragmentAssembler::new(handler)));
        }
        let authenticator = (ctx.authenticator_supplier)();
        mark_file.signal_ready(now_ms)?;
        Ok(Self {
            ctx,
            aeron,
            catalog,
            archive_id,
            mark_file,
            control_subscriptions,
            requests,
            sessions: Vec::new(),
            recording_subscriptions: Vec::new(),
            recording_sessions: Vec::new(),
            replay_sessions: Vec::new(),
            replay_id: 1,
            replication_sessions: Vec::new(),
            authenticator,
            clock,
            mark_deadline_ms: now_ms + 1_000,
        })
    }

    /// Archive id.
    pub fn archive_id(&self) -> i64 {
        self.archive_id
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.time()
    }

    fn poll_control(&mut self) -> usize {
        let mut work = 0;
        for (subscription, assembler) in &mut self.control_subscriptions {
            work += subscription.poll(|b, h| assembler.on_fragment(b, h), 10);
        }
        let requests =
            std::mem::take(&mut *self.requests.lock().unwrap_or_else(|e| e.into_inner()));
        for request in requests {
            self.on_request(&request);
        }
        work
    }

    pub(crate) fn session_index(&self, control_session_id: i64) -> Option<usize> {
        self.sessions
            .iter()
            .position(|s| s.id == control_session_id && !s.is_done())
    }

    /// Runs `f` on an active session, ignoring requests for unknown sessions as upstream.
    pub(crate) fn with_session(
        &mut self,
        control_session_id: i64,
        f: impl FnOnce(&mut ControlSession),
    ) {
        if let Some(i) = self.session_index(control_session_id) {
            f(&mut self.sessions[i]);
        }
    }

    fn on_request(&mut self, bytes: &[u8]) {
        let message = match Message::decode(bytes) {
            Ok(m) => m,
            Err(SbeError::UnknownTemplate(_)) | Err(SbeError::SchemaMismatch { .. }) => return,
            Err(_) => return,
        };
        let now_ms = self.now_ms();
        match message {
            Message::AuthConnectRequest(m) => {
                let id = self.aeron.next_correlation_id();
                self.authenticator
                    .on_connect_request(id, &m.encoded_credentials, now_ms);
                self.sessions.push(ControlSession::new(
                    id,
                    m.correlation_id,
                    m.response_channel,
                    m.response_stream_id,
                    m.version,
                    self.ctx.connect_timeout_ms,
                    self.ctx.session_liveness_check_interval_ms,
                    now_ms,
                ));
            }
            Message::ChallengeResponse(m) => {
                if let Some(i) = self.session_index(m.control_session_id) {
                    self.sessions[i].on_challenge_response(
                        self.authenticator.as_mut(),
                        &m.encoded_credentials,
                        now_ms,
                    );
                }
            }
            Message::CloseSessionRequest(m) => {
                self.with_session(m.control_session_id, |s| s.abort("session closed"));
            }
            Message::KeepAliveRequest(_) => {}
            Message::ArchiveIdRequest(m) => {
                let archive_id = self.archive_id;
                self.with_session(m.control_session_id, |s| {
                    s.send_ok(m.correlation_id, archive_id)
                });
            }
            other => self.on_operation(other),
        }
    }

    /// Requests that operate on recordings, replays and replication.
    fn on_operation(&mut self, message: Message) {
        let (control_session_id, correlation_id) = request_ids(&message);
        if self.session_index(control_session_id).is_none() {
            return;
        }
        match message {
            Message::StartRecordingRequest(m) => self.on_start_recording(
                m.control_session_id,
                m.correlation_id,
                m.stream_id,
                m.source_location,
                false,
                &m.channel,
                RecordingTarget::New,
            ),
            Message::StartRecordingRequest2(m) => self.on_start_recording(
                m.control_session_id,
                m.correlation_id,
                m.stream_id,
                m.source_location,
                m.auto_stop == BooleanType::True,
                &m.channel,
                RecordingTarget::New,
            ),
            Message::ExtendRecordingRequest(m) => self.on_extend_recording(
                m.control_session_id,
                m.correlation_id,
                m.recording_id,
                m.stream_id,
                m.source_location,
                false,
                &m.channel,
            ),
            Message::ExtendRecordingRequest2(m) => self.on_extend_recording(
                m.control_session_id,
                m.correlation_id,
                m.recording_id,
                m.stream_id,
                m.source_location,
                m.auto_stop == BooleanType::True,
                &m.channel,
            ),
            Message::StopRecordingRequest(m) => {
                let stripped = ChannelUri::parse(&m.channel).map(|u| strip_channel(&u));
                let index = stripped.ok().and_then(|stripped| {
                    self.recording_subscriptions
                        .iter()
                        .position(|r| r.stream_id == m.stream_id && r.stripped_channel == stripped)
                });
                match index {
                    Some(i) => {
                        self.recording_subscriptions.remove(i);
                        self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0));
                    }
                    None => self.with_session(control_session_id, |s| {
                        s.send_error(
                            correlation_id,
                            UNKNOWN_SUBSCRIPTION,
                            &format!(
                                "no recording found for streamId={} channel={}",
                                m.stream_id, m.channel
                            ),
                        )
                    }),
                }
            }
            Message::StopRecordingSubscriptionRequest(m) => {
                match self
                    .recording_subscriptions
                    .iter()
                    .position(|r| r.subscription_id == m.subscription_id)
                {
                    Some(i) => {
                        self.recording_subscriptions.remove(i);
                        self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0));
                    }
                    None => self.with_session(control_session_id, |s| {
                        s.send_error(
                            correlation_id,
                            UNKNOWN_SUBSCRIPTION,
                            &format!(
                                "no recording subscription found for subscriptionId={}",
                                m.subscription_id
                            ),
                        )
                    }),
                }
            }
            Message::StopRecordingByIdentityRequest(m) => {
                let found = self
                    .recording_sessions
                    .iter()
                    .find(|r| r.recording_id == m.recording_id)
                    .map(|r| r.subscription_id);
                if let Some(subscription_id) = found {
                    self.recording_subscriptions
                        .retain(|r| r.subscription_id != subscription_id);
                }
                let stopped = i64::from(found.is_some());
                self.with_session(control_session_id, |s| s.send_ok(correlation_id, stopped));
            }
            Message::RecordingPositionRequest(m) => {
                let position = self.active_position(m.recording_id).unwrap_or(NULL_VALUE);
                self.with_session(control_session_id, |s| s.send_ok(correlation_id, position));
            }
            Message::ListRecordingSubscriptionsRequest(m) => {
                let matching: Vec<RecordingSubscriptionDescriptor> = self
                    .recording_subscriptions
                    .iter()
                    .filter(|r| {
                        (m.apply_stream_id != BooleanType::True || r.stream_id == m.stream_id)
                            && r.stripped_channel.contains(&m.channel)
                    })
                    .skip(m.pseudo_index.max(0) as usize)
                    .take(m.subscription_count.max(0) as usize)
                    .map(|r| RecordingSubscriptionDescriptor {
                        control_session_id,
                        correlation_id,
                        subscription_id: r.subscription_id,
                        stream_id: r.stream_id,
                        stripped_channel: r.stripped_channel.clone(),
                    })
                    .collect();
                self.with_session(control_session_id, |s| {
                    if matching.is_empty() {
                        s.send_response(
                            correlation_id,
                            m.pseudo_index as i64,
                            aeron_sbe::archive::ControlResponseCode::SubscriptionUnknown,
                            "",
                        );
                    }
                    for d in matching {
                        let mut bytes = Vec::new();
                        if d.encode(&mut bytes).is_ok() {
                            s.queue(bytes);
                        }
                    }
                });
            }
            other => self.on_catalog_operation(other),
        }
    }

    /// Queues descriptors for a listing (Req 18.3). As upstream's list sessions, a listing that
    /// finds fewer than `requested` descriptors ends with RECORDING_UNKNOWN carrying the next
    /// recording id to scan, so clients know the listing is complete.
    fn send_descriptors(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        from_id: i64,
        requested: usize,
        descriptors: Vec<RecordingDescriptorEntry>,
    ) {
        let end_id = if descriptors.len() < requested {
            Some(self.catalog.next_recording_id().max(from_id))
        } else {
            None
        };
        self.with_session(control_session_id, |s| {
            for d in descriptors {
                let message = aeron_sbe::archive::RecordingDescriptor {
                    control_session_id,
                    correlation_id,
                    recording_id: d.recording_id,
                    start_timestamp: d.start_timestamp,
                    stop_timestamp: d.stop_timestamp,
                    start_position: d.start_position,
                    stop_position: d.stop_position,
                    initial_term_id: d.initial_term_id,
                    segment_file_length: d.segment_file_length,
                    term_buffer_length: d.term_buffer_length,
                    mtu_length: d.mtu_length,
                    session_id: d.session_id,
                    stream_id: d.stream_id,
                    stripped_channel: d.stripped_channel,
                    original_channel: d.original_channel,
                    source_identity: d.source_identity,
                };
                let mut bytes = Vec::new();
                if message.encode(&mut bytes).is_ok() {
                    s.queue(bytes);
                }
            }
            if let Some(end_id) = end_id {
                s.send_recording_unknown(correlation_id, end_id);
            }
        });
    }

    /// Validates that a recording exists and is not active (truncate, purge, segments).
    fn stopped_recording(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
    ) -> Option<RecordingDescriptorEntry> {
        let descriptor = match self.catalog.descriptor(recording_id) {
            Ok(d) => d,
            Err(_) => {
                self.with_session(control_session_id, |s| {
                    s.send_error(
                        correlation_id,
                        UNKNOWN_RECORDING,
                        &format!("unknown recording id: {recording_id}"),
                    )
                });
                return None;
            }
        };
        if self.active_position(recording_id).is_some() || descriptor.stop_position == NULL_VALUE {
            self.with_session(control_session_id, |s| {
                s.send_error(
                    correlation_id,
                    ACTIVE_RECORDING,
                    &format!("cannot modify active recording {recording_id}"),
                )
            });
            return None;
        }
        if self.is_replaying(recording_id) {
            self.with_session(control_session_id, |s| {
                s.send_error(
                    correlation_id,
                    GENERIC_ERROR,
                    &format!("cannot modify recording {recording_id} with active replay"),
                )
            });
            return None;
        }
        Some(descriptor)
    }

    /// `true` while a replay reads `recording_id`.
    pub(crate) fn is_replaying(&self, recording_id: i64) -> bool {
        self.replay_sessions
            .iter()
            .any(|r| r.recording_id == recording_id && !r.is_done())
    }

    /// Catalog, segment, replay and replication requests.
    fn on_catalog_operation(&mut self, message: Message) {
        let (control_session_id, correlation_id) = request_ids(&message);
        match message {
            Message::ListRecordingsRequest(m) => {
                let descriptors: Vec<_> = self
                    .catalog
                    .recordings_from(m.from_recording_id)
                    .take(m.record_count.max(0) as usize)
                    .collect();
                self.send_descriptors(
                    control_session_id,
                    correlation_id,
                    m.from_recording_id,
                    m.record_count.max(0) as usize,
                    descriptors,
                );
            }
            Message::ListRecordingsForUriRequest(m) => {
                let descriptors: Vec<_> = self
                    .catalog
                    .recordings_from(m.from_recording_id)
                    .filter(|d| {
                        d.stream_id == m.stream_id && d.stripped_channel.contains(&m.channel)
                    })
                    .take(m.record_count.max(0) as usize)
                    .collect();
                self.send_descriptors(
                    control_session_id,
                    correlation_id,
                    m.from_recording_id,
                    m.record_count.max(0) as usize,
                    descriptors,
                );
            }
            Message::ListRecordingRequest(m) => {
                let descriptors: Vec<_> = self
                    .catalog
                    .descriptor(m.recording_id)
                    .into_iter()
                    .collect();
                self.send_descriptors(
                    control_session_id,
                    correlation_id,
                    m.recording_id,
                    1,
                    descriptors,
                );
            }
            Message::StopPositionRequest(m) => {
                let result = self
                    .catalog
                    .descriptor(m.recording_id)
                    .map(|d| d.stop_position);
                self.position_response(
                    control_session_id,
                    correlation_id,
                    m.recording_id,
                    result.ok(),
                );
            }
            Message::StartPositionRequest(m) => {
                let result = self
                    .catalog
                    .descriptor(m.recording_id)
                    .map(|d| d.start_position);
                self.position_response(
                    control_session_id,
                    correlation_id,
                    m.recording_id,
                    result.ok(),
                );
            }
            Message::MaxRecordedPositionRequest(m) => {
                let result = self.active_position(m.recording_id).or_else(|| {
                    self.catalog
                        .descriptor(m.recording_id)
                        .ok()
                        .map(|d| d.stop_position)
                });
                self.position_response(control_session_id, correlation_id, m.recording_id, result);
            }
            Message::FindLastMatchingRecordingRequest(m) => {
                let found = self
                    .catalog
                    .recordings_from(m.min_recording_id)
                    .filter(|d| {
                        d.stream_id == m.stream_id
                            && d.session_id == m.session_id
                            && d.stripped_channel.contains(&m.channel)
                    })
                    .last()
                    .map(|d| d.recording_id)
                    .unwrap_or(NULL_VALUE);
                self.with_session(control_session_id, |s| s.send_ok(correlation_id, found));
            }
            Message::TruncateRecordingRequest(m) => {
                if let Some(d) =
                    self.stopped_recording(control_session_id, correlation_id, m.recording_id)
                {
                    match self.truncate(&d, m.position) {
                        Ok(()) => {
                            self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0))
                        }
                        Err(e) => self.with_session(control_session_id, |s| {
                            s.send_error(correlation_id, GENERIC_ERROR, &e)
                        }),
                    }
                }
            }
            Message::PurgeRecordingRequest(m) => {
                if let Some(d) =
                    self.stopped_recording(control_session_id, correlation_id, m.recording_id)
                {
                    let deleted = self.delete_segments(d.recording_id, |_| true);
                    let _ = self
                        .catalog
                        .change_state(d.recording_id, aeron_sbe::archive::RecordingState::Deleted);
                    self.with_session(control_session_id, |s| {
                        s.send_ok(correlation_id, 0);
                        s.send_signal(
                            correlation_id,
                            d.recording_id,
                            NULL_VALUE,
                            NULL_VALUE,
                            RecordingSignal::Delete,
                        );
                    });
                    let _ = deleted;
                }
            }
            Message::DetachSegmentsRequest(m) => {
                if let Some(d) =
                    self.recording_for_segments(control_session_id, correlation_id, m.recording_id)
                {
                    match self.detach(&d, m.new_start_position) {
                        Ok(()) => {
                            self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0))
                        }
                        Err(e) => self.with_session(control_session_id, |s| {
                            s.send_error(correlation_id, GENERIC_ERROR, &e)
                        }),
                    }
                }
            }
            Message::DeleteDetachedSegmentsRequest(m) => {
                if let Some(d) =
                    self.recording_for_segments(control_session_id, correlation_id, m.recording_id)
                {
                    let start_base = self.segment_base(&d, d.start_position);
                    let count = self.delete_segments(d.recording_id, |base| base < start_base);
                    self.with_session(control_session_id, |s| {
                        s.send_ok(correlation_id, count as i64);
                        if count > 0 {
                            s.send_signal(
                                correlation_id,
                                d.recording_id,
                                NULL_VALUE,
                                d.start_position,
                                RecordingSignal::Delete,
                            );
                        }
                    });
                }
            }
            Message::PurgeSegmentsRequest(m) => {
                if let Some(d) =
                    self.recording_for_segments(control_session_id, correlation_id, m.recording_id)
                {
                    match self.detach(&d, m.new_start_position) {
                        Ok(()) => {
                            let start_base = self.segment_base(&d, m.new_start_position);
                            let count =
                                self.delete_segments(d.recording_id, |base| base < start_base);
                            self.with_session(control_session_id, |s| {
                                s.send_ok(correlation_id, count as i64);
                                if count > 0 {
                                    s.send_signal(
                                        correlation_id,
                                        d.recording_id,
                                        NULL_VALUE,
                                        m.new_start_position,
                                        RecordingSignal::Delete,
                                    );
                                }
                            });
                        }
                        Err(e) => self.with_session(control_session_id, |s| {
                            s.send_error(correlation_id, GENERIC_ERROR, &e)
                        }),
                    }
                }
            }
            Message::AttachSegmentsRequest(m) => {
                if let Some(d) =
                    self.recording_for_segments(control_session_id, correlation_id, m.recording_id)
                {
                    let segment_length = d.segment_file_length as i64;
                    let mut base = self.segment_base(&d, d.start_position);
                    let mut count = 0;
                    while base - segment_length >= 0
                        && self
                            .ctx
                            .archive_dir
                            .join(crate::segment::segment_file_name(
                                d.recording_id,
                                base - segment_length,
                            ))
                            .is_file()
                    {
                        base -= segment_length;
                        count += 1;
                    }
                    if count > 0 {
                        let _ = self.catalog.update_start_position(d.recording_id, base);
                    }
                    self.with_session(control_session_id, |s| s.send_ok(correlation_id, count));
                }
            }
            other => self.on_replay_operation(other),
        }
    }

    /// Replay and replication requests.
    fn on_replay_operation(&mut self, message: Message) {
        let (control_session_id, correlation_id) = request_ids(&message);
        match message {
            Message::ReplicateRequest(m) => self.on_replicate(ReplicateArgs {
                control_session_id,
                correlation_id,
                src_recording_id: m.src_recording_id,
                dst_recording_id: m.dst_recording_id,
                stop_position: NULL_VALUE,
                channel_tag_id: NULL_VALUE,
                subscription_tag_id: NULL_VALUE,
                src_control_stream_id: m.src_control_stream_id,
                src_control_channel: m.src_control_channel,
                live_destination: m.live_destination,
                replication_channel: String::new(),
                file_io_max_length: -1,
                replication_session_id: -1,
                encoded_credentials: Vec::new(),
                src_response_channel: String::new(),
            }),
            Message::TaggedReplicateRequest(m) => self.on_replicate(ReplicateArgs {
                control_session_id,
                correlation_id,
                src_recording_id: m.src_recording_id,
                dst_recording_id: m.dst_recording_id,
                stop_position: NULL_VALUE,
                channel_tag_id: m.channel_tag_id,
                subscription_tag_id: m.subscription_tag_id,
                src_control_stream_id: m.src_control_stream_id,
                src_control_channel: m.src_control_channel,
                live_destination: m.live_destination,
                replication_channel: String::new(),
                file_io_max_length: -1,
                replication_session_id: -1,
                encoded_credentials: Vec::new(),
                src_response_channel: String::new(),
            }),
            Message::ReplicateRequest2(m) => self.on_replicate(ReplicateArgs {
                control_session_id,
                correlation_id,
                src_recording_id: m.src_recording_id,
                dst_recording_id: m.dst_recording_id,
                stop_position: m.stop_position,
                channel_tag_id: m.channel_tag_id,
                subscription_tag_id: m.subscription_tag_id,
                src_control_stream_id: m.src_control_stream_id,
                src_control_channel: m.src_control_channel,
                live_destination: m.live_destination,
                replication_channel: m.replication_channel,
                file_io_max_length: m.file_io_max_length,
                replication_session_id: m.replication_session_id,
                encoded_credentials: m.encoded_credentials,
                src_response_channel: m.src_response_channel,
            }),
            Message::StopReplicationRequest(m) => {
                match self
                    .replication_sessions
                    .iter_mut()
                    .find(|r| r.req.replication_id == m.replication_id)
                {
                    Some(r) => {
                        r.aborted = true;
                        self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0));
                    }
                    None => self.with_session(control_session_id, |s| {
                        s.send_error(
                            correlation_id,
                            UNKNOWN_REPLICATION,
                            &format!("unknown replication id {}", m.replication_id),
                        )
                    }),
                }
            }
            Message::ReplayRequest(m) => self.on_start_replay(ReplayRequestArgs {
                control_session_id,
                correlation_id,
                recording_id: m.recording_id,
                position: m.position,
                length: m.length,
                limit_counter_id: None,
                file_io_max_length: m.file_io_max_length,
                replay_stream_id: m.replay_stream_id,
                replay_channel: m.replay_channel,
            }),
            Message::BoundedReplayRequest(m) => self.on_start_replay(ReplayRequestArgs {
                control_session_id,
                correlation_id,
                recording_id: m.recording_id,
                position: m.position,
                length: m.length,
                limit_counter_id: Some(m.limit_counter_id),
                file_io_max_length: m.file_io_max_length,
                replay_stream_id: m.replay_stream_id,
                replay_channel: m.replay_channel,
            }),
            Message::StopReplayRequest(m) => {
                // Upstream answers OK whether or not the replay exists.
                for r in &mut self.replay_sessions {
                    if r.replay_session_id == m.replay_session_id {
                        r.abort();
                    }
                }
                self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0));
            }
            Message::StopAllReplaysRequest(m) => {
                for r in &mut self.replay_sessions {
                    if m.recording_id == NULL_VALUE || r.recording_id == m.recording_id {
                        r.abort();
                    }
                }
                self.with_session(control_session_id, |s| s.send_ok(correlation_id, 0));
            }
            other => self.with_session(control_session_id, |s| {
                s.send_error(
                    correlation_id,
                    GENERIC_ERROR,
                    &format!("unsupported request templateId={}", other.template_id()),
                )
            }),
        }
    }

    /// Validates a replicate request and starts a replication session (`replicate`, Req 21.1).
    fn on_replicate(&mut self, a: ReplicateArgs) {
        let (cs, corr) = (a.control_session_id, a.correlation_id);
        let mut dst_descriptor = None;
        if a.dst_recording_id != NULL_VALUE {
            match self.catalog.descriptor(a.dst_recording_id) {
                Err(_) => {
                    return self.with_session(cs, |s| {
                        s.send_error(
                            corr,
                            UNKNOWN_RECORDING,
                            &format!("unknown destination recording id {}", a.dst_recording_id),
                        )
                    })
                }
                Ok(d) => {
                    if d.stop_position == NULL_VALUE
                        || self.active_position(a.dst_recording_id).is_some()
                    {
                        return self.with_session(cs, |s| {
                            s.send_error(
                                corr,
                                ACTIVE_RECORDING,
                                &format!(
                                    "cannot replicate to active recording {}",
                                    a.dst_recording_id
                                ),
                            )
                        });
                    }
                    dst_descriptor = Some(d);
                }
            }
        }
        let replication_channel = if a.replication_channel.is_empty() {
            self.ctx.replication_channel.clone()
        } else {
            a.replication_channel
        };
        let response_channel = if a.src_response_channel.is_empty() {
            self.ctx.replication_response_channel.clone()
        } else {
            a.src_response_channel
        };
        let replication_id = self.aeron.next_correlation_id();
        let req = ReplicationRequest {
            replication_id,
            control_session_id: cs,
            src_recording_id: a.src_recording_id,
            dst_recording_id: a.dst_recording_id,
            stop_position: a.stop_position,
            src_control_stream_id: a.src_control_stream_id,
            src_control_channel: a.src_control_channel,
            live_destination: (!a.live_destination.is_empty()).then_some(a.live_destination),
            replication_channel,
            response_channel,
            response_stream_id: self.ctx.replication_response_stream_id,
            file_io_max_length: a.file_io_max_length,
            replication_session_id: a.replication_session_id,
            encoded_credentials: a.encoded_credentials,
            channel_tag_id: a.channel_tag_id,
            subscription_tag_id: a.subscription_tag_id,
            dst_descriptor,
        };
        let now_ms = self.now_ms();
        self.replication_sessions.push(ReplicationSession::new(
            req,
            now_ms,
            self.ctx.connect_timeout_ms,
        ));
        self.with_session(cs, |s| s.send_ok(corr, replication_id));
    }

    /// Sends a replication signal (`ReplicationSession.signal`).
    fn replication_signal(
        &mut self,
        r: &ReplicationSession,
        position: i64,
        signal: RecordingSignal,
    ) {
        let subscription_id = r.recording_subscription_id.unwrap_or(NULL_VALUE);
        let (cs, corr, dst) = (
            r.req.control_session_id,
            r.req.replication_id,
            r.dst_recording_id,
        );
        self.with_session(cs, |s| {
            s.send_signal(corr, dst, subscription_id, position, signal)
        });
    }

    /// Runs replication sessions (Req 21.1-21.4).
    fn do_replications(&mut self, now_ms: i64) -> usize {
        if self.replication_sessions.is_empty() {
            return 0;
        }
        let mut sessions = std::mem::take(&mut self.replication_sessions);
        let mut work = 0;
        for r in &mut sessions {
            if r.is_done() {
                continue;
            }
            if r.aborted {
                r.state = ReplicationState::Done;
            } else {
                let recording_closed = r.recording_subscription_id.is_some_and(|id| {
                    !self
                        .recording_subscriptions
                        .iter()
                        .any(|s| s.subscription_id == id)
                }) && !matches!(r.state, ReplicationState::Replicate);
                if recording_closed && !r.merged {
                    r.state = ReplicationState::Done;
                } else {
                    match self.step_replication(r, now_ms) {
                        Ok(w) => work += w,
                        Err((code, message)) => {
                            r.error = Some((code, message));
                            r.state = ReplicationState::Done;
                        }
                    }
                }
            }
            if r.is_done() {
                self.close_replication(r);
                work += 1;
            }
        }
        sessions.retain(|r| !r.is_done());
        sessions.append(&mut self.replication_sessions);
        self.replication_sessions = sessions;
        work
    }

    /// Releases a finished replication (`ReplicationSession.close`).
    fn close_replication(&mut self, r: &mut ReplicationSession) {
        if let Some((code, message)) = r.error.take() {
            let (cs, corr) = (r.req.control_session_id, r.req.replication_id);
            self.with_session(cs, |s| s.send_error(corr, code, &message));
        }
        if !r.merged {
            if let Some(id) = r.recording_subscription_id {
                self.recording_subscriptions
                    .retain(|s| s.subscription_id != id);
            }
        }
        if let Some(src) = r.src.as_mut() {
            if r.src_replay_session_id != NULL_VALUE {
                let request = Message::StopReplayRequest(aeron_sbe::archive::StopReplayRequest {
                    control_session_id: src.control_session_id,
                    correlation_id: self.aeron.next_correlation_id(),
                    replay_session_id: r.src_replay_session_id,
                });
                let _ = src.offer(&request);
            }
            src.close();
        }
        r.src = None;
        self.replication_signal(r, NULL_VALUE, RecordingSignal::ReplicateEnd);
    }

    /// One step of a replication's state machine; errors end it with an error response.
    fn step_replication(
        &mut self,
        r: &mut ReplicationSession,
        now_ms: i64,
    ) -> Result<usize, (i64, String)> {
        use aeron_sbe::archive::{
            AuthConnectRequest, ChallengeResponse, ControlResponseCode, ListRecordingRequest,
            RecordingPositionRequest, ReplayRequest,
        };
        let timeout = self.ctx.connect_timeout_ms;
        let timed_out = |r: &ReplicationSession, what: &str| -> Result<usize, (i64, String)> {
            if now_ms >= r.deadline_ms {
                Err((GENERIC_ERROR, format!("replication timeout: {what}")))
            } else {
                Ok(0)
            }
        };
        if let Some(src) = r.src.as_mut() {
            src.poll();
        }
        match r.state {
            ReplicationState::Connect => {
                if r.src.is_none() {
                    let src = open_source_archive(&self.aeron, &r.req)
                        .map_err(|e| (crate::control::REPLICATION_CONNECTION_FAILURE, e))?;
                    r.src = Some(src);
                    return Ok(1);
                }
                let src = r.src.as_mut().expect("source archive open");
                if src.response_channel.is_none() {
                    let channel = &r.req.response_channel;
                    let needs_port = ChannelUri::parse(channel)
                        .ok()
                        .and_then(|u| u.get("endpoint").map(|e| e.ends_with(":0")))
                        .unwrap_or(false);
                    if needs_port {
                        match src.response.resolved_endpoint() {
                            Some(resolved) => {
                                src.response_channel = Some(
                                    replace_endpoint_wildcard_port(channel, &resolved)
                                        .map_err(|e| (GENERIC_ERROR, e))?,
                                )
                            }
                            None => return timed_out(r, "resolve replication response channel"),
                        }
                    } else {
                        src.response_channel = Some(channel.clone());
                    }
                }
                if !src.request.is_connected() {
                    return if now_ms >= r.deadline_ms {
                        Err((
                            crate::control::REPLICATION_CONNECTION_FAILURE,
                            format!(
                                "Replication connection failed: no connection to source archive control channel={} streamId={}",
                                r.req.src_control_channel, r.req.src_control_stream_id
                            ),
                        ))
                    } else {
                        Ok(0)
                    };
                }
                let correlation_id = self.aeron.next_correlation_id();
                let message = Message::AuthConnectRequest(AuthConnectRequest {
                    correlation_id,
                    response_stream_id: r.req.response_stream_id,
                    version: crate::context::PROTOCOL_SEMANTIC_VERSION,
                    response_channel: src.response_channel.clone().expect("resolved"),
                    encoded_credentials: r.req.encoded_credentials.clone(),
                    client_info: format!("replicationId={}", r.req.replication_id),
                });
                if src.offer(&message) {
                    r.track_action(correlation_id, now_ms, timeout);
                    r.state = ReplicationState::AwaitConnectResponse;
                    return Ok(1);
                }
                timed_out(r, "send connect request")
            }
            ReplicationState::AwaitConnectResponse => {
                let corr = r.active_correlation_id;
                let src = r.src.as_mut().expect("source archive open");
                match src.take(|m| match m {
                    Message::ControlResponse(c) => c.correlation_id == corr,
                    Message::Challenge(c) => c.correlation_id == corr,
                    _ => false,
                }) {
                    Some(Message::ControlResponse(c)) if c.code == ControlResponseCode::Ok => {
                        src.control_session_id = c.control_session_id;
                        r.active_correlation_id = NULL_VALUE;
                        r.state = ReplicationState::ReplicateDescriptor;
                        Ok(1)
                    }
                    Some(Message::ControlResponse(c)) => Err((
                        crate::control::REPLICATION_CONNECTION_FAILURE,
                        format!("Replication connection failed={}", c.error_message),
                    )),
                    Some(Message::Challenge(c)) => {
                        src.control_session_id = c.control_session_id;
                        let answer = Message::ChallengeResponse(ChallengeResponse {
                            control_session_id: c.control_session_id,
                            correlation_id: corr,
                            encoded_credentials: r.req.encoded_credentials.clone(),
                        });
                        let _ = src.offer(&answer);
                        Ok(1)
                    }
                    _ => {
                        if now_ms >= r.deadline_ms {
                            Err((
                                crate::control::REPLICATION_CONNECTION_FAILURE,
                                "Replication connection failed: connect response timeout".into(),
                            ))
                        } else {
                            Ok(0)
                        }
                    }
                }
            }
            ReplicationState::ReplicateDescriptor => {
                let src = r.src.as_mut().expect("source archive open");
                if r.active_correlation_id == NULL_VALUE {
                    let correlation_id = self.aeron.next_correlation_id();
                    let message = Message::ListRecordingRequest(ListRecordingRequest {
                        control_session_id: src.control_session_id,
                        correlation_id,
                        recording_id: r.req.src_recording_id,
                    });
                    if src.offer(&message) {
                        r.track_action(correlation_id, now_ms, timeout);
                        return Ok(1);
                    }
                    return timed_out(r, "failed to list remote recording descriptor");
                }
                let corr = r.active_correlation_id;
                match src.take(|m| match m {
                    Message::RecordingDescriptor(d) => d.correlation_id == corr,
                    Message::ControlResponse(c) => c.correlation_id == corr,
                    _ => false,
                }) {
                    Some(Message::RecordingDescriptor(d)) => {
                        r.active_correlation_id = NULL_VALUE;
                        self.on_source_descriptor(r, d)?;
                        Ok(1)
                    }
                    Some(Message::ControlResponse(c))
                        if c.code == ControlResponseCode::RecordingUnknown =>
                    {
                        Err((
                            UNKNOWN_RECORDING,
                            format!("unknown src recording id {}", r.req.src_recording_id),
                        ))
                    }
                    Some(Message::ControlResponse(c)) => Err((c.relevant_id, c.error_message)),
                    _ => timed_out(r, "failed to fetch remote recording descriptor"),
                }
            }
            ReplicationState::SrcRecordingPosition | ReplicationState::AttemptLiveJoin => {
                let src = r.src.as_mut().expect("source archive open");
                if r.active_correlation_id == NULL_VALUE {
                    let correlation_id = self.aeron.next_correlation_id();
                    let message = Message::RecordingPositionRequest(RecordingPositionRequest {
                        control_session_id: src.control_session_id,
                        correlation_id,
                        recording_id: r.req.src_recording_id,
                    });
                    if src.offer(&message) {
                        r.track_action(correlation_id, now_ms, timeout);
                        return Ok(1);
                    }
                    return timed_out(r, "failed to send recording position request");
                }
                let corr = r.active_correlation_id;
                let response = src
                    .take(|m| matches!(m, Message::ControlResponse(c) if c.correlation_id == corr));
                let Some(Message::ControlResponse(c)) = response else {
                    if r.state == ReplicationState::AttemptLiveJoin {
                        if r.image.as_ref().is_some_and(|i| i.is_closed()) {
                            return Err((
                                GENERIC_ERROR,
                                "replication image closed unexpectedly".into(),
                            ));
                        }
                        if now_ms >= r.deadline_ms {
                            r.retry_attempts -= 1;
                            if r.retry_attempts == 0 {
                                return Err((
                                    GENERIC_ERROR,
                                    "replication timeout: failed to get recording position".into(),
                                ));
                            }
                            r.active_correlation_id = NULL_VALUE;
                        }
                        return Ok(0);
                    }
                    return timed_out(r, "failed to get recording position");
                };
                if c.code != ControlResponseCode::Ok {
                    return Err((c.relevant_id, c.error_message));
                }
                r.active_correlation_id = NULL_VALUE;
                r.src_recording_position = c.relevant_id;
                if r.src_recording_position == NULL_VALUE && r.req.live_destination.is_some() {
                    return Err((
                        GENERIC_ERROR,
                        "cannot live merge without active source recording".into(),
                    ));
                }
                if r.state == ReplicationState::SrcRecordingPosition {
                    r.state = ReplicationState::Extend;
                    return Ok(1);
                }
                r.retry_attempts = crate::replication::RETRY_ATTEMPTS;
                let position = r.image.as_ref().map(|i| i.position()).unwrap_or(0);
                if r.should_add_live_destination(position) {
                    let live = r.req.live_destination.clone().expect("live replication");
                    self.add_recording_destination(r, &live)?;
                    r.is_live_added = true;
                } else if r.should_stop_replay(position) {
                    if let Some(replay) = r.replay_destination.take() {
                        self.remove_recording_destination(r, &replay);
                    }
                    r.merged = true;
                    self.replication_signal(r, position, RecordingSignal::Merge);
                    r.state = ReplicationState::Done;
                }
                Ok(1)
            }
            ReplicationState::Extend => {
                self.extend_for_replication(r)?;
                r.state = ReplicationState::Replay;
                r.deadline_ms = now_ms + timeout;
                Ok(1)
            }
            ReplicationState::Replay => {
                if r.active_correlation_id == NULL_VALUE {
                    let resolved = self.recording_resolved_endpoint(r);
                    let Some(resolved) = resolved else {
                        return timed_out(r, "failed to resolve subscription endpoint");
                    };
                    let mut channel =
                        replace_endpoint_wildcard_port(&r.req.replication_channel, &resolved)
                            .map_err(|e| (GENERIC_ERROR, e))?;
                    let mut uri =
                        ChannelUri::parse(&channel).map_err(|e| (GENERIC_ERROR, e.to_string()))?;
                    if r.req.live_destination.is_some() {
                        uri.put("linger", "0");
                        uri.put("eos", "false");
                    }
                    uri.put("session-id", r.replay_session_id.to_string());
                    channel = uri.to_string();
                    let length = if r.req.stop_position == NULL_VALUE {
                        NULL_VALUE
                    } else {
                        r.req.stop_position - r.replay_position
                    };
                    let correlation_id = self.aeron.next_correlation_id();
                    let src = r.src.as_mut().expect("source archive open");
                    let message = Message::ReplayRequest(ReplayRequest {
                        control_session_id: src.control_session_id,
                        correlation_id,
                        recording_id: r.req.src_recording_id,
                        position: r.replay_position,
                        length,
                        replay_stream_id: r.replay_stream_id,
                        file_io_max_length: r.req.file_io_max_length,
                        replay_token: NULL_VALUE,
                        replay_channel: channel,
                    });
                    if src.offer(&message) {
                        r.track_action(correlation_id, now_ms, timeout);
                        return Ok(1);
                    }
                    return timed_out(r, "failed to send replay request");
                }
                let corr = r.active_correlation_id;
                let src = r.src.as_mut().expect("source archive open");
                match src
                    .take(|m| matches!(m, Message::ControlResponse(c) if c.correlation_id == corr))
                {
                    Some(Message::ControlResponse(c)) if c.code == ControlResponseCode::Ok => {
                        r.active_correlation_id = NULL_VALUE;
                        r.src_replay_session_id = c.relevant_id;
                        r.state = ReplicationState::AwaitImage;
                        r.deadline_ms = now_ms + timeout;
                        Ok(1)
                    }
                    Some(Message::ControlResponse(c)) => Err((c.relevant_id, c.error_message)),
                    _ => timed_out(r, "failed get acknowledgement of replay request"),
                }
            }
            ReplicationState::AwaitImage => {
                let session_id = r.src_replay_session_id as i32;
                let image = r.recording_subscription_id.and_then(|id| {
                    self.recording_subscriptions
                        .iter()
                        .find(|s| s.subscription_id == id)
                        .and_then(|s| s.subscription.image_by_session_id(session_id))
                });
                match image {
                    Some(image) => {
                        r.image = Some(image);
                        r.state = if r.req.live_destination.is_some() {
                            ReplicationState::Catchup
                        } else {
                            ReplicationState::Replicate
                        };
                        Ok(1)
                    }
                    None => timed_out(r, "failed get replay image"),
                }
            }
            ReplicationState::Replicate => {
                let image = r.image.as_ref().expect("replication image");
                let position = image.position();
                let is_synced =
                    r.src_stop_position != NULL_VALUE && position >= r.src_stop_position;
                if is_synced
                    || (r.req.stop_position != NULL_VALUE && position >= r.req.stop_position)
                    || image.is_end_of_stream()
                    || image.is_closed()
                {
                    if is_synced {
                        self.replication_signal(r, position, RecordingSignal::Sync);
                    }
                    r.src_replay_session_id = NULL_VALUE;
                    r.state = ReplicationState::Done;
                    return Ok(1);
                }
                Ok(0)
            }
            ReplicationState::Catchup => {
                let image = r.image.as_ref().expect("replication image");
                if image.position() >= r.src_recording_position {
                    r.state = ReplicationState::AttemptLiveJoin;
                    r.active_correlation_id = NULL_VALUE;
                    return Ok(1);
                }
                if image.is_closed() {
                    return Err((
                        GENERIC_ERROR,
                        "replication image closed unexpectedly".into(),
                    ));
                }
                Ok(0)
            }
            ReplicationState::Done => Ok(0),
        }
    }

    /// Handles the source descriptor (`onRecordingDescriptor`).
    fn on_source_descriptor(
        &mut self,
        r: &mut ReplicationSession,
        d: aeron_sbe::archive::RecordingDescriptor,
    ) -> Result<(), (i64, String)> {
        r.src_stop_position = d.stop_position;
        r.replay_stream_id = d.stream_id;
        r.replay_session_id =
            if r.req.live_destination.is_none() && r.req.replication_session_id != -1 {
                r.req.replication_session_id
            } else {
                d.session_id
            };
        if r.req.file_io_max_length != -1 && r.req.file_io_max_length < d.mtu_length {
            return Err((
                GENERIC_ERROR,
                format!(
                    "Replication fileIoMaxLength ({}) is less than than the recording mtuLength ({})",
                    r.req.file_io_max_length, d.mtu_length
                ),
            ));
        }
        let now_ms = self.now_ms();
        match &r.req.dst_descriptor {
            None => {
                r.replay_position = d.start_position;
                r.dst_recording_id = self
                    .catalog
                    .add_new_recording(RecordingDescriptorEntry {
                        recording_id: 0,
                        start_timestamp: d.start_timestamp,
                        stop_timestamp: d.start_timestamp,
                        start_position: d.start_position,
                        stop_position: d.start_position,
                        initial_term_id: d.initial_term_id,
                        segment_file_length: d.segment_file_length,
                        term_buffer_length: d.term_buffer_length,
                        mtu_length: d.mtu_length,
                        session_id: d.session_id,
                        stream_id: d.stream_id,
                        stripped_channel: d.stripped_channel.clone(),
                        original_channel: d.original_channel.clone(),
                        source_identity: d.source_identity.clone(),
                    })
                    .map_err(|e| (GENERIC_ERROR, e.to_string()))?;
                let _ = now_ms;
                self.replication_signal(r, d.start_position, RecordingSignal::Replicate);
            }
            Some(dst) => {
                if dst.stream_id != d.stream_id
                    || dst.term_buffer_length != d.term_buffer_length
                    || dst.initial_term_id != d.initial_term_id
                    || dst.mtu_length != d.mtu_length
                {
                    return Err((
                        INVALID_EXTENSION,
                        format!(
                            "destination recording {} does not match source recording {}",
                            dst.recording_id, d.recording_id
                        ),
                    ));
                }
                r.replay_position = dst.stop_position;
            }
        }
        if r.req.live_destination.is_some() {
            if d.stop_position != NULL_VALUE {
                return Err((
                    GENERIC_ERROR,
                    "cannot live merge without active source recording".into(),
                ));
            }
            r.state = ReplicationState::SrcRecordingPosition;
        } else {
            r.state = ReplicationState::Extend;
        }
        let at_stop = r.src_stop_position != NULL_VALUE && r.replay_position == r.src_stop_position;
        if d.start_position == d.stop_position || at_stop {
            let position = if at_stop {
                r.replay_position
            } else {
                d.stop_position
            };
            self.replication_signal(r, position, RecordingSignal::Sync);
            r.state = ReplicationState::Done;
        }
        Ok(())
    }

    /// Adds the extend-recording subscription on the replication channel (`extend`).
    fn extend_for_replication(&mut self, r: &mut ReplicationSession) -> Result<(), (i64, String)> {
        let mut uri = ChannelUri::parse(&r.req.replication_channel)
            .map_err(|e| (GENERIC_ERROR, e.to_string()))?;
        let endpoint = uri.get("endpoint").map(str::to_string);
        uri.put("rejoin", "false");
        uri.put("session-id", r.replay_session_id.to_string());
        let multi_destination = r.is_multi_destination();
        if multi_destination {
            uri.remove("endpoint");
            if r.req.channel_tag_id != NULL_VALUE || r.req.subscription_tag_id != NULL_VALUE {
                uri.put(
                    "tags",
                    format!("{},{}", r.req.channel_tag_id, r.req.subscription_tag_id),
                );
            }
            uri.put("control-mode", "manual");
        }
        let channel = uri.to_string();
        let subscription_id = self.extend_recording_subscription(
            r.req.control_session_id,
            r.req.replication_id,
            r.dst_recording_id,
            r.replay_stream_id,
            SourceLocation::Remote,
            true,
            &channel,
        )?;
        r.recording_subscription_id = Some(subscription_id);
        if multi_destination {
            let destination =
                match endpoint {
                    Some(e) => format!("aeron:udp?endpoint={e}"),
                    None => return Err((
                        GENERIC_ERROR,
                        "replication channel requires an endpoint for a live or tagged replication"
                            .into(),
                    )),
                };
            self.add_recording_destination(r, &destination)?;
            r.replay_destination = Some(destination);
        }
        Ok(())
    }

    fn add_recording_destination(
        &mut self,
        r: &ReplicationSession,
        destination: &str,
    ) -> Result<(), (i64, String)> {
        let id = r.recording_subscription_id;
        let sub = self
            .recording_subscriptions
            .iter()
            .find(|s| Some(s.subscription_id) == id)
            .ok_or_else(|| (GENERIC_ERROR, "recording subscription closed".to_string()))?;
        self.aeron
            .add_receive_destination(&sub.subscription, destination)
            .map_err(|e| (GENERIC_ERROR, format!("add destination {destination}: {e}")))
    }

    fn remove_recording_destination(&mut self, r: &ReplicationSession, destination: &str) {
        let id = r.recording_subscription_id;
        if let Some(sub) = self
            .recording_subscriptions
            .iter()
            .find(|s| Some(s.subscription_id) == id)
        {
            let _ = self
                .aeron
                .remove_receive_destination(&sub.subscription, destination);
        }
    }

    /// Bound address of the replication's replay transport.
    fn recording_resolved_endpoint(&self, r: &ReplicationSession) -> Option<String> {
        let id = r.recording_subscription_id?;
        let sub = self
            .recording_subscriptions
            .iter()
            .find(|s| s.subscription_id == id)?;
        sub.subscription.local_socket_addresses().into_iter().next()
    }

    /// Validates a replay request and starts a replay session (`startReplay`, Req 19.1-19.4).
    fn on_start_replay(&mut self, a: ReplayRequestArgs) {
        let (cs, corr) = (a.control_session_id, a.correlation_id);
        let error = |this: &mut Self, code: i64, message: String| {
            this.with_session(cs, |s| s.send_error(corr, code, &message));
        };
        let active = self.replay_sessions.iter().filter(|r| !r.is_done()).count();
        if active >= self.ctx.max_concurrent_replays {
            return error(
                self,
                MAX_REPLAYS,
                format!(
                    "max concurrent replays reached {}",
                    self.ctx.max_concurrent_replays
                ),
            );
        }
        let d = match self.catalog.descriptor(a.recording_id) {
            Ok(d) => d,
            Err(_) => {
                return error(
                    self,
                    UNKNOWN_RECORDING,
                    format!("unknown recording id: {}", a.recording_id),
                )
            }
        };
        // Limit: the bounding counter, else the live recording position.
        let limit = match a.limit_counter_id {
            Some(counter_id) => {
                let reader = self.aeron.counters_reader();
                match reader.counter_registration_id(counter_id) {
                    Ok(registration_id)
                        if reader.counter_state(counter_id).ok()
                            == Some(aeron_agrona::counters::RECORD_ALLOCATED) =>
                    {
                        ReplayLimit::Counter {
                            counter_id,
                            registration_id,
                        }
                    }
                    _ => {
                        return error(
                            self,
                            GENERIC_ERROR,
                            format!("unable to create replay limit counter id= {counter_id}"),
                        )
                    }
                }
            }
            None if self.active_position(d.recording_id).is_some() => {
                ReplayLimit::Recording(d.recording_id)
            }
            None => ReplayLimit::Stopped,
        };
        let limit_position = self.limit_value(limit).map(|l| l.position);

        let mut replay_position = d.start_position;
        if a.position != NULL_VALUE {
            if a.position & 31 != 0 {
                return error(
                    self,
                    GENERIC_ERROR,
                    format!(
                        "requested replay start position={} is not a multiple of FRAME_ALIGNMENT (32) for recording {}",
                        a.position, d.recording_id
                    ),
                );
            }
            if a.position < d.start_position {
                return error(
                    self,
                    INVALID_POSITION,
                    format!(
                        "requested replay start position={} is less than recording start position={} for recording {}",
                        a.position, d.start_position, d.recording_id
                    ),
                );
            }
            if d.stop_position != NULL_VALUE && a.position >= d.stop_position {
                return error(
                    self,
                    INVALID_POSITION,
                    format!(
                        "requested replay start position={} must be less than the limit position={} for recording {}",
                        a.position, d.stop_position, d.recording_id
                    ),
                );
            }
            replay_position = a.position;
        }
        let mut buffer_length = self.ctx.file_io_max_length;
        if a.file_io_max_length > 0 {
            if (a.file_io_max_length as i64) < d.mtu_length as i64 {
                return error(
                    self,
                    GENERIC_ERROR,
                    format!(
                        "fileIoMaxLength={} < mtuLength={}",
                        a.file_io_max_length, d.mtu_length
                    ),
                );
            }
            buffer_length = buffer_length.min(a.file_io_max_length as usize);
        }
        if buffer_length < d.mtu_length as usize {
            return error(
                self,
                GENERIC_ERROR,
                format!(
                    "replayBufferCapacity={buffer_length} < mtuLength={}",
                    d.mtu_length
                ),
            );
        }

        let (stop_position, max_length) = match limit_position {
            Some(limit_position) => {
                if replay_position > limit_position {
                    return error(
                        self,
                        INVALID_POSITION,
                        format!(
                            "requested replay start position={replay_position} must be less than the limit position={limit_position} for recording {}",
                            d.recording_id
                        ),
                    );
                }
                (limit_position, i64::MAX - replay_position)
            }
            None => (d.stop_position, d.stop_position - replay_position),
        };
        let replay_length = match a.length {
            REPLAY_ALL_AND_FOLLOW => max_length,
            REPLAY_ALL_AND_STOP => {
                let length = stop_position - replay_position;
                if length == 0 {
                    return error(
                        self,
                        EMPTY_RECORDING,
                        format!(
                            "when replaying and stopping the replay length must be non-zero, recordingId={}",
                            d.recording_id
                        ),
                    );
                }
                length
            }
            length => length.min(max_length),
        };
        if replay_length < 0 {
            return error(
                self,
                GENERIC_ERROR,
                format!(
                    "replay length must be positive: replayLength={replay_length}, length={}, stopPosition={stop_position}, replayPosition={replay_position} for recording {}",
                    a.length, d.recording_id
                ),
            );
        }

        let channel = match replay_channel(
            &a.replay_channel,
            replay_position,
            d.initial_term_id,
            d.term_buffer_length,
            d.mtu_length,
            self.ctx.replay_linger_timeout_ns,
        ) {
            Ok(c) => c,
            Err(e) => {
                return error(
                    self,
                    GENERIC_ERROR,
                    format!("failed to process replayChannel - {e}"),
                )
            }
        };
        let publication = match self
            .aeron
            .add_exclusive_publication(&channel, a.replay_stream_id)
        {
            Ok(p) => p,
            Err(e) => {
                return error(
                    self,
                    GENERIC_ERROR,
                    format!("failed to create replay publication - {e}"),
                )
            }
        };
        let replay_session_id = (self.replay_id << 32) | (publication.session_id() as u32 as i64);
        self.replay_id += 1;
        let params = ReplayParams {
            replay_session_id,
            control_session_id: cs,
            correlation_id: corr,
            recording_id: d.recording_id,
            replay_position,
            replay_length,
            start_position: d.start_position,
            stop_position,
            segment_length: d.segment_file_length as usize,
            term_length: d.term_buffer_length as usize,
            stream_id: d.stream_id,
            buffer_length,
            limit,
            connect_deadline_ms: self.now_ms() + self.ctx.connect_timeout_ms,
        };
        self.replay_sessions.push(ReplaySession::new(
            params,
            publication,
            &self.ctx.archive_dir,
        ));
    }

    /// Current value of a replay limit (`None` for a stopped recording).
    fn limit_value(&self, limit: ReplayLimit) -> Option<LimitValue> {
        match limit {
            ReplayLimit::Stopped => None,
            ReplayLimit::Recording(recording_id) => {
                Some(match self.active_position(recording_id) {
                    Some(position) => LimitValue {
                        position,
                        is_final: false,
                    },
                    None => LimitValue {
                        position: self
                            .catalog
                            .descriptor(recording_id)
                            .map(|d| d.stop_position)
                            .unwrap_or(NULL_VALUE),
                        is_final: true,
                    },
                })
            }
            ReplayLimit::Counter {
                counter_id,
                registration_id,
            } => {
                let reader = self.aeron.counters_reader();
                let alive = reader.counter_registration_id(counter_id).ok()
                    == Some(registration_id)
                    && reader.counter_state(counter_id).ok()
                        == Some(aeron_agrona::counters::RECORD_ALLOCATED);
                Some(LimitValue {
                    position: if alive {
                        reader.counter_value(counter_id).unwrap_or(NULL_VALUE)
                    } else {
                        NULL_VALUE
                    },
                    is_final: !alive,
                })
            }
        }
    }

    /// Runs replay sessions and reports their start and errors (Req 19.1-19.5).
    fn do_replays(&mut self, now_ms: i64) -> usize {
        let mut work = 0;
        let mut index = 0;
        while index < self.replay_sessions.len() {
            let limit = self.limit_value(self.replay_sessions[index].limit);
            let (w, event) = self.replay_sessions[index].do_work(now_ms, limit);
            work += w;
            let r = &self.replay_sessions[index];
            let (cs, corr, id) = (r.control_session_id, r.correlation_id, r.replay_session_id);
            if event == Some(ReplayEvent::Started) {
                self.with_session(cs, |s| s.send_ok(corr, id));
            }
            if self.replay_sessions[index].is_done() {
                let mut r = self.replay_sessions.remove(index);
                if let Some((code, message)) = r.error.take() {
                    self.with_session(cs, |s| s.send_error(corr, code, &message));
                }
                r.close();
                work += 1;
                continue;
            }
            index += 1;
        }
        work
    }

    fn position_response(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
        position: Option<i64>,
    ) {
        self.with_session(control_session_id, |s| match position {
            Some(p) => s.send_ok(correlation_id, p),
            None => s.send_recording_unknown(correlation_id, recording_id),
        });
    }

    /// Recording for segment operations: known and not replaying; may be active.
    fn recording_for_segments(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
    ) -> Option<RecordingDescriptorEntry> {
        match self.catalog.descriptor(recording_id) {
            Ok(d) if !self.is_replaying(recording_id) => Some(d),
            Ok(_) => {
                self.with_session(control_session_id, |s| {
                    s.send_error(
                        correlation_id,
                        GENERIC_ERROR,
                        &format!("recording {recording_id} has an active replay"),
                    )
                });
                None
            }
            Err(_) => {
                self.with_session(control_session_id, |s| {
                    s.send_error(
                        correlation_id,
                        UNKNOWN_RECORDING,
                        &format!("unknown recording id: {recording_id}"),
                    )
                });
                None
            }
        }
    }

    fn segment_base(&self, d: &RecordingDescriptorEntry, position: i64) -> i64 {
        crate::segment::segment_file_base_position(
            d.start_position,
            position,
            d.term_buffer_length as usize,
            d.segment_file_length as usize,
        )
    }

    /// Deletes the recording's segment files whose base position satisfies `pred`.
    fn delete_segments(&self, recording_id: i64, pred: impl Fn(i64) -> bool) -> usize {
        let mut count = 0;
        if let Ok(segments) = crate::segment::list_segments(&self.ctx.archive_dir, recording_id) {
            for (base, path) in segments {
                if pred(base) && std::fs::remove_file(path).is_ok() {
                    count += 1;
                }
            }
        }
        count
    }

    /// Moves the start position to a segment boundary (`DetachSegments`).
    fn detach(
        &mut self,
        d: &RecordingDescriptorEntry,
        new_start_position: i64,
    ) -> Result<(), String> {
        let end = self
            .active_position(d.recording_id)
            .unwrap_or(d.stop_position);
        let segment_base = self.segment_base(d, new_start_position);
        if new_start_position != segment_base {
            return Err(format!("invalid segment start: newStartPosition={new_start_position} is not a segment boundary"));
        }
        if new_start_position < d.start_position || (end != NULL_VALUE && new_start_position > end)
        {
            return Err(format!(
                "invalid detach: newStartPosition={new_start_position} outside startPosition={} stopPosition={end}",
                d.start_position
            ));
        }
        self.catalog
            .update_start_position(d.recording_id, new_start_position)
            .map_err(|e| e.to_string())
    }

    /// Truncates a stopped recording at `position` (`TruncateRecording`).
    fn truncate(&mut self, d: &RecordingDescriptorEntry, position: i64) -> Result<(), String> {
        if position < d.start_position || position > d.stop_position || position & 31 != 0 {
            return Err(format!(
                "invalid truncate position {position}: recording startPosition={} stopPosition={}",
                d.start_position, d.stop_position
            ));
        }
        let segment_length = d.segment_file_length as i64;
        if position == d.start_position {
            self.delete_segments(d.recording_id, |_| true);
        } else {
            let base = self.segment_base(d, position);
            self.delete_segments(d.recording_id, |b| b > base);
            // Erase the remainder of the segment holding the new stop position.
            let path = self
                .ctx
                .archive_dir
                .join(crate::segment::segment_file_name(d.recording_id, base));
            if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
                let offset = (position - base) as u64;
                file.set_len(offset).map_err(|e| e.to_string())?;
                file.set_len(segment_length as u64)
                    .map_err(|e| e.to_string())?;
            }
        }
        self.catalog
            .update_stop_position(d.recording_id, position)
            .map_err(|e| e.to_string())
    }

    /// Recorded position of an active recording.
    pub(crate) fn active_position(&self, recording_id: i64) -> Option<i64> {
        self.recording_sessions
            .iter()
            .find(|r| r.recording_id == recording_id)
            .map(|r| r.recorded_position())
    }

    fn subscribe_for_recording(
        &self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
    ) -> Result<(aeron_client::Subscription, String), String> {
        let uri =
            ChannelUri::parse(channel).map_err(|e| format!("invalid channel {channel}: {e}"))?;
        let stripped = strip_channel(&uri);
        let channel = if source_location == SourceLocation::Local && uri.is_udp() && !uri.is_spy() {
            format!("aeron-spy:{channel}")
        } else {
            channel.to_string()
        };
        let subscription = self
            .aeron
            .add_subscription(&channel, stream_id)
            .map_err(|e| e.to_string())?;
        Ok((subscription, stripped))
    }

    #[allow(clippy::too_many_arguments)]
    fn on_start_recording(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        channel: &str,
        target: RecordingTarget,
    ) {
        let result = self.start_recording_subscription(
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            auto_stop,
            channel,
            target,
        );
        self.with_session(control_session_id, |s| match result {
            Ok(subscription_id) => s.send_ok(correlation_id, subscription_id),
            Err((code, message)) => s.send_error(correlation_id, code, &message),
        });
    }

    /// Adds a recording subscription; signals go to `control_session_id` with
    /// `correlation_id`. Returns the subscription id or `(error code, message)`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_recording_subscription(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        channel: &str,
        target: RecordingTarget,
    ) -> Result<i64, (i64, String)> {
        if let Ok(uri) = ChannelUri::parse(channel) {
            let stripped = strip_channel(&uri);
            if self
                .recording_subscriptions
                .iter()
                .any(|r| r.stream_id == stream_id && r.stripped_channel == stripped)
            {
                return Err((
                    ACTIVE_SUBSCRIPTION,
                    format!("recording exists for streamId={stream_id} channel={channel}"),
                ));
            }
        }
        let (subscription, stripped) = self
            .subscribe_for_recording(channel, stream_id, source_location)
            .map_err(|e| (GENERIC_ERROR, e))?;
        let subscription_id = subscription.registration_id();
        self.recording_subscriptions.push(RecordingSubscription {
            subscription_id,
            subscription,
            stream_id,
            stripped_channel: stripped,
            original_channel: channel.to_string(),
            control_session_id,
            correlation_id,
            auto_stop,
            target,
            seen_images: Vec::new(),
        });
        Ok(subscription_id)
    }

    #[allow(clippy::too_many_arguments)]
    fn on_extend_recording(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        channel: &str,
    ) {
        let result = self.extend_recording_subscription(
            control_session_id,
            correlation_id,
            recording_id,
            stream_id,
            source_location,
            auto_stop,
            channel,
        );
        self.with_session(control_session_id, |s| match result {
            Ok(subscription_id) => s.send_ok(correlation_id, subscription_id),
            Err((code, message)) => s.send_error(correlation_id, code, &message),
        });
    }

    /// Validates and adds a subscription extending `recording_id` (`extendRecording`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn extend_recording_subscription(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        channel: &str,
    ) -> Result<i64, (i64, String)> {
        match self.catalog.descriptor(recording_id) {
            Err(_) => return Err((UNKNOWN_RECORDING, format!("unknown recording id: {recording_id}"))),
            Ok(d) if d.stream_id != stream_id => return Err((
                INVALID_EXTENSION,
                format!("cannot extend recording {recording_id} with streamId={stream_id} for existing streamId={}", d.stream_id),
            )),
            Ok(_) if self.active_position(recording_id).is_some() => return Err((
                ACTIVE_RECORDING,
                format!("cannot extend active recording {recording_id}"),
            )),
            Ok(_) => {}
        }
        self.start_recording_subscription(
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            auto_stop,
            channel,
            RecordingTarget::Extend(recording_id),
        )
    }

    /// Starts recording sessions for new images of recording subscriptions (Req 17.1, 17.4).
    fn check_new_images(&mut self, now_ms: i64) -> usize {
        let mut work = 0;
        let mut started = Vec::new();
        for (index, r) in self.recording_subscriptions.iter_mut().enumerate() {
            for image in r.subscription.images().iter() {
                if !r.seen_images.contains(&image.correlation_id()) {
                    r.seen_images.push(image.correlation_id());
                    started.push((index, Arc::clone(image)));
                }
            }
        }
        for (index, image) in started {
            work += 1;
            if let Err(e) = self.start_session(index, image, now_ms) {
                let r = &self.recording_subscriptions[index];
                let (cs, corr) = (r.control_session_id, r.correlation_id);
                self.with_session(cs, |s| s.send_error(corr, GENERIC_ERROR, &e));
            }
        }
        work
    }

    fn start_session(
        &mut self,
        index: usize,
        image: Arc<aeron_client::ClientImage>,
        now_ms: i64,
    ) -> Result<(), String> {
        let r = &self.recording_subscriptions[index];
        let term_length = image.term_buffer_length();
        let segment_length = segment_length_for(self.ctx.segment_file_length, term_length);
        let join_position = image.join_position();
        let (recording_id, start_position, signal) = match r.target {
            RecordingTarget::New => {
                let recording_id = self
                    .catalog
                    .add_new_recording(RecordingDescriptorEntry {
                        recording_id: 0,
                        start_timestamp: now_ms,
                        stop_timestamp: NULL_VALUE,
                        start_position: join_position,
                        stop_position: NULL_VALUE,
                        initial_term_id: image.initial_term_id(),
                        segment_file_length: segment_length as i32,
                        term_buffer_length: term_length as i32,
                        mtu_length: image.mtu_length(),
                        session_id: image.session_id(),
                        stream_id: r.stream_id,
                        stripped_channel: r.stripped_channel.clone(),
                        original_channel: r.original_channel.clone(),
                        source_identity: image.source_identity().to_string(),
                    })
                    .map_err(|e| e.to_string())?;
                (recording_id, join_position, RecordingSignal::Start)
            }
            RecordingTarget::Extend(recording_id) => {
                if self
                    .recording_sessions
                    .iter()
                    .any(|s| s.recording_id == recording_id)
                {
                    return Ok(());
                }
                let d = self
                    .catalog
                    .descriptor(recording_id)
                    .map_err(|e| e.to_string())?;
                if d.term_buffer_length as usize != term_length
                    || d.mtu_length != image.mtu_length()
                    || d.initial_term_id != image.initial_term_id()
                    || d.stop_position != join_position
                {
                    return Err(format!(
                        "cannot extend recording {recording_id}: image termLength={term_length} mtu={} initialTermId={} joinPosition={join_position} does not match termLength={} mtu={} initialTermId={} stopPosition={}",
                        image.mtu_length(),
                        image.initial_term_id(),
                        d.term_buffer_length,
                        d.mtu_length,
                        d.initial_term_id,
                        d.stop_position
                    ));
                }
                self.catalog
                    .extend(recording_id)
                    .map_err(|e| e.to_string())?;
                (recording_id, d.start_position, RecordingSignal::Extend)
            }
        };
        let r = &self.recording_subscriptions[index];
        let (counter, registration_id) = allocate_position_counter(
            &self.aeron,
            self.archive_id,
            recording_id,
            image.session_id(),
            r.stream_id,
            &r.stripped_channel,
            image.source_identity(),
        )
        .map_err(|e| e.to_string())?;
        counter.set_ordered(join_position);
        let writer = RecordingWriter::new(
            &self.ctx.archive_dir,
            recording_id,
            start_position,
            join_position,
            term_length,
            segment_length,
            self.ctx.file_sync_level,
        );
        let (cs, corr, subscription_id, auto_stop) = (
            r.control_session_id,
            r.correlation_id,
            r.subscription_id,
            r.auto_stop,
        );
        self.recording_sessions.push(RecordingSession {
            recording_id,
            subscription_id,
            control_session_id: cs,
            correlation_id: corr,
            image,
            writer,
            position: counter,
            position_registration_id: registration_id,
            auto_stop,
            stopped: false,
            error: None,
        });
        self.with_session(cs, |s| {
            s.send_signal(corr, recording_id, subscription_id, join_position, signal)
        });
        Ok(())
    }

    /// Records active sessions and finishes those whose image is done (Req 17.3, 17.7).
    fn do_recordings(&mut self, now_ms: i64) -> usize {
        let mut work = 0;
        let max = self.ctx.file_io_max_length;
        for session in &mut self.recording_sessions {
            work += session.record(max);
        }
        let subscriptions: Vec<i64> = self
            .recording_subscriptions
            .iter()
            .map(|r| r.subscription_id)
            .collect();
        let mut index = 0;
        while index < self.recording_sessions.len() {
            let session = &self.recording_sessions[index];
            let subscription_gone = !subscriptions.contains(&session.subscription_id);
            if session.stopped || session.is_image_done() || subscription_gone {
                let mut session = self.recording_sessions.remove(index);
                self.finish_session(&mut session, now_ms);
                work += 1;
                continue;
            }
            index += 1;
        }
        work
    }

    fn finish_session(&mut self, session: &mut RecordingSession, now_ms: i64) {
        let _ = session.writer.close();
        let stop_position = session.recorded_position();
        let _ = self
            .catalog
            .record_stop(session.recording_id, stop_position, now_ms);
        let _ = self.aeron.remove_counter(session.position_registration_id);
        let (cs, corr) = (session.control_session_id, session.correlation_id);
        let (recording_id, subscription_id) = (session.recording_id, session.subscription_id);
        if let Some(error) = session.error.take() {
            self.with_session(cs, |s| s.send_error(corr, GENERIC_ERROR, &error));
        }
        self.with_session(cs, |s| {
            s.send_signal(
                corr,
                recording_id,
                subscription_id,
                stop_position,
                RecordingSignal::Stop,
            )
        });
        if session.auto_stop {
            self.recording_subscriptions
                .retain(|r| r.subscription_id != subscription_id);
        }
    }

    fn do_sessions(&mut self, now_ms: i64) -> usize {
        let mut work = 0;
        for session in &mut self.sessions {
            work += session.do_work(&self.aeron, self.authenticator.as_mut(), now_ms);
        }
        self.sessions.retain_mut(|s| {
            if s.is_done() {
                s.close();
                false
            } else {
                true
            }
        });
        work
    }

    /// One duty cycle.
    pub fn do_work_at(&mut self, now_ms: i64) -> usize {
        let mut work = self.poll_control();
        work += self.check_new_images(now_ms);
        work += self.do_recordings(now_ms);
        work += self.do_replays(now_ms);
        work += self.do_replications(now_ms);
        work += self.do_sessions(now_ms);
        if now_ms >= self.mark_deadline_ms {
            self.mark_deadline_ms = now_ms + 1_000;
            let _ = self.mark_file.update_activity_timestamp(now_ms);
        }
        work
    }

    /// Releases resources (`ArchiveConductor.onClose`).
    pub fn close(&mut self) {
        let now_ms = self.now_ms();
        let mut sessions = std::mem::take(&mut self.recording_sessions);
        for session in &mut sessions {
            session.record(self.ctx.file_io_max_length);
            self.finish_session(session, now_ms);
        }
        self.recording_subscriptions.clear();
        let mut replications = std::mem::take(&mut self.replication_sessions);
        for r in &mut replications {
            r.state = ReplicationState::Done;
            self.close_replication(r);
        }
        for replay in &mut self.replay_sessions {
            replay.close();
        }
        self.replay_sessions.clear();
        for session in &mut self.sessions {
            session.abort("archive closed");
            session.close();
        }
        self.sessions.clear();
        let _ = self.catalog.sync();
        let _ = self.mark_file.signal_terminated();
    }
}

/// `AeronArchive.REPLAY_ALL_AND_FOLLOW` (`NULL_LENGTH`).
const REPLAY_ALL_AND_FOLLOW: i64 = NULL_VALUE;
/// `AeronArchive.REPLAY_ALL_AND_STOP`.
const REPLAY_ALL_AND_STOP: i64 = -2;

/// Fields of the replicate request variants.
struct ReplicateArgs {
    control_session_id: i64,
    correlation_id: i64,
    src_recording_id: i64,
    dst_recording_id: i64,
    stop_position: i64,
    channel_tag_id: i64,
    subscription_tag_id: i64,
    src_control_stream_id: i32,
    src_control_channel: String,
    live_destination: String,
    replication_channel: String,
    file_io_max_length: i32,
    replication_session_id: i32,
    encoded_credentials: Vec<u8>,
    src_response_channel: String,
}

/// Fields shared by ReplayRequest and BoundedReplayRequest.
struct ReplayRequestArgs {
    control_session_id: i64,
    correlation_id: i64,
    recording_id: i64,
    position: i64,
    length: i64,
    limit_counter_id: Option<i32>,
    file_io_max_length: i32,
    replay_stream_id: i32,
    replay_channel: String,
}

/// The replay publication channel: the request channel with the recording's initial
/// position, term length and MTU (`strippedChannelBuilder(...).initialPosition(...)`), and the
/// replay linger unless the request sets one.
pub(crate) fn replay_channel(
    channel: &str,
    position: i64,
    initial_term_id: i32,
    term_length: i32,
    mtu_length: i32,
    linger_ns: i64,
) -> Result<String, aeron_protocol::UriError> {
    use aeron_protocol::uri::param;
    let mut uri = ChannelUri::parse(channel)?;
    let bits = term_length.trailing_zeros();
    let term_id = initial_term_id.wrapping_add((position >> bits) as i32);
    let term_offset = position & (term_length as i64 - 1);
    uri.put(param::INITIAL_TERM_ID, initial_term_id.to_string());
    uri.put(param::TERM_ID, term_id.to_string());
    uri.put(param::TERM_OFFSET, term_offset.to_string());
    uri.put(param::TERM_LENGTH, term_length.to_string());
    uri.put(param::MTU_LENGTH, mtu_length.to_string());
    if !uri.contains_key(param::LINGER) {
        uri.put(param::LINGER, linger_ns.to_string());
    }
    Ok(uri.to_string())
}

/// Control session and correlation ids of a request.
pub(crate) fn request_ids(message: &Message) -> (i64, i64) {
    macro_rules! ids {
        ($($v:ident),*) => {
            match message {
                $(Message::$v(m) => (m.control_session_id, m.correlation_id),)*
                _ => (-1, -1),
            }
        };
    }
    ids!(
        StartRecordingRequest,
        StartRecordingRequest2,
        StopRecordingRequest,
        StopRecordingSubscriptionRequest,
        StopRecordingByIdentityRequest,
        ReplayRequest,
        BoundedReplayRequest,
        StopReplayRequest,
        StopAllReplaysRequest,
        ListRecordingsRequest,
        ListRecordingsForUriRequest,
        ListRecordingRequest,
        ExtendRecordingRequest,
        ExtendRecordingRequest2,
        RecordingPositionRequest,
        TruncateRecordingRequest,
        StopPositionRequest,
        StartPositionRequest,
        MaxRecordedPositionRequest,
        FindLastMatchingRecordingRequest,
        ListRecordingSubscriptionsRequest,
        PurgeRecordingRequest,
        DetachSegmentsRequest,
        DeleteDetachedSegmentsRequest,
        PurgeSegmentsRequest,
        AttachSegmentsRequest,
        MigrateSegmentsRequest,
        ReplicateRequest,
        ReplicateRequest2,
        TaggedReplicateRequest,
        StopReplicationRequest,
        ReplayTokenRequest,
        UpdateChannelRequest
    )
}

impl Agent for ArchiveConductor {
    fn do_work(&mut self) -> AgentResult<i32> {
        if self.aeron.is_closed() {
            return Err(AgentError::Terminated);
        }
        let now_ms = self.now_ms();
        Ok(self.do_work_at(now_ms).min(i32::MAX as usize) as i32)
    }

    fn on_close(&mut self) {
        self.close();
    }

    fn role_name(&self) -> &str {
        "archive-conductor"
    }
}
