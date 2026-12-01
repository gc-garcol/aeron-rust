//! Archive conductor (`io.aeron.archive.ArchiveConductor` at 1.53.0): polls the control
//! channels, manages control sessions and dispatches archive control requests (Req 20.1).

use std::sync::{Arc, Mutex};

use aeron_agrona::{Agent, AgentError, AgentResult, EpochClock, SystemEpochClock};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, Subscription};
use aeron_sbe::archive::Message;
use aeron_sbe::SbeError;

use crate::catalog::{Catalog, CatalogError};
use crate::context::{ArchiveContext, Authenticator};
use crate::control::{ControlSession, GENERIC_ERROR};
use crate::mark_file::ArchiveMarkFile;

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
        let catalog = Catalog::open(
            &ctx.archive_dir,
            ctx.catalog_capacity,
            None,
            ctx.catalog_file_sync_level,
        )?;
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
        self.with_session(control_session_id, |s| {
            s.send_error(
                correlation_id,
                GENERIC_ERROR,
                &format!("unsupported request templateId={}", message.template_id()),
            )
        });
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
        work += self.do_sessions(now_ms);
        if now_ms >= self.mark_deadline_ms {
            self.mark_deadline_ms = now_ms + 1_000;
            let _ = self.mark_file.update_activity_timestamp(now_ms);
        }
        work
    }

    /// Releases resources (`ArchiveConductor.onClose`).
    pub fn close(&mut self) {
        for session in &mut self.sessions {
            session.abort("archive closed");
            session.close();
        }
        self.sessions.clear();
        let _ = self.catalog.sync();
        let _ = self.mark_file.signal_terminated();
    }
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
