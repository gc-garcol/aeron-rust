//! Client conductor (`io.aeron.ClientConductor` at 1.53.0), Req 8.2-8.5, 15.5.
//!
//! Sends commands through the to-driver ring buffer, consumes driver responses from the
//! to-clients broadcast buffer, keeps the client heartbeat counter fresh, detects driver
//! timeouts and maintains subscription image lists.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use aeron_agrona::ring_buffer::descriptor::{CONSUMER_HEARTBEAT_OFFSET, TRAILER_LENGTH};
use aeron_agrona::{
    AtomicCounter, BroadcastReceiver, CopyBroadcastReceiver, CountersReader, EpochClock,
    ManyToOneRingBuffer, RingBuffer, SystemEpochClock,
};
use aeron_protocol::cnc::{CncError, CncFile, CncView, CNC_FILE};
use aeron_protocol::command::*;
use aeron_protocol::counter_types::DRIVER_HEARTBEAT_TYPE_ID;
use aeron_protocol::logbuffer::LogBuffers;

use crate::context::Context;
use crate::error::{AeronError, AeronResult};
use crate::image::Image;
use crate::subscription::{ClientImage, SubscriptionState};

/// Result of a command awaited by the conductor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommandResponse {
    PublicationReady {
        registration_id: i64,
        session_id: i32,
        stream_id: i32,
        publication_limit_counter_id: i32,
        channel_status_indicator_id: i32,
        log_file_name: String,
        exclusive: bool,
    },
    SubscriptionReady {
        channel_status_indicator_id: i32,
    },
    OperationSuccess,
    CounterReady {
        counter_id: i32,
    },
    Error {
        code: ErrorCode,
        message: String,
    },
}

/// The client conductor. Not thread-safe by itself; [`crate::Aeron`] wraps it in a mutex.
pub struct ClientConductor {
    ctx: Context,
    client_id: i64,
    to_driver: ManyToOneRingBuffer<'static>,
    to_clients: CopyBroadcastReceiver<'static>,
    counters: CountersReader<'static>,
    driver_heartbeat_index: usize,
    heartbeat: Option<AtomicCounter<'static>>,
    responses: HashMap<i64, CommandResponse>,
    awaited: std::collections::HashSet<i64>,
    subscriptions: HashMap<i64, Arc<SubscriptionState>>,
    log_buffers: HashMap<String, Weak<LogBuffers>>,
    time_of_last_keepalive: Instant,
    time_of_last_service: Instant,
    epoch_clock: SystemEpochClock,
    is_closed: bool,
    closed_flag: Arc<AtomicBool>,
    closed_reason: Option<AeronError>,
    // Last: owns the mapping behind the 'static views above.
    cnc: Arc<CncFile>,
}

impl std::fmt::Debug for ClientConductor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConductor")
            .field("client_id", &self.client_id)
            .field("subscriptions", &self.subscriptions.len())
            .field("is_closed", &self.is_closed)
            .finish_non_exhaustive()
    }
}

fn map_cnc_error(e: CncError) -> AeronError {
    match e {
        CncError::VersionMismatch { app, file } => {
            AeronError::CncVersionMismatch(format!("app={app} file={file}"))
        }
        other => AeronError::Cnc(other.to_string()),
    }
}

impl ClientConductor {
    /// Connects to the driver: waits for an initialised CnC file, checks its version and the
    /// driver heartbeat within the driver timeout.
    pub fn connect(ctx: Context) -> AeronResult<Self> {
        let deadline = Instant::now() + ctx.driver_timeout;
        let path = ctx.aeron_dir.join(CNC_FILE);
        let cnc = loop {
            match CncFile::open(&path) {
                Ok(cnc) => break cnc,
                Err(CncError::VersionMismatch { app, file }) => {
                    return Err(AeronError::CncVersionMismatch(format!(
                        "app={app} file={file}"
                    )))
                }
                Err(e) => {
                    if Instant::now() > deadline {
                        return Err(AeronError::DriverTimeout(format!(
                            "CnC file not created or initialised: {} ({e})",
                            path.display()
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(16));
                }
            }
        };
        let cnc = Arc::new(cnc);
        // SAFETY: `cnc` is stored in the conductor (last field) and in every image/publication
        // that keeps a view derived from this one.
        let view: CncView<'static> = unsafe { cnc.detached_view() };

        let to_driver_buffer = view.to_driver_buffer().map_err(map_cnc_error)?;
        let to_driver = ManyToOneRingBuffer::new(to_driver_buffer)
            .map_err(|e| AeronError::Cnc(e.to_string()))?;
        let driver_heartbeat_index =
            to_driver_buffer.capacity() - TRAILER_LENGTH + CONSUMER_HEARTBEAT_OFFSET;

        let epoch_clock = SystemEpochClock;
        loop {
            let heartbeat = to_driver.consumer_heartbeat_time();
            if heartbeat != 0
                && epoch_clock.time() <= heartbeat + ctx.driver_timeout.as_millis() as i64
            {
                break;
            }
            if Instant::now() > deadline {
                return Err(AeronError::DriverTimeout(
                    "no driver heartbeat detected".into(),
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }

        let to_clients = CopyBroadcastReceiver::new(
            BroadcastReceiver::new(view.to_clients_buffer().map_err(map_cnc_error)?)
                .map_err(|e| AeronError::Cnc(e.to_string()))?,
        );
        let counters = CountersReader::new(
            view.counters_metadata_buffer().map_err(map_cnc_error)?,
            view.counters_values_buffer().map_err(map_cnc_error)?,
        )
        .map_err(|e| AeronError::Cnc(e.to_string()))?;
        let client_id = to_driver.next_correlation_id();
        let now = Instant::now();
        Ok(Self {
            ctx,
            client_id,
            to_driver,
            to_clients,
            counters,
            driver_heartbeat_index,
            heartbeat: None,
            responses: HashMap::new(),
            awaited: std::collections::HashSet::new(),
            subscriptions: HashMap::new(),
            log_buffers: HashMap::new(),
            time_of_last_keepalive: now,
            time_of_last_service: now,
            epoch_clock,
            is_closed: false,
            closed_flag: Arc::new(AtomicBool::new(false)),
            closed_reason: None,
            cnc,
        })
    }

    /// Client id assigned at connect.
    pub fn client_id(&self) -> i64 {
        self.client_id
    }

    /// Context.
    pub fn context(&self) -> &Context {
        &self.ctx
    }

    /// Counters in the CnC file.
    pub fn counters(&self) -> CountersReader<'static> {
        self.counters
    }

    /// Shared handle on the CnC mapping.
    pub(crate) fn cnc(&self) -> &Arc<CncFile> {
        &self.cnc
    }

    /// `true` after close or termination.
    pub fn is_closed(&self) -> bool {
        self.is_closed
    }

    /// Flag set when the client closes or terminates, readable without the conductor lock.
    pub(crate) fn closed_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.closed_flag)
    }

    fn check_open(&self) -> AeronResult<()> {
        if self.is_closed {
            return Err(self.closed_reason.clone().unwrap_or(AeronError::Closed));
        }
        Ok(())
    }

    /// Next correlation id from the driver's shared counter.
    pub fn next_correlation_id(&self) -> i64 {
        self.to_driver.next_correlation_id()
    }

    /// Writes a command to the driver.
    pub(crate) fn send<'m, M: ControlMessage<'m>>(
        &self,
        msg_type_id: i32,
        message: &M,
    ) -> AeronResult<()> {
        self.check_open()?;
        let bytes = message.to_vec();
        let deadline = Instant::now() + self.ctx.driver_timeout;
        loop {
            match self.to_driver.write(msg_type_id, &bytes) {
                Ok(true) => return Ok(()),
                Ok(false) if Instant::now() < deadline => std::thread::yield_now(),
                Ok(false) => {
                    return Err(AeronError::DriverTimeout(
                        "could not write to driver command buffer".into(),
                    ))
                }
                Err(e) => return Err(AeronError::Conductor(e.to_string())),
            }
        }
    }

    /// One duty cycle: driver responses and timeouts. Returns the work count.
    pub fn do_work(&mut self) -> usize {
        if self.is_closed {
            return 0;
        }
        let mut work = self.process_responses();
        work += self.check_timeouts();
        work
    }

    fn process_responses(&mut self) -> usize {
        let mut messages = Vec::new();
        let mut lapped = false;
        loop {
            match self
                .to_clients
                .receive(|t, m| messages.push((t, m.to_vec())))
            {
                Ok(0) => break,
                Ok(_) => {}
                Err(_) => {
                    lapped = true;
                    break;
                }
            }
        }
        if lapped {
            (self.ctx.error_handler)(&AeronError::Conductor(
                "unable to keep up with driver broadcast".into(),
            ));
        }
        let count = messages.len();
        for (msg_type_id, msg) in messages {
            self.on_response(msg_type_id, &msg);
        }
        count
    }

    fn record(&mut self, correlation_id: i64, response: CommandResponse) {
        if self.awaited.remove(&correlation_id) {
            self.responses.insert(correlation_id, response);
        }
    }

    fn on_response(&mut self, msg_type_id: i32, msg: &[u8]) {
        match msg_type_id {
            event::ON_ERROR => {
                if let Ok(r) = ErrorResponse::decode(msg) {
                    self.record(
                        r.offending_command_correlation_id,
                        CommandResponse::Error {
                            code: r.code(),
                            message: r.error_message.to_string(),
                        },
                    );
                }
            }
            event::ON_PUBLICATION_READY | event::ON_EXCLUSIVE_PUBLICATION_READY => {
                if let Ok(r) = PublicationBuffersReady::decode(msg) {
                    self.record(
                        r.correlation_id,
                        CommandResponse::PublicationReady {
                            registration_id: r.registration_id,
                            session_id: r.session_id,
                            stream_id: r.stream_id,
                            publication_limit_counter_id: r.publication_limit_counter_id,
                            channel_status_indicator_id: r.channel_status_indicator_id,
                            log_file_name: r.log_file_name.to_string(),
                            exclusive: msg_type_id == event::ON_EXCLUSIVE_PUBLICATION_READY,
                        },
                    );
                }
            }
            event::ON_SUBSCRIPTION_READY => {
                if let Ok(r) = SubscriptionReady::decode(msg) {
                    if let Some(sub) = self.subscriptions.get(&r.correlation_id) {
                        sub.channel_status_id
                            .store(r.channel_status_indicator_id, Ordering::Release);
                    }
                    self.record(
                        r.correlation_id,
                        CommandResponse::SubscriptionReady {
                            channel_status_indicator_id: r.channel_status_indicator_id,
                        },
                    );
                }
            }
            event::ON_OPERATION_SUCCESS => {
                if let Ok(r) = OperationSucceeded::decode(msg) {
                    self.record(r.correlation_id, CommandResponse::OperationSuccess);
                }
            }
            event::ON_COUNTER_READY => {
                if let Ok(r) = CounterUpdate::decode(msg) {
                    self.record(
                        r.correlation_id,
                        CommandResponse::CounterReady {
                            counter_id: r.counter_id,
                        },
                    );
                }
            }
            event::ON_AVAILABLE_IMAGE => {
                if let Ok(r) = ImageBuffersReady::decode(msg) {
                    self.on_available_image(&r);
                }
            }
            event::ON_UNAVAILABLE_IMAGE => {
                if let Ok(r) = ImageMessage::decode(msg) {
                    self.on_unavailable_image(r.correlation_id, r.subscription_registration_id);
                }
            }
            event::ON_CLIENT_TIMEOUT => {
                if let Ok(r) = ClientTimeout::decode(msg) {
                    if r.client_id == self.client_id {
                        self.terminate(AeronError::ClientTimeout);
                    }
                }
            }
            _ => {}
        }
    }

    /// Maps (or reuses) the log buffers for `log_file_name`.
    pub(crate) fn log_buffers(&mut self, log_file_name: &str) -> AeronResult<Arc<LogBuffers>> {
        if let Some(existing) = self.log_buffers.get(log_file_name).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        let logs = Arc::new(
            LogBuffers::open(log_file_name)
                .map_err(|e| AeronError::LogBuffer(format!("{log_file_name}: {e}")))?,
        );
        self.log_buffers.retain(|_, w| w.strong_count() > 0);
        self.log_buffers
            .insert(log_file_name.to_string(), Arc::downgrade(&logs));
        Ok(logs)
    }

    fn on_available_image(&mut self, r: &ImageBuffersReady<'_>) {
        let Some(sub) = self
            .subscriptions
            .get(&r.subscription_registration_id)
            .cloned()
        else {
            return;
        };
        if sub.closed.load(Ordering::Acquire) || sub.has_image(r.correlation_id) {
            return;
        }
        let logs = match self.log_buffers(r.log_file_name) {
            Ok(logs) => logs,
            Err(e) => {
                (self.ctx.error_handler)(&e);
                return;
            }
        };
        let position =
            match AtomicCounter::new(self.counters.values_buffer(), r.subscriber_position_id) {
                Ok(position) => position,
                Err(e) => {
                    (self.ctx.error_handler)(&AeronError::Conductor(e.to_string()));
                    return;
                }
            };
        // SAFETY: the view is backed by `logs`, which the `ClientImage` keeps alive.
        let log = unsafe { logs.detached_view() };
        let image = Image::new(
            log,
            position,
            r.session_id,
            r.correlation_id,
            r.subscription_registration_id,
            r.source_identity,
        );
        // SAFETY: `image` only references `logs` (log view) and `self.cnc` (position counter).
        let image = Arc::new(unsafe { ClientImage::new(image, logs, Arc::clone(&self.cnc)) });
        sub.add_image(Arc::clone(&image));
        if let Some(handler) = sub
            .available_image_handler
            .as_ref()
            .or(self.ctx.available_image_handler.as_ref())
        {
            handler(&image);
        }
    }

    fn on_unavailable_image(&mut self, correlation_id: i64, subscription_registration_id: i64) {
        let Some(sub) = self
            .subscriptions
            .get(&subscription_registration_id)
            .cloned()
        else {
            return;
        };
        if let Some(image) = sub.remove_image(correlation_id) {
            image.close();
            if let Some(handler) = sub
                .unavailable_image_handler
                .as_ref()
                .or(self.ctx.unavailable_image_handler.as_ref())
            {
                handler(&image);
            }
        }
    }

    fn driver_heartbeat_ms(&self) -> i64 {
        self.to_driver
            .buffer()
            .get_i64_volatile(self.driver_heartbeat_index)
            .unwrap_or(0)
    }

    fn check_timeouts(&mut self) -> usize {
        let now = Instant::now();
        if now.duration_since(self.time_of_last_service)
            < self.ctx.idle_sleep.min(self.ctx.keepalive_interval)
        {
            return 0;
        }
        self.time_of_last_service = now;
        if now.duration_since(self.time_of_last_keepalive) < self.ctx.keepalive_interval {
            return 0;
        }

        let now_ms = self.epoch_clock.time();
        let last_driver_keepalive_ms = self.driver_heartbeat_ms();
        let timeout_ms = self.ctx.driver_timeout.as_millis() as i64;
        if now_ms > last_driver_keepalive_ms + timeout_ms {
            let error = AeronError::DriverTimeout(format!(
                "MediaDriver ({}) keepalive: age={}ms > timeout={}ms",
                self.ctx.aeron_dir.display(),
                now_ms - last_driver_keepalive_ms,
                timeout_ms
            ));
            self.terminate(error);
            return 1;
        }

        match self.heartbeat {
            None => {
                if let Some(counter_id) = self.find_heartbeat_counter() {
                    if let Ok(counter) =
                        AtomicCounter::new(self.counters.values_buffer(), counter_id)
                    {
                        counter.set_ordered(now_ms);
                        self.heartbeat = Some(counter);
                    }
                }
            }
            Some(counter) => {
                if !self.is_heartbeat_active(counter.id()) {
                    self.terminate(AeronError::Conductor(format!(
                        "unexpected close of heartbeat timestamp counter: {}",
                        counter.id()
                    )));
                    return 1;
                }
                counter.set_ordered(now_ms);
            }
        }
        self.time_of_last_keepalive = now;
        1
    }

    fn find_heartbeat_counter(&self) -> Option<i32> {
        self.counters
            .find_by_type_id_and_registration_id(DRIVER_HEARTBEAT_TYPE_ID, self.client_id)
    }

    fn is_heartbeat_active(&self, counter_id: i32) -> bool {
        self.counters.counter_state(counter_id).ok()
            == Some(aeron_agrona::counters::RECORD_ALLOCATED)
            && self.counters.counter_type_id(counter_id).ok() == Some(DRIVER_HEARTBEAT_TYPE_ID)
            && self.counters.counter_registration_id(counter_id).ok() == Some(self.client_id)
    }

    /// Closes every resource and records `reason` (Req 8.5).
    pub(crate) fn terminate(&mut self, reason: AeronError) {
        if self.is_closed {
            return;
        }
        self.is_closed = true;
        self.closed_flag.store(true, Ordering::Release);
        (self.ctx.error_handler)(&reason);
        self.closed_reason = Some(reason);
        for sub in self.subscriptions.values() {
            for image in sub.close_all() {
                if let Some(handler) = sub
                    .unavailable_image_handler
                    .as_ref()
                    .or(self.ctx.unavailable_image_handler.as_ref())
                {
                    handler(&image);
                }
            }
        }
        self.subscriptions.clear();
    }

    /// Sends `CLIENT_CLOSE` and closes local resources.
    pub(crate) fn close(&mut self) {
        if self.is_closed {
            return;
        }
        let _ = self.send(
            event::CLIENT_CLOSE,
            &CorrelatedMessage {
                client_id: self.client_id,
                correlation_id: self.next_correlation_id(),
            },
        );
        self.is_closed = true;
        self.closed_flag.store(true, Ordering::Release);
        self.closed_reason = Some(AeronError::Closed);
        for sub in self.subscriptions.values() {
            sub.close_all();
        }
        self.subscriptions.clear();
    }

    /// Registers interest in the response to `correlation_id`.
    pub(crate) fn expect_response(&mut self, correlation_id: i64) {
        self.awaited.insert(correlation_id);
    }

    /// Takes the response for `correlation_id` if it has arrived.
    pub(crate) fn take_response(&mut self, correlation_id: i64) -> Option<CommandResponse> {
        self.responses.remove(&correlation_id)
    }

    /// Stops waiting for `correlation_id`.
    pub(crate) fn abandon_response(&mut self, correlation_id: i64) {
        self.awaited.remove(&correlation_id);
        self.responses.remove(&correlation_id);
    }

    /// Registers a subscription so images can be routed to it.
    pub(crate) fn register_subscription(&mut self, state: Arc<SubscriptionState>) {
        self.subscriptions.insert(state.registration_id, state);
    }

    /// Removes a subscription, closing its images.
    pub(crate) fn unregister_subscription(
        &mut self,
        registration_id: i64,
    ) -> Option<Arc<SubscriptionState>> {
        let state = self.subscriptions.remove(&registration_id)?;
        state.close_all();
        Some(state)
    }

    /// Error returned for operations after close.
    pub(crate) fn closed_error(&self) -> AeronError {
        self.closed_reason.clone().unwrap_or(AeronError::Closed)
    }
}
