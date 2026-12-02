//! Driver conductor (`io.aeron.driver.DriverConductor` at 1.53.0): processes client commands
//! from the to-driver ring, manages IPC publications, subscriptions, counters and client
//! liveness, and broadcasts responses (Req 7.2, 8.6, 9.3-9.6, 11.1-11.3).

use std::path::PathBuf;
use std::sync::{mpsc, Arc};

use aeron_agrona::{
    Agent, AgentResult, AtomicCounter, BroadcastTransmitter, EpochClock, NanoClock, RingBuffer,
    SystemEpochClock, SystemNanoClock,
};
use aeron_protocol::command::{
    event, ClientTimeout, ControlMessage, CorrelatedMessage, CounterMessage, CounterUpdate,
    DestinationMessage, ErrorCode, ErrorResponse, ImageBuffersReady, ImageMessage,
    OperationSucceeded, PublicationBuffersReady, PublicationMessage, RemoveMessage,
    SubscriptionMessage, SubscriptionReady, TerminateDriverMessage,
};
use aeron_protocol::frame::data;
use aeron_protocol::logbuffer::{
    check_term_length, compute_position, index_by_term, pack_tail, position_bits_to_shift,
    LogBuffers, LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION, LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION,
    PARTITION_COUNT,
};
use aeron_protocol::uri::param;
use aeron_protocol::ChannelUri;

use crate::config::{parse_bool, parse_duration_ns, parse_size, validate_mtu_length, DriverConfig};
use crate::congestion_control;
use crate::driver_cnc::{DriverCnc, DriverStartError};
use crate::flow_control::{self, FlowControl};
use crate::ipc_publication::{
    IpcPublication, IpcPublicationParams, IpcPublicationState, IpcSubscriber, UntetheredEvent,
    UntetheredState,
};
use crate::loss_detector::{
    FeedbackDelayGenerator, LossDetector, OptimalMulticastDelayGenerator, StaticDelayGenerator,
};
use crate::network_publication::{NetworkPublication, PublicationShared, SenderPublication};
use crate::publication_image::{
    ImageShared, ImageSubscriber, PublicationImage, PublicationImageState, ReceiverImage,
};
use crate::receiver::{
    ConductorEvent, CreateImageRequest, ReceiveChannelEndpoint, Receiver, ReceiverCommand,
    ReceiverCounters,
};
use crate::retransmit_handler::RetransmitHandler;
use crate::sender::{
    Destinations, SendChannelEndpoint, SendFilter, Sender, SenderCommand, SenderCounters,
};
use crate::stream_counters::{self, channel_status};
use crate::system_counters;
use crate::termination::{validator_from_config, TerminationValidator};
use crate::udp_channel::{SocketDefaults, UdpChannel, UdpTransport};

/// Channel status indicator id when none is allocated (IPC).
pub const NO_ID_ALLOCATED: i32 = -1;
/// Source identity reported for IPC images.
pub const IPC_CHANNEL: &str = "aeron:ipc";
/// Max commands processed per duty cycle.
const COMMAND_LIMIT: usize = 10;

/// A failed command, reported to the client with `ON_ERROR` and recorded in the error log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandFailure {
    pub code: ErrorCode,
    pub message: String,
}

impl CommandFailure {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid_channel(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidChannel, message)
    }

    fn generic(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::GenericError, message)
    }
}

type CommandOutcome = Result<(), CommandFailure>;

/// Hook run once when a terminate-driver request is accepted.
pub type TerminationHook = Box<dyn FnMut() + Send>;

/// Broadcasts responses to clients.
struct ClientProxy {
    transmitter: BroadcastTransmitter<'static>,
}

impl ClientProxy {
    fn send<'m, M: ControlMessage<'m>>(&mut self, msg_type_id: i32, message: &M) {
        // Responses are small control messages well below the broadcast max message length.
        let _ = self.transmitter.transmit(msg_type_id, &message.to_vec());
    }

    fn on_error(&mut self, correlation_id: i64, code: ErrorCode, message: &str) {
        self.send(
            event::ON_ERROR,
            &ErrorResponse {
                offending_command_correlation_id: correlation_id,
                error_code: code.value(),
                error_message: message,
            },
        );
    }

    fn operation_succeeded(&mut self, correlation_id: i64) {
        self.send(
            event::ON_OPERATION_SUCCESS,
            &OperationSucceeded { correlation_id },
        );
    }

    fn on_counter_ready(&mut self, correlation_id: i64, counter_id: i32) {
        self.send(
            event::ON_COUNTER_READY,
            &CounterUpdate {
                correlation_id,
                counter_id,
            },
        );
    }

    fn on_unavailable_counter(&mut self, registration_id: i64, counter_id: i32) {
        self.send(
            event::ON_UNAVAILABLE_COUNTER,
            &CounterUpdate {
                correlation_id: registration_id,
                counter_id,
            },
        );
    }

    fn on_client_timeout(&mut self, client_id: i64) {
        self.send(event::ON_CLIENT_TIMEOUT, &ClientTimeout { client_id });
    }

    #[allow(clippy::too_many_arguments)]
    fn on_available_image(
        &mut self,
        correlation_id: i64,
        stream_id: i32,
        session_id: i32,
        subscription_registration_id: i64,
        position_counter_id: i32,
        log_file_name: &str,
        source_identity: &str,
    ) {
        self.send(
            event::ON_AVAILABLE_IMAGE,
            &ImageBuffersReady {
                correlation_id,
                session_id,
                stream_id,
                subscription_registration_id,
                subscriber_position_id: position_counter_id,
                log_file_name,
                source_identity,
            },
        );
    }

    fn on_unavailable_image(
        &mut self,
        correlation_id: i64,
        subscription_registration_id: i64,
        stream_id: i32,
        channel: &str,
    ) {
        self.send(
            event::ON_UNAVAILABLE_IMAGE,
            &ImageMessage {
                correlation_id,
                subscription_registration_id,
                stream_id,
                channel,
            },
        );
    }
}

/// A connected client (`AeronClient`).
#[derive(Debug)]
struct AeronClient {
    client_id: i64,
    heartbeat: AtomicCounter<'static>,
    liveness_timeout_ms: i64,
    closed_by_command: bool,
    reached_end_of_life: bool,
}

/// A client's reference to a publication (`PublicationLink`).
#[derive(Debug)]
struct PublicationLink {
    registration_id: i64,
    client_id: i64,
    publication_registration_id: i64,
}

/// A client's subscription (`IpcSubscriptionLink`).
#[derive(Debug)]
struct SubscriptionLink {
    registration_id: i64,
    client_id: i64,
    stream_id: i32,
    channel: String,
    session_id: Option<i32>,
    tether: bool,
    rejoin: bool,
    /// Receive endpoint for UDP subscriptions, `None` for IPC.
    endpoint_id: Option<i64>,
}

impl SubscriptionLink {
    fn matches_image(&self, image: &PublicationImage) -> bool {
        self.endpoint_id == Some(image.endpoint_id)
            && image.stream_id == self.stream_id
            && self.session_id.is_none_or(|s| s == image.session_id)
    }

    fn matches(&self, publication: &IpcPublication) -> bool {
        self.endpoint_id.is_none()
            && publication.stream_id() == self.stream_id
            && self
                .session_id
                .is_none_or(|s| s == publication.session_id())
    }
}

/// A client-allocated counter (`CounterLink`).
#[derive(Debug)]
struct CounterLink {
    registration_id: i64,
    client_id: i64,
    counter_id: i32,
}

/// Resolved parameters of an add-publication command (`PublicationParams`).
#[derive(Debug, Clone)]
struct PublicationParams {
    term_length: usize,
    mtu_length: usize,
    session_id: Option<i32>,
    position: Option<(i32, i32, i32)>,
    linger_timeout_ns: i64,
    publication_window_length: usize,
    signal_eos: bool,
    sparse: bool,
    untethered_window_limit_timeout_ns: i64,
    untethered_linger_timeout_ns: i64,
    untethered_resting_timeout_ns: i64,
}

fn uri_param<T>(
    uri: &ChannelUri,
    key: &str,
    parse: impl Fn(&str, &str) -> Result<T, crate::config::ConfigError>,
) -> Result<Option<T>, CommandFailure> {
    uri.get(key)
        .map(|v| parse(key, v))
        .transpose()
        .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={uri}")))
}

fn uri_i32(uri: &ChannelUri, key: &str) -> Result<Option<i32>, CommandFailure> {
    uri.get(key)
        .map(|v| {
            v.trim().parse::<i32>().map_err(|_| {
                CommandFailure::invalid_channel(format!("invalid {key}={v}: channel={uri}"))
            })
        })
        .transpose()
}

/// A send channel endpoint as tracked by the conductor (the socket is owned by the sender).
#[derive(Debug)]
struct SendEndpointEntry {
    id: i64,
    channel: UdpChannel,
    ref_count: i32,
    status: AtomicCounter<'static>,
}

/// A receive channel endpoint as tracked by the conductor (the socket is owned by the receiver).
#[derive(Debug)]
struct ReceiveEndpointEntry {
    id: i64,
    channel: UdpChannel,
    ref_count: i32,
    status: AtomicCounter<'static>,
    /// `control-mode=manual`: transports come from receive destinations.
    multi_destination: bool,
    /// Bound transports: destination id, destination channel and local address counter.
    destinations: Vec<(i64, UdpChannel, AtomicCounter<'static>)>,
}

/// The driver conductor agent.
pub struct DriverConductor {
    config: DriverConfig,
    client_proxy: ClientProxy,
    clients: Vec<AeronClient>,
    publication_links: Vec<PublicationLink>,
    subscription_links: Vec<SubscriptionLink>,
    counter_links: Vec<CounterLink>,
    ipc_publications: Vec<IpcPublication>,
    network_publications: Vec<NetworkPublication>,
    send_endpoints: Vec<SendEndpointEntry>,
    sender_proxy: mpsc::Sender<SenderCommand>,
    /// Sender run inside the conductor duty cycle until taken by a threading mode.
    sender: Option<Sender>,
    receive_endpoints: Vec<ReceiveEndpointEntry>,
    images: Vec<PublicationImage>,
    receiver_proxy: mpsc::Sender<ReceiverCommand>,
    conductor_events: mpsc::Receiver<ConductorEvent>,
    /// Receiver run inside the conductor duty cycle until taken by a threading mode.
    receiver: Option<Receiver>,
    next_endpoint_id: i64,
    send_filter: Option<Arc<dyn SendFilter>>,
    next_session_id: i32,
    timer_check_deadline_ns: i64,
    nano_clock: Arc<dyn NanoClock + Send + Sync>,
    epoch_clock: Arc<dyn EpochClock + Send + Sync>,
    termination_validator: Box<dyn TerminationValidator>,
    termination_hook: Option<TerminationHook>,
    termination_requested: bool,
    publications_dir: PathBuf,
    // Last: owns the CnC mapping behind every 'static view above.
    cnc: DriverCnc,
}

impl std::fmt::Debug for DriverConductor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriverConductor")
            .field("clients", &self.clients.len())
            .field("ipc_publications", &self.ipc_publications.len())
            .field("subscriptions", &self.subscription_links.len())
            .finish_non_exhaustive()
    }
}

impl DriverConductor {
    /// Creates the CnC file and a conductor using the system clocks.
    pub fn new(config: DriverConfig) -> Result<Self, DriverStartError> {
        Self::with_clocks(
            config,
            Arc::new(SystemNanoClock),
            Arc::new(SystemEpochClock),
        )
    }

    /// Creates the CnC file and a conductor with explicit clocks (for deterministic tests).
    pub fn with_clocks(
        config: DriverConfig,
        nano_clock: Arc<dyn NanoClock + Send + Sync>,
        epoch_clock: Arc<dyn EpochClock + Send + Sync>,
    ) -> Result<Self, DriverStartError> {
        let cnc = DriverCnc::create(&config)?;
        cnc.heartbeat(epoch_clock.time());
        let transmitter = BroadcastTransmitter::new(cnc.view().to_clients_buffer()?)
            .map_err(|e| DriverStartError::Layout(e.to_string()))?;
        let publications_dir = config.aeron_dir.join("publications");
        std::fs::create_dir_all(&publications_dir)?;
        std::fs::create_dir_all(config.aeron_dir.join("images"))?;
        let termination_validator = validator_from_config(&config.termination_validator);
        let now_ns = nano_clock.nano_time();
        let (sender_proxy, sender_commands) = mpsc::channel();
        let sender = Sender::new(
            sender_commands,
            SenderCounters::new(cnc.system_counters()),
            Arc::clone(&nano_clock),
            config.send_to_status_poll_ratio,
            cnc.file(),
        );
        let (receiver_proxy, receiver_commands) = mpsc::channel();
        let (event_sender, conductor_events) = mpsc::channel();
        let receiver = Receiver::new(
            receiver_commands,
            event_sender,
            ReceiverCounters::new(cnc.system_counters()),
            Arc::clone(&nano_clock),
            cnc.file(),
        );
        Ok(Self {
            client_proxy: ClientProxy { transmitter },
            clients: Vec::new(),
            publication_links: Vec::new(),
            subscription_links: Vec::new(),
            counter_links: Vec::new(),
            ipc_publications: Vec::new(),
            network_publications: Vec::new(),
            send_endpoints: Vec::new(),
            sender_proxy,
            sender: Some(sender),
            receive_endpoints: Vec::new(),
            images: Vec::new(),
            receiver_proxy,
            conductor_events,
            receiver: Some(receiver),
            next_endpoint_id: 1,
            send_filter: None,
            next_session_id: initial_session_id(),
            timer_check_deadline_ns: now_ns + config.timer_interval_ns,
            nano_clock,
            epoch_clock,
            termination_validator,
            termination_hook: None,
            termination_requested: false,
            publications_dir,
            config,
            cnc,
        })
    }

    /// Driver configuration.
    pub fn config(&self) -> &DriverConfig {
        &self.config
    }

    /// Driver CnC resources.
    pub fn cnc(&self) -> &DriverCnc {
        &self.cnc
    }

    /// Replaces the termination validator (Req 9.7).
    pub fn set_termination_validator(&mut self, validator: impl TerminationValidator + 'static) {
        self.termination_validator = Box::new(validator);
    }

    /// Sets a hook run once when termination is accepted (upstream `terminationHook`).
    pub fn set_termination_hook(&mut self, hook: TerminationHook) {
        self.termination_hook = Some(hook);
    }

    /// `true` once a valid terminate-driver command was received.
    pub fn is_termination_requested(&self) -> bool {
        self.termination_requested
    }

    /// Number of live IPC publications (for tests and diagnostics).
    pub fn ipc_publication_count(&self) -> usize {
        self.ipc_publications.len()
    }

    /// IPC publication by registration id (for tests and diagnostics).
    pub fn ipc_publication(&self, registration_id: i64) -> Option<&IpcPublication> {
        self.ipc_publications
            .iter()
            .find(|p| p.registration_id() == registration_id)
    }

    /// Takes the sender agent out of the conductor so it can run on its own thread; without
    /// this the conductor runs the sender inside its own duty cycle.
    pub fn take_sender(&mut self) -> Option<Sender> {
        self.sender.take()
    }

    /// Routes datagrams of send channel endpoints created from now on through `filter`
    /// (network fault simulation).
    pub fn set_send_filter(&mut self, filter: Arc<dyn SendFilter>) {
        self.send_filter = Some(filter);
    }

    /// Takes the receiver agent out of the conductor so it can run on its own thread.
    pub fn take_receiver(&mut self) -> Option<Receiver> {
        self.receiver.take()
    }

    /// Number of network images (for tests and diagnostics).
    pub fn image_count(&self) -> usize {
        self.images.len()
    }

    /// Number of live network publications (for tests and diagnostics).
    pub fn network_publication_count(&self) -> usize {
        self.network_publications.len()
    }

    /// Network publication by registration id (for tests and diagnostics).
    pub fn network_publication(&self, registration_id: i64) -> Option<&NetworkPublication> {
        self.network_publications
            .iter()
            .find(|p| p.registration_id == registration_id)
    }

    /// Number of connected clients.
    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    fn record_error(&self, message: &str) {
        self.cnc
            .system_counters()
            .get(system_counters::ERRORS)
            .increment();
        self.cnc.error_log().record_message(message);
    }

    // ---------------------------------------------------------------------------------------
    // Command processing
    // ---------------------------------------------------------------------------------------

    fn process_commands(&mut self) -> usize {
        let ring = *self.cnc.to_driver();
        let mut commands = Vec::new();
        ring.read(
            |msg_type_id, msg| commands.push((msg_type_id, msg.to_vec())),
            COMMAND_LIMIT,
        );
        for (msg_type_id, msg) in &commands {
            self.on_command(*msg_type_id, msg);
        }
        commands.len()
    }

    /// Processes one command message (exposed for tests and the invoker).
    pub fn on_command(&mut self, msg_type_id: i32, msg: &[u8]) {
        let correlation_id = CorrelatedMessage::decode(msg)
            .map(|m| m.correlation_id)
            .unwrap_or(-1);
        if let Err(failure) = self.dispatch(msg_type_id, msg) {
            if failure.code != ErrorCode::ResourceTemporarilyUnavailable {
                self.record_error(&failure.message);
            }
            self.client_proxy
                .on_error(correlation_id, failure.code, &failure.message);
        }
    }

    fn dispatch(&mut self, msg_type_id: i32, msg: &[u8]) -> CommandOutcome {
        let malformed = |e: aeron_protocol::command::CommandError| {
            CommandFailure::new(
                ErrorCode::MalformedCommand,
                format!("command={msg_type_id} {e}"),
            )
        };
        match msg_type_id {
            event::ADD_PUBLICATION | event::ADD_EXCLUSIVE_PUBLICATION => {
                let m = PublicationMessage::decode(msg).map_err(malformed)?;
                self.on_add_publication(
                    m.channel,
                    m.stream_id,
                    m.correlation_id,
                    m.client_id,
                    msg_type_id == event::ADD_EXCLUSIVE_PUBLICATION,
                )
            }
            event::REMOVE_PUBLICATION => {
                let m = RemoveMessage::decode(msg).map_err(malformed)?;
                self.on_remove_publication(m.registration_id, m.correlation_id, m.revoke())
            }
            event::ADD_SUBSCRIPTION => {
                let m = SubscriptionMessage::decode(msg).map_err(malformed)?;
                self.on_add_subscription(m.channel, m.stream_id, m.correlation_id, m.client_id)
            }
            event::REMOVE_SUBSCRIPTION => {
                let m = RemoveMessage::decode(msg).map_err(malformed)?;
                self.on_remove_subscription(m.registration_id, m.correlation_id)
            }
            event::CLIENT_KEEPALIVE => {
                let m = CorrelatedMessage::decode(msg).map_err(malformed)?;
                self.on_client_keepalive(m.client_id);
                Ok(())
            }
            event::CLIENT_CLOSE => {
                let m = CorrelatedMessage::decode(msg).map_err(malformed)?;
                self.on_client_close(m.client_id);
                Ok(())
            }
            event::ADD_COUNTER => {
                let m = CounterMessage::decode(msg).map_err(malformed)?;
                self.on_add_counter(m.type_id, m.key, m.label, m.correlation_id, m.client_id)
            }
            event::REMOVE_COUNTER => {
                let m = RemoveMessage::decode(msg).map_err(malformed)?;
                self.on_remove_counter(m.registration_id, m.correlation_id)
            }
            event::ADD_DESTINATION => {
                let m = DestinationMessage::decode(msg).map_err(malformed)?;
                self.on_add_send_destination(
                    m.registration_correlation_id,
                    m.channel,
                    m.correlation_id,
                )
            }
            event::REMOVE_DESTINATION => {
                let m = DestinationMessage::decode(msg).map_err(malformed)?;
                self.on_remove_send_destination(
                    m.registration_correlation_id,
                    m.channel,
                    m.correlation_id,
                )
            }
            event::REMOVE_DESTINATION_BY_ID => {
                // `DestinationByIdMessageFlyweight`: correlated header, resource registration
                // id, destination registration id.
                if msg.len() < 32 {
                    return Err(malformed(aeron_protocol::command::CommandError::Malformed(
                        format!("length {} < 32", msg.len()),
                    )));
                }
                let m = CorrelatedMessage::decode(msg).map_err(malformed)?;
                let resource = i64::from_le_bytes(msg[16..24].try_into().expect("8 bytes"));
                let destination = i64::from_le_bytes(msg[24..32].try_into().expect("8 bytes"));
                self.on_remove_send_destination_by_id(resource, destination, m.correlation_id)
            }
            event::ADD_RCV_DESTINATION => {
                let m = DestinationMessage::decode(msg).map_err(malformed)?;
                self.on_add_receive_destination(
                    m.registration_correlation_id,
                    m.channel,
                    m.correlation_id,
                )
            }
            event::REMOVE_RCV_DESTINATION => {
                let m = DestinationMessage::decode(msg).map_err(malformed)?;
                self.on_remove_receive_destination(
                    m.registration_correlation_id,
                    m.channel,
                    m.correlation_id,
                )
            }
            event::TERMINATE_DRIVER => {
                let m = TerminateDriverMessage::decode(msg).map_err(malformed)?;
                self.on_terminate_driver(m.token);
                Ok(())
            }
            other => Err(CommandFailure::new(
                ErrorCode::UnknownCommandTypeId,
                format!("command typeId={other}"),
            )),
        }
    }

    fn get_or_add_client(&mut self, client_id: i64) -> Result<(), CommandFailure> {
        if self.clients.iter().any(|c| c.client_id == client_id) {
            return Ok(());
        }
        let heartbeat = stream_counters::allocate_client_heartbeat(self.cnc.counters(), client_id)
            .map_err(|e| CommandFailure::generic(e.to_string()))?;
        heartbeat.set_ordered(self.epoch_clock.time());
        self.clients.push(AeronClient {
            client_id,
            heartbeat,
            liveness_timeout_ms: (self.config.client_liveness_timeout_ns / 1_000_000).max(1),
            closed_by_command: false,
            reached_end_of_life: false,
        });
        self.client_proxy
            .on_counter_ready(client_id, heartbeat.id());
        Ok(())
    }

    fn publication_params(&self, uri: &ChannelUri) -> Result<PublicationParams, CommandFailure> {
        let c = &self.config;
        let is_udp = uri.is_udp();
        let term_length = uri_param(uri, param::TERM_LENGTH, parse_size)?
            .map(|v| v as usize)
            .unwrap_or(if is_udp {
                c.term_buffer_length
            } else {
                c.ipc_term_buffer_length
            });
        check_term_length(term_length as i64)
            .map_err(|e| CommandFailure::generic(format!("{e}: channel={uri}")))?;
        let mtu_length = uri_param(uri, param::MTU_LENGTH, parse_size)?
            .map(|v| v as usize)
            .unwrap_or(if is_udp {
                c.mtu_length
            } else {
                c.ipc_mtu_length
            });
        validate_mtu_length(mtu_length)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={uri}")))?;

        let session_id = uri_i32(uri, param::SESSION_ID)?;
        let initial_term_id = uri_i32(uri, param::INITIAL_TERM_ID)?;
        let term_id = uri_i32(uri, param::TERM_ID)?;
        let term_offset = uri_i32(uri, param::TERM_OFFSET)?;
        let position = match (initial_term_id, term_id, term_offset) {
            (None, None, None) => None,
            (Some(i), Some(t), Some(o)) => {
                if o < 0
                    || o as usize > term_length
                    || o % aeron_protocol::frame::FRAME_ALIGNMENT as i32 != 0
                {
                    return Err(CommandFailure::invalid_channel(format!(
                        "{}={o} must be frame aligned and within term length {term_length}: channel={uri}",
                        param::TERM_OFFSET
                    )));
                }
                if t.wrapping_sub(i) < 0 {
                    return Err(CommandFailure::invalid_channel(format!(
                        "difference greater than 2^31 - 1: {}={i} and {}={t}: channel={uri}",
                        param::INITIAL_TERM_ID,
                        param::TERM_ID
                    )));
                }
                Some((i, t, o))
            }
            _ => {
                return Err(CommandFailure::invalid_channel(format!(
                    "params must be used as a complete set: {} {} {} channel={uri}",
                    param::INITIAL_TERM_ID,
                    param::TERM_ID,
                    param::TERM_OFFSET
                )))
            }
        };
        let publication_window_length = uri_param(uri, param::PUBLICATION_WINDOW, parse_size)?
            .map(|v| v as usize)
            .unwrap_or_else(|| {
                if is_udp {
                    c.network_publication_term_window_length(term_length)
                } else {
                    c.ipc_publication_window_length(term_length)
                }
            });
        if publication_window_length > term_length {
            return Err(CommandFailure::invalid_channel(format!(
                "{}={publication_window_length} cannot exceed term length {term_length}: channel={uri}",
                param::PUBLICATION_WINDOW
            )));
        }
        Ok(PublicationParams {
            term_length,
            mtu_length,
            session_id,
            position,
            linger_timeout_ns: uri_param(uri, param::LINGER, parse_duration_ns)?
                .unwrap_or(c.publication_linger_timeout_ns),
            publication_window_length,
            signal_eos: uri_param(uri, param::EOS, parse_bool)?.unwrap_or(true),
            sparse: uri_param(uri, param::SPARSE, parse_bool)?.unwrap_or(c.term_buffer_sparse_file),
            untethered_window_limit_timeout_ns: uri_param(
                uri,
                param::UNTETHERED_WINDOW_LIMIT_TIMEOUT,
                parse_duration_ns,
            )?
            .unwrap_or(c.untethered_window_limit_timeout_ns),
            untethered_linger_timeout_ns: uri_param(
                uri,
                param::UNTETHERED_LINGER_TIMEOUT,
                parse_duration_ns,
            )?
            .or(c.untethered_linger_timeout_ns)
            .unwrap_or(c.untethered_window_limit_timeout_ns),
            untethered_resting_timeout_ns: uri_param(
                uri,
                param::UNTETHERED_RESTING_TIMEOUT,
                parse_duration_ns,
            )?
            .unwrap_or(c.untethered_resting_timeout_ns),
        })
    }

    fn parse_channel(channel: &str) -> Result<ChannelUri, CommandFailure> {
        ChannelUri::parse(channel)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={channel}")))
    }

    fn advance_session_id(&mut self) -> i32 {
        let mut session_id = self.next_session_id;
        self.next_session_id = self.next_session_id.wrapping_add(1);
        let (low, high) = (
            self.config.publication_reserved_session_id_low,
            self.config.publication_reserved_session_id_high,
        );
        if low <= session_id && session_id <= high {
            self.next_session_id = high.wrapping_add(1);
            session_id = self.next_session_id;
            self.next_session_id = self.next_session_id.wrapping_add(1);
        }
        session_id
    }

    fn next_available_session_id(&mut self, stream_id: i32) -> i32 {
        loop {
            let session_id = self.advance_session_id();
            if !self.ipc_publications.iter().any(|p| {
                p.session_id() == session_id
                    && p.stream_id() == stream_id
                    && p.state() == IpcPublicationState::Active
            }) && !self
                .network_publications
                .iter()
                .any(|p| p.session_id == session_id && p.stream_id == stream_id)
            {
                return session_id;
            }
        }
    }

    fn on_add_publication(
        &mut self,
        channel: &str,
        stream_id: i32,
        correlation_id: i64,
        client_id: i64,
        is_exclusive: bool,
    ) -> CommandOutcome {
        let uri = Self::parse_channel(channel)?;
        if uri.is_spy() {
            return Err(CommandFailure::invalid_channel(format!(
                "Aeron spies are invalid as publications: channel={channel}"
            )));
        }
        let params = self.publication_params(&uri)?;
        if uri.is_udp() {
            return self.on_add_network_publication(
                channel,
                uri,
                stream_id,
                correlation_id,
                client_id,
                is_exclusive,
                &params,
            );
        }
        self.get_or_add_client(client_id)?;

        // Reuse a shared (concurrent) publication on the same stream when one is active.
        let existing = if is_exclusive {
            None
        } else {
            self.ipc_publications.iter().position(|p| {
                p.stream_id() == stream_id
                    && !p.is_exclusive()
                    && p.state() == IpcPublicationState::Active
            })
        };

        let publication_index = match existing {
            Some(index) => {
                let p = &self.ipc_publications[index];
                if uri.contains_key(param::MTU_LENGTH) && params.mtu_length != p.mtu_length() {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has different '{}': existing={} requested={}: channel={channel}",
                        param::MTU_LENGTH,
                        p.mtu_length(),
                        params.mtu_length
                    )));
                }
                if uri.contains_key(param::TERM_LENGTH) && params.term_length != p.term_length() {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has different '{}': existing={} requested={}: channel={channel}",
                        param::TERM_LENGTH,
                        p.term_length(),
                        params.term_length
                    )));
                }
                if let Some(session_id) = params.session_id {
                    if session_id != p.session_id() {
                        return Err(CommandFailure::generic(format!(
                            "existing publication has different '{}': existing={} requested={session_id}: channel={channel}",
                            param::SESSION_ID,
                            p.session_id()
                        )));
                    }
                }
                index
            }
            None => self.new_ipc_publication(
                channel,
                stream_id,
                correlation_id,
                client_id,
                is_exclusive,
                &params,
            )?,
        };

        let publication = &mut self.ipc_publications[publication_index];
        publication.inc_ref();
        self.publication_links.push(PublicationLink {
            registration_id: correlation_id,
            client_id,
            publication_registration_id: publication.registration_id(),
        });
        let ready = PublicationBuffersReady {
            correlation_id,
            registration_id: publication.registration_id(),
            session_id: publication.session_id(),
            stream_id,
            publication_limit_counter_id: publication.publisher_limit().id(),
            channel_status_indicator_id: NO_ID_ALLOCATED,
            log_file_name: &publication.log_file().to_string_lossy(),
        };
        self.client_proxy.send(
            if is_exclusive {
                event::ON_EXCLUSIVE_PUBLICATION_READY
            } else {
                event::ON_PUBLICATION_READY
            },
            &ready,
        );
        if existing.is_none() {
            self.link_ipc_subscriptions(publication_index);
        }
        Ok(())
    }

    fn new_ipc_publication(
        &mut self,
        channel: &str,
        stream_id: i32,
        registration_id: i64,
        client_id: i64,
        is_exclusive: bool,
        params: &PublicationParams,
    ) -> Result<usize, CommandFailure> {
        let session_id = match params.session_id {
            Some(session_id) => {
                if self.ipc_publications.iter().any(|p| {
                    p.session_id() == session_id
                        && p.stream_id() == stream_id
                        && p.state() == IpcPublicationState::Active
                }) {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has clashing sessionId={session_id} for streamId={stream_id}: channel={channel}"
                    )));
                }
                session_id
            }
            None => self.next_available_session_id(stream_id),
        };
        let (log_buffers, log_file, start_position) = self.create_publication_log(
            registration_id,
            session_id,
            stream_id,
            is_exclusive,
            params,
        )?;
        let (term_id, term_offset) = params
            .position
            .map(|(_, t, o)| (t, o))
            .unwrap_or((log_buffers.metadata().initial_term_id(), 0));
        let counters = self.cnc.counters();
        let publisher_pos = stream_counters::allocate_publisher_position(
            counters,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
            is_exclusive,
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let publisher_limit = match stream_counters::allocate_publisher_limit(
            counters,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
        ) {
            Ok(limit) => limit,
            Err(e) => {
                let _ = counters.free(publisher_pos.id());
                return Err(CommandFailure::generic(e.to_string()));
            }
        };
        publisher_pos.set_ordered(start_position);
        publisher_limit.set_ordered(start_position);

        self.ipc_publications.push(IpcPublication::new(
            registration_id,
            channel.to_string(),
            session_id,
            stream_id,
            is_exclusive,
            term_id,
            term_offset,
            IpcPublicationParams {
                term_window_length: params.publication_window_length as i64,
                linger_timeout_ns: params.linger_timeout_ns,
                untethered_window_limit_timeout_ns: params.untethered_window_limit_timeout_ns,
                untethered_linger_timeout_ns: params.untethered_linger_timeout_ns,
                untethered_resting_timeout_ns: params.untethered_resting_timeout_ns,
            },
            publisher_pos,
            publisher_limit,
            Arc::new(log_buffers),
            log_file,
        ));
        Ok(self.ipc_publications.len() - 1)
    }

    fn get_or_create_send_endpoint(
        &mut self,
        channel: &UdpChannel,
    ) -> Result<usize, CommandFailure> {
        if let Some(index) = self
            .send_endpoints
            .iter()
            .position(|e| e.channel.canonical_form() == channel.canonical_form())
        {
            return Ok(index);
        }
        let destinations = if channel.is_manual_control_mode() {
            Destinations::Manual(Vec::new())
        } else if channel.is_dynamic_control_mode() {
            Destinations::Dynamic(Vec::new())
        } else {
            match channel.remote_data() {
                Some(to) => Destinations::Single(to),
                None => {
                    return Err(CommandFailure::invalid_channel(format!(
                        "publication channel requires an endpoint or MDC control mode: channel={}",
                        channel.original()
                    )))
                }
            }
        };
        let transport =
            UdpTransport::open_send(channel, &SocketDefaults::from_config(&self.config)).map_err(
                |e| {
                    CommandFailure::new(
                        ErrorCode::ChannelEndpointError,
                        format!("{e}: channel={}", channel.original()),
                    )
                },
            )?;
        let id = self.next_endpoint_id;
        self.next_endpoint_id += 1;
        let status = stream_counters::allocate_channel_status(
            self.cnc.counters(),
            stream_counters::SEND_CHANNEL_STATUS_NAME,
            aeron_protocol::counter_types::DRIVER_SEND_CHANNEL_STATUS_TYPE_ID,
            id,
            channel.original(),
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        status.set_ordered(channel_status::ACTIVE);
        let mut endpoint = SendChannelEndpoint::new(id, transport, destinations);
        if let Some(filter) = &self.send_filter {
            endpoint.set_filter(Arc::clone(filter));
        }
        let _ = self
            .sender_proxy
            .send(SenderCommand::AddEndpoint(Box::new(endpoint)));
        self.send_endpoints.push(SendEndpointEntry {
            id,
            channel: channel.clone(),
            ref_count: 0,
            status,
        });
        Ok(self.send_endpoints.len() - 1)
    }

    fn release_send_endpoint(&mut self, endpoint_id: i64) {
        if let Some(index) = self.send_endpoints.iter().position(|e| e.id == endpoint_id) {
            let entry = &mut self.send_endpoints[index];
            entry.ref_count -= 1;
            if entry.ref_count <= 0 {
                let entry = self.send_endpoints.swap_remove(index);
                entry.status.set_ordered(channel_status::CLOSING);
                let _ = self
                    .sender_proxy
                    .send(SenderCommand::RemoveEndpoint(entry.id));
                let _ = self.cnc.counters().free(entry.status.id());
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_add_network_publication(
        &mut self,
        channel: &str,
        uri: ChannelUri,
        stream_id: i32,
        correlation_id: i64,
        client_id: i64,
        is_exclusive: bool,
        params: &PublicationParams,
    ) -> CommandOutcome {
        let udp_channel = UdpChannel::from_uri(uri, channel)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={channel}")))?;
        let flow_control = flow_control::for_channel(&udp_channel, &self.config)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={channel}")))?;
        self.get_or_add_client(client_id)?;
        let endpoint_index = self.get_or_create_send_endpoint(&udp_channel)?;
        let endpoint_id = self.send_endpoints[endpoint_index].id;
        let status_id = self.send_endpoints[endpoint_index].status.id();

        let existing = if is_exclusive {
            None
        } else {
            self.network_publications.iter().position(|p| {
                p.endpoint_id == endpoint_id
                    && p.stream_id == stream_id
                    && !p.is_exclusive
                    && p.state() == crate::network_publication::NetworkPublicationState::Active
            })
        };
        let index = match existing {
            Some(index) => {
                let p = &self.network_publications[index];
                if udp_channel.uri().contains_key(param::MTU_LENGTH)
                    && params.mtu_length != p.mtu_length
                {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has different '{}': existing={} requested={}: channel={channel}",
                        param::MTU_LENGTH, p.mtu_length, params.mtu_length
                    )));
                }
                if udp_channel.uri().contains_key(param::TERM_LENGTH)
                    && params.term_length != p.term_length
                {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has different '{}': existing={} requested={}: channel={channel}",
                        param::TERM_LENGTH, p.term_length, params.term_length
                    )));
                }
                if let Some(session_id) = params.session_id {
                    if session_id != p.session_id {
                        return Err(CommandFailure::generic(format!(
                            "existing publication has different '{}': existing={} requested={session_id}: channel={channel}",
                            param::SESSION_ID, p.session_id
                        )));
                    }
                }
                index
            }
            None => {
                let result = self.new_network_publication(
                    channel,
                    &udp_channel,
                    endpoint_id,
                    stream_id,
                    correlation_id,
                    client_id,
                    is_exclusive,
                    params,
                    flow_control,
                );
                match result {
                    Ok(index) => {
                        self.send_endpoints[endpoint_index].ref_count += 1;
                        index
                    }
                    Err(e) => {
                        if self.send_endpoints[endpoint_index].ref_count == 0 {
                            self.send_endpoints[endpoint_index].ref_count = 1;
                            self.release_send_endpoint(endpoint_id);
                        }
                        return Err(e);
                    }
                }
            }
        };

        let publication = &mut self.network_publications[index];
        publication.inc_ref();
        self.publication_links.push(PublicationLink {
            registration_id: correlation_id,
            client_id,
            publication_registration_id: publication.registration_id,
        });
        let ready = PublicationBuffersReady {
            correlation_id,
            registration_id: publication.registration_id,
            session_id: publication.session_id,
            stream_id,
            publication_limit_counter_id: publication.publisher_limit.id(),
            channel_status_indicator_id: status_id,
            log_file_name: &publication.log_file().to_string_lossy(),
        };
        self.client_proxy.send(
            if is_exclusive {
                event::ON_EXCLUSIVE_PUBLICATION_READY
            } else {
                event::ON_PUBLICATION_READY
            },
            &ready,
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn new_network_publication(
        &mut self,
        channel: &str,
        udp_channel: &UdpChannel,
        endpoint_id: i64,
        stream_id: i32,
        registration_id: i64,
        client_id: i64,
        is_exclusive: bool,
        params: &PublicationParams,
        flow_control: Box<dyn FlowControl>,
    ) -> Result<usize, CommandFailure> {
        let session_id = match params.session_id {
            Some(session_id) => {
                if self.network_publications.iter().any(|p| {
                    p.endpoint_id == endpoint_id
                        && p.session_id == session_id
                        && p.stream_id == stream_id
                }) {
                    return Err(CommandFailure::generic(format!(
                        "existing publication has clashing sessionId={session_id} for streamId={stream_id}: channel={channel}"
                    )));
                }
                session_id
            }
            None => self.next_available_session_id(stream_id),
        };
        let (log_buffers, log_file, start_position) = self.create_publication_log(
            registration_id,
            session_id,
            stream_id,
            is_exclusive,
            params,
        )?;
        let counters = self.cnc.counters();
        let mut allocated: Vec<AtomicCounter<'static>> = Vec::with_capacity(4);
        let mut allocate = |result: Result<AtomicCounter<'static>, aeron_agrona::CountersError>,
                            counters: &mut aeron_agrona::CountersManager<
            'static,
            aeron_agrona::SystemEpochClock,
        >|
         -> Result<AtomicCounter<'static>, CommandFailure> {
            match result {
                Ok(c) => {
                    allocated.push(c);
                    Ok(c)
                }
                Err(e) => {
                    for c in &allocated {
                        let _ = counters.free(c.id());
                    }
                    Err(CommandFailure::generic(e.to_string()))
                }
            }
        };
        let r = stream_counters::allocate_publisher_position(
            counters,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
            is_exclusive,
        );
        let publisher_pos = allocate(r, counters)?;
        let r = stream_counters::allocate_publisher_limit(
            counters,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
        );
        let publisher_limit = allocate(r, counters)?;
        let r = stream_counters::allocate_named_stream_counter(
            counters,
            stream_counters::SENDER_POSITION_NAME,
            aeron_protocol::counter_types::DRIVER_SENDER_POSITION_TYPE_ID,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
        );
        let sender_position = allocate(r, counters)?;
        let r = stream_counters::allocate_named_stream_counter(
            counters,
            stream_counters::SENDER_LIMIT_NAME,
            aeron_protocol::counter_types::DRIVER_SENDER_LIMIT_TYPE_ID,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
        );
        let sender_limit = allocate(r, counters)?;
        for c in [
            &publisher_pos,
            &publisher_limit,
            &sender_position,
            &sender_limit,
        ] {
            c.set_ordered(start_position);
        }

        let log_buffers = Arc::new(log_buffers);
        let shared = Arc::new(PublicationShared::default());
        let now_ns = self.nano_clock.nano_time();
        let ttl = udp_channel.ttl().map(|t| t as i32).unwrap_or(0);
        let max_resend = uri_i32(udp_channel.uri(), param::MAX_RESEND)?
            .unwrap_or(self.config.max_resend)
            .max(1) as usize;
        let retransmit_handler = RetransmitHandler::new(
            self.config.retransmit_unicast_delay_ns,
            self.config.retransmit_unicast_linger_ns,
            max_resend,
        );
        let _ = self
            .sender_proxy
            .send(SenderCommand::AddPublication(Box::new(
                SenderPublication::new(
                    registration_id,
                    endpoint_id,
                    session_id,
                    stream_id,
                    ttl,
                    sender_position,
                    sender_limit,
                    flow_control,
                    retransmit_handler,
                    Arc::clone(&shared),
                    Arc::clone(&log_buffers),
                    now_ns,
                ),
            )));
        self.network_publications.push(NetworkPublication::new(
            registration_id,
            channel.to_string(),
            udp_channel.canonical_form().to_string(),
            endpoint_id,
            session_id,
            stream_id,
            is_exclusive,
            params.publication_window_length as i64,
            params.linger_timeout_ns,
            self.config.publication_connection_timeout_ns,
            publisher_pos,
            publisher_limit,
            sender_position,
            sender_limit,
            shared,
            log_buffers,
            log_file,
        ));
        Ok(self.network_publications.len() - 1)
    }

    fn check_network_publications(&mut self, now_ns: i64) {
        let mut index = 0;
        while index < self.network_publications.len() {
            if self.network_publications[index].on_time_event(now_ns) {
                let registration_id = self.network_publications[index].registration_id;
                let _ = self
                    .sender_proxy
                    .send(SenderCommand::RemovePublication(registration_id));
            }
            if self.network_publications[index].is_releasable() {
                let publication = self.network_publications.swap_remove(index);
                let counters = self.cnc.counters();
                for c in [
                    &publication.publisher_pos,
                    &publication.publisher_limit,
                    &publication.sender_position,
                    &publication.sender_limit,
                ] {
                    let _ = counters.free(c.id());
                }
                let log_file = publication.log_file().clone();
                let endpoint_id = publication.endpoint_id;
                drop(publication);
                if std::fs::remove_file(&log_file).is_err() {
                    self.cnc
                        .system_counters()
                        .get(system_counters::FREE_FAILS)
                        .increment();
                }
                self.release_send_endpoint(endpoint_id);
                continue;
            }
            index += 1;
        }
    }

    /// Send endpoint of the network publication registered as `registration_id` (the
    /// publication's registration id or a client's publication link id).
    fn manual_send_endpoint(&self, registration_id: i64) -> Result<i64, CommandFailure> {
        let publication_registration_id = self
            .publication_links
            .iter()
            .find(|l| l.registration_id == registration_id)
            .map(|l| l.publication_registration_id)
            .unwrap_or(registration_id);
        let publication = self
            .network_publications
            .iter()
            .find(|p| p.registration_id == publication_registration_id)
            .ok_or_else(|| {
                CommandFailure::new(
                    ErrorCode::UnknownPublication,
                    format!("unknown publication: {registration_id}"),
                )
            })?;
        let endpoint = self
            .send_endpoints
            .iter()
            .find(|e| e.id == publication.endpoint_id)
            .ok_or_else(|| CommandFailure::generic("publication has no send endpoint"))?;
        if !endpoint.channel.is_manual_control_mode() {
            return Err(CommandFailure::generic(format!(
                "control channel does not allow manual control: channel={}",
                endpoint.channel.original()
            )));
        }
        Ok(endpoint.id)
    }

    fn destination_address(destination: &str) -> Result<std::net::SocketAddr, CommandFailure> {
        let uri = Self::parse_channel(destination)?;
        if !uri.is_udp() || uri.is_spy() {
            return Err(CommandFailure::invalid_channel(format!(
                "destination must be a UDP channel: {destination}"
            )));
        }
        let endpoint = uri.get(param::ENDPOINT).ok_or_else(|| {
            CommandFailure::invalid_channel(format!(
                "destination requires an endpoint: {destination}"
            ))
        })?;
        crate::udp_channel::resolve_endpoint(endpoint)
            .map_err(|e| CommandFailure::new(ErrorCode::UnknownHost, format!("{e}: {destination}")))
    }

    /// Adds a destination to a manual MDC publication (Req 10.5).
    fn on_add_send_destination(
        &mut self,
        registration_id: i64,
        destination: &str,
        correlation_id: i64,
    ) -> CommandOutcome {
        let endpoint_id = self.manual_send_endpoint(registration_id)?;
        let address = Self::destination_address(destination)?;
        let _ = self.sender_proxy.send(SenderCommand::AddDestination {
            endpoint_id,
            registration_id: correlation_id,
            address,
        });
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    fn on_remove_send_destination(
        &mut self,
        registration_id: i64,
        destination: &str,
        correlation_id: i64,
    ) -> CommandOutcome {
        let endpoint_id = self.manual_send_endpoint(registration_id)?;
        let address = Self::destination_address(destination)?;
        let _ = self.sender_proxy.send(SenderCommand::RemoveDestination {
            endpoint_id,
            address,
        });
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    fn on_remove_send_destination_by_id(
        &mut self,
        registration_id: i64,
        destination_registration_id: i64,
        correlation_id: i64,
    ) -> CommandOutcome {
        let endpoint_id = self.manual_send_endpoint(registration_id)?;
        let _ = self
            .sender_proxy
            .send(SenderCommand::RemoveDestinationById {
                endpoint_id,
                registration_id: destination_registration_id,
            });
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    fn get_or_create_receive_endpoint(
        &mut self,
        channel: &UdpChannel,
    ) -> Result<usize, CommandFailure> {
        let multi_destination = channel.is_manual_control_mode();
        // Every MDS subscription gets its own endpoint: its destinations are its own.
        if !multi_destination {
            if let Some(index) = self
                .receive_endpoints
                .iter()
                .position(|e| e.channel.canonical_form() == channel.canonical_form())
            {
                return Ok(index);
            }
        }
        if multi_destination {
            return self.create_multi_destination_endpoint(channel);
        }
        if channel.remote_data().is_none() && !channel.has_explicit_control() {
            return Err(CommandFailure::invalid_channel(format!(
                "subscription channel requires an endpoint or control: channel={}",
                channel.original()
            )));
        }
        let transport =
            UdpTransport::open_receive(channel, &SocketDefaults::from_config(&self.config))
                .map_err(|e| {
                    CommandFailure::new(
                        ErrorCode::ChannelEndpointError,
                        format!("{e}: channel={}", channel.original()),
                    )
                })?;
        let id = self.next_endpoint_id;
        self.next_endpoint_id += 1;
        let status = stream_counters::allocate_channel_status(
            self.cnc.counters(),
            stream_counters::RECEIVE_CHANNEL_STATUS_NAME,
            aeron_protocol::counter_types::DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID,
            id,
            channel.original(),
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let local_address = match stream_counters::allocate_local_socket_address(
            self.cnc.counters(),
            stream_counters::RECEIVE_LOCAL_SOCKET_ADDRESS_NAME,
            id,
            status.id(),
            &transport.local_addr().to_string(),
        ) {
            Ok(c) => c,
            Err(e) => {
                let _ = self.cnc.counters().free(status.id());
                return Err(CommandFailure::generic(e.to_string()));
            }
        };
        local_address.set_ordered(channel_status::ACTIVE);
        status.set_ordered(channel_status::ACTIVE);
        let receiver_id = random_i64();
        let _ = self
            .receiver_proxy
            .send(ReceiverCommand::AddEndpoint(Box::new(
                ReceiveChannelEndpoint::new(id, transport, channel.clone(), receiver_id),
            )));
        self.receive_endpoints.push(ReceiveEndpointEntry {
            id,
            channel: channel.clone(),
            ref_count: 0,
            status,
            multi_destination: false,
            destinations: vec![(
                crate::receiver::DEFAULT_DESTINATION_ID,
                channel.clone(),
                local_address,
            )],
        });
        Ok(self.receive_endpoints.len() - 1)
    }

    /// An endpoint for a `control-mode=manual` subscription, without transports until
    /// destinations are added.
    fn create_multi_destination_endpoint(
        &mut self,
        channel: &UdpChannel,
    ) -> Result<usize, CommandFailure> {
        let id = self.next_endpoint_id;
        self.next_endpoint_id += 1;
        let status = stream_counters::allocate_channel_status(
            self.cnc.counters(),
            stream_counters::RECEIVE_CHANNEL_STATUS_NAME,
            aeron_protocol::counter_types::DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID,
            id,
            channel.original(),
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        status.set_ordered(channel_status::ACTIVE);
        let _ = self
            .receiver_proxy
            .send(ReceiverCommand::AddEndpoint(Box::new(
                ReceiveChannelEndpoint::new_multi_destination(id, channel.clone(), random_i64()),
            )));
        self.receive_endpoints.push(ReceiveEndpointEntry {
            id,
            channel: channel.clone(),
            ref_count: 0,
            status,
            multi_destination: true,
            destinations: Vec::new(),
        });
        Ok(self.receive_endpoints.len() - 1)
    }

    /// The MDS endpoint of subscription `registration_id`.
    fn multi_destination_endpoint(&self, registration_id: i64) -> Result<usize, CommandFailure> {
        let endpoint_id = self
            .subscription_links
            .iter()
            .find(|s| s.registration_id == registration_id)
            .and_then(|s| s.endpoint_id)
            .ok_or_else(|| {
                CommandFailure::new(
                    ErrorCode::UnknownSubscription,
                    format!("unknown subscription: registrationId={registration_id}"),
                )
            })?;
        let index = self
            .receive_endpoints
            .iter()
            .position(|e| e.id == endpoint_id)
            .ok_or_else(|| CommandFailure::generic("receive endpoint not found".to_string()))?;
        if !self.receive_endpoints[index].multi_destination {
            return Err(CommandFailure::invalid_channel(format!(
                "channel does not allow manual control of destinations: {}",
                self.receive_endpoints[index].channel.original()
            )));
        }
        Ok(index)
    }

    /// `ADD_RCV_DESTINATION`: binds a transport for `destination` on an MDS subscription.
    fn on_add_receive_destination(
        &mut self,
        registration_id: i64,
        destination: &str,
        correlation_id: i64,
    ) -> CommandOutcome {
        let index = self.multi_destination_endpoint(registration_id)?;
        let channel = UdpChannel::parse(destination)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={destination}")))?;
        if channel.remote_data().is_none() && !channel.has_explicit_control() {
            return Err(CommandFailure::invalid_channel(format!(
                "destination requires an endpoint or control: channel={destination}"
            )));
        }
        let transport =
            UdpTransport::open_receive(&channel, &SocketDefaults::from_config(&self.config))
                .map_err(|e| {
                    CommandFailure::new(
                        ErrorCode::ChannelEndpointError,
                        format!("{e}: channel={destination}"),
                    )
                })?;
        let entry = &self.receive_endpoints[index];
        let local_address = stream_counters::allocate_local_socket_address(
            self.cnc.counters(),
            stream_counters::RECEIVE_LOCAL_SOCKET_ADDRESS_NAME,
            correlation_id,
            entry.status.id(),
            &transport.local_addr().to_string(),
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        local_address.set_ordered(channel_status::ACTIVE);
        let endpoint_id = entry.id;
        let _ = self.receiver_proxy.send(ReceiverCommand::AddDestination {
            endpoint_id,
            destination: Box::new(crate::receiver::ReceiveDestination::new(
                correlation_id,
                transport,
                channel.clone(),
            )),
        });
        self.receive_endpoints[index]
            .destinations
            .push((correlation_id, channel, local_address));
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    /// `REMOVE_RCV_DESTINATION`: closes the transport bound for `destination`.
    fn on_remove_receive_destination(
        &mut self,
        registration_id: i64,
        destination: &str,
        correlation_id: i64,
    ) -> CommandOutcome {
        let index = self.multi_destination_endpoint(registration_id)?;
        let channel = UdpChannel::parse(destination)
            .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={destination}")))?;
        let entry = &mut self.receive_endpoints[index];
        let position = entry
            .destinations
            .iter()
            .position(|(_, c, _)| c.canonical_form() == channel.canonical_form())
            .ok_or_else(|| {
                CommandFailure::new(
                    ErrorCode::UnknownSubscription,
                    format!("unknown destination: channel={destination}"),
                )
            })?;
        let (destination_id, _, local_address) = entry.destinations.remove(position);
        let endpoint_id = entry.id;
        let _ = self
            .receiver_proxy
            .send(ReceiverCommand::RemoveDestination {
                endpoint_id,
                destination_id,
            });
        let _ = self.cnc.counters().free(local_address.id());
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    /// Links a UDP subscription to an image: allocates its position at the join position
    /// and sends `ON_AVAILABLE_IMAGE`.
    fn link_image(&mut self, image_index: usize, subscription_index: usize) -> CommandOutcome {
        let sub = &self.subscription_links[subscription_index];
        let image = &mut self.images[image_index];
        let join_position = image.join_position();
        let position = stream_counters::allocate_subscriber_position(
            self.cnc.counters(),
            sub.client_id,
            sub.registration_id,
            image.session_id,
            sub.stream_id,
            &sub.channel,
            join_position,
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let _ = self
            .cnc
            .counters()
            .set_counter_reference_id(position.id(), image.correlation_id);
        position.set_ordered(join_position);
        if image.subscribers.is_empty() {
            image.shared().set_min_subscriber_position(join_position);
        }
        image.subscribers.push(ImageSubscriber {
            subscription_registration_id: sub.registration_id,
            position,
        });
        self.client_proxy.on_available_image(
            image.correlation_id,
            image.stream_id,
            image.session_id,
            sub.registration_id,
            position.id(),
            &image.log_file().to_string_lossy(),
            &image.source_identity,
        );
        Ok(())
    }

    fn process_events(&mut self) -> usize {
        let mut work = 0;
        while let Ok(event) = self.conductor_events.try_recv() {
            work += 1;
            match event {
                ConductorEvent::CreateImage(request) => {
                    if let Err(failure) = self.on_create_image(&request) {
                        self.record_error(&failure.message);
                    }
                }
            }
        }
        work
    }

    /// Creates an image for a SETUP received on a subscribed endpoint (Req 10.2).
    fn on_create_image(&mut self, request: &CreateImageRequest) -> CommandOutcome {
        let matching: Vec<usize> = (0..self.subscription_links.len())
            .filter(|&i| {
                let link = &self.subscription_links[i];
                link.endpoint_id == Some(request.endpoint_id)
                    && link.stream_id == request.stream_id
                    && link.session_id.is_none_or(|s| s == request.session_id)
            })
            .collect();
        if matching.is_empty()
            || self.images.iter().any(|i| {
                i.endpoint_id == request.endpoint_id
                    && i.session_id == request.session_id
                    && i.stream_id == request.stream_id
                    && i.state() == PublicationImageState::Active
            })
        {
            return Ok(());
        }
        let Some(endpoint) = self
            .receive_endpoints
            .iter()
            .find(|e| e.id == request.endpoint_id)
        else {
            return Ok(());
        };
        let uri = endpoint.channel.uri().clone();
        let endpoint_is_multicast = endpoint.channel.is_multicast();
        let channel = endpoint.channel.original().to_string();
        let correlation_id = self.cnc.to_driver().next_correlation_id();
        let term_length = request.term_length as usize;
        let log_file = self
            .config
            .aeron_dir
            .join("images")
            .join(format!("{correlation_id}.logbuffer"));
        let log_buffers = LogBuffers::create(
            &log_file,
            request.term_length,
            self.config.file_page_size as i32,
        )
        .map_err(|e| {
            CommandFailure::new(
                ErrorCode::StorageSpace,
                format!("failed to create image log: {e}"),
            )
        })?;
        let metadata = log_buffers.metadata();
        let mut default_header = [0u8; data::HEADER_LENGTH];
        default_header[aeron_protocol::frame::TYPE_FIELD_OFFSET
            ..aeron_protocol::frame::TYPE_FIELD_OFFSET + 2]
            .copy_from_slice(&aeron_protocol::frame::frame_type::DATA.to_le_bytes());
        default_header[data::SESSION_ID_FIELD_OFFSET..data::SESSION_ID_FIELD_OFFSET + 4]
            .copy_from_slice(&request.session_id.to_le_bytes());
        default_header[data::STREAM_ID_FIELD_OFFSET..data::STREAM_ID_FIELD_OFFSET + 4]
            .copy_from_slice(&request.stream_id.to_le_bytes());
        metadata.store_default_frame_header(&default_header);
        metadata.set_correlation_id(correlation_id);
        metadata.set_initial_term_id(request.initial_term_id);
        metadata.set_mtu_length(request.mtu_length);
        metadata.set_log_type(aeron_protocol::logbuffer::LOG_BUFFER_TYPE_PUBLICATION_IMAGE);
        metadata.set_active_transport_count(1);
        metadata.set_end_of_stream_position(i64::MAX);
        metadata.set_is_connected(true);

        let join_position = compute_position(
            request.active_term_id,
            request.term_offset,
            position_bits_to_shift(request.term_length),
            request.initial_term_id,
        );
        let counters = self.cnc.counters();
        let hwm = stream_counters::allocate_named_stream_counter(
            counters,
            stream_counters::RECEIVER_HWM_NAME,
            aeron_protocol::counter_types::DRIVER_RECEIVER_HWM_TYPE_ID,
            0,
            correlation_id,
            request.session_id,
            request.stream_id,
            &channel,
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let rebuild = match stream_counters::allocate_named_stream_counter(
            counters,
            stream_counters::RECEIVER_POS_NAME,
            aeron_protocol::counter_types::DRIVER_RECEIVER_POS_TYPE_ID,
            0,
            correlation_id,
            request.session_id,
            request.stream_id,
            &channel,
        ) {
            Ok(c) => c,
            Err(e) => {
                let _ = counters.free(hwm.id());
                return Err(CommandFailure::generic(e.to_string()));
            }
        };
        hwm.set_ordered(join_position);
        rebuild.set_ordered(join_position);

        let initial_window = uri_param(&uri, param::RECEIVER_WINDOW, parse_size)?
            .map(|v| v as usize)
            .unwrap_or(self.config.initial_window_length);
        let now_ns = self.nano_clock.nano_time();
        let congestion_control = congestion_control::for_channel(
            uri.get(param::CONGESTION_CONTROL),
            request.mtu_length as usize,
            term_length,
            initial_window,
            now_ns,
        )
        .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={channel}")))?;

        let nak_delay_ns = uri_param(&uri, param::NAK_DELAY, parse_duration_ns)?
            .unwrap_or(self.config.nak_unicast_delay_ns);
        let delay_generator: Box<dyn FeedbackDelayGenerator> = if endpoint_is_multicast {
            Box::new(OptimalMulticastDelayGenerator::new(
                self.config.nak_multicast_max_backoff_ns,
                self.config.nak_multicast_group_size,
                correlation_id as u64 ^ random_i64() as u64,
            ))
        } else {
            Box::new(StaticDelayGenerator::new(
                nak_delay_ns,
                nak_delay_ns * self.config.nak_unicast_retry_delay_ratio,
            ))
        };
        let reliable =
            uri_param(&uri, param::RELIABLE, parse_bool)?.unwrap_or(self.config.reliable_stream);
        let log_buffers = Arc::new(log_buffers);
        let shared = Arc::new(ImageShared::new(join_position));
        let _ = self
            .receiver_proxy
            .send(ReceiverCommand::AddImage(Box::new(ReceiverImage::new(
                correlation_id,
                request.endpoint_id,
                request.session_id,
                request.stream_id,
                request.destination_id,
                request.control_address,
                join_position,
                congestion_control,
                LossDetector::new(delay_generator),
                reliable,
                self.config.image_liveness_timeout_ns,
                self.config.status_message_timeout_ns,
                hwm,
                rebuild,
                Arc::clone(&shared),
                Arc::clone(&log_buffers),
                now_ns,
            ))));
        self.images.push(PublicationImage::new(
            correlation_id,
            request.endpoint_id,
            request.session_id,
            request.stream_id,
            UdpChannel::source_identity(&request.source_address),
            join_position,
            self.config.publication_linger_timeout_ns,
            hwm,
            rebuild,
            shared,
            log_buffers,
            log_file,
        ));
        let image_index = self.images.len() - 1;
        for subscription_index in matching {
            if let Err(failure) = self.link_image(image_index, subscription_index) {
                self.record_error(&failure.message);
            }
        }
        Ok(())
    }

    fn check_images(&mut self, now_ns: i64) {
        let mut index = 0;
        while index < self.images.len() {
            let (went_inactive, releasable) = self.images[index].on_time_event(now_ns);
            if went_inactive {
                let image = &self.images[index];
                for subscriber in &image.subscribers {
                    if let Some(sub) = self
                        .subscription_links
                        .iter()
                        .find(|s| s.registration_id == subscriber.subscription_registration_id)
                    {
                        self.client_proxy.on_unavailable_image(
                            image.correlation_id,
                            sub.registration_id,
                            sub.stream_id,
                            &sub.channel,
                        );
                    }
                }
            }
            if releasable {
                let image = self.images.swap_remove(index);
                let counters = self.cnc.counters();
                for subscriber in &image.subscribers {
                    let _ = counters.free(subscriber.position.id());
                }
                let _ = counters.free(image.hwm.id());
                let _ = counters.free(image.rebuild.id());
                let log_file = image.log_file().clone();
                drop(image);
                if std::fs::remove_file(&log_file).is_err() {
                    self.cnc
                        .system_counters()
                        .get(system_counters::FREE_FAILS)
                        .increment();
                }
                continue;
            }
            index += 1;
        }
    }

    /// Creates and initialises a publication log buffer (`newPublicationLog` +
    /// `initialiseLogBufferPosition`). Returns the log, its file and the start position.
    fn create_publication_log(
        &mut self,
        registration_id: i64,
        session_id: i32,
        stream_id: i32,
        is_exclusive: bool,
        params: &PublicationParams,
    ) -> Result<(LogBuffers, PathBuf, i64), CommandFailure> {
        let (initial_term_id, term_id, term_offset) = params.position.unwrap_or_else(|| {
            let id = initial_session_id();
            (id, id, 0)
        });

        let log_file = self
            .publications_dir
            .join(format!("{registration_id}.logbuffer"));
        let log_buffers = LogBuffers::create(
            &log_file,
            params.term_length as i32,
            self.config.file_page_size as i32,
        )
        .map_err(|e| {
            CommandFailure::new(
                ErrorCode::StorageSpace,
                format!("failed to create log buffer: {e}"),
            )
        })?;

        let metadata = log_buffers.metadata();
        let mut default_header = [0u8; data::HEADER_LENGTH];
        default_header[aeron_protocol::frame::FLAGS_FIELD_OFFSET] = data::BEGIN_AND_END_FLAGS;
        default_header[aeron_protocol::frame::TYPE_FIELD_OFFSET
            ..aeron_protocol::frame::TYPE_FIELD_OFFSET + 2]
            .copy_from_slice(&aeron_protocol::frame::frame_type::DATA.to_le_bytes());
        default_header[data::TERM_OFFSET_FIELD_OFFSET..data::TERM_OFFSET_FIELD_OFFSET + 4]
            .copy_from_slice(&term_offset.to_le_bytes());
        default_header[data::SESSION_ID_FIELD_OFFSET..data::SESSION_ID_FIELD_OFFSET + 4]
            .copy_from_slice(&session_id.to_le_bytes());
        default_header[data::STREAM_ID_FIELD_OFFSET..data::STREAM_ID_FIELD_OFFSET + 4]
            .copy_from_slice(&stream_id.to_le_bytes());
        default_header[data::TERM_ID_FIELD_OFFSET..data::TERM_ID_FIELD_OFFSET + 4]
            .copy_from_slice(&initial_term_id.to_le_bytes());
        metadata.store_default_frame_header(&default_header);
        metadata.set_correlation_id(registration_id);
        metadata.set_initial_term_id(initial_term_id);
        metadata.set_mtu_length(params.mtu_length as i32);
        metadata.set_publication_window_length(params.publication_window_length as i32);
        metadata.set_max_resend(self.config.max_resend);
        metadata.set_sparse(params.sparse);
        metadata.set_signal_eos(params.signal_eos);
        metadata.set_spies_simulate_connection(self.config.spies_simulate_connection);
        metadata.set_is_publication_revoked(false);
        metadata.set_log_type(if is_exclusive {
            LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION
        } else {
            LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION
        });
        metadata.set_untethered_window_limit_timeout_ns(params.untethered_window_limit_timeout_ns);
        metadata.set_untethered_linger_timeout_ns(params.untethered_linger_timeout_ns);
        metadata.set_untethered_resting_timeout_ns(params.untethered_resting_timeout_ns);
        metadata.set_linger_timeout_ns(params.linger_timeout_ns);

        // Tail counters (`initialiseLogBufferPosition`).
        let active_index = index_by_term(initial_term_id, term_id);
        metadata.set_raw_tail(active_index, pack_tail(term_id, term_offset));
        for i in 1..PARTITION_COUNT {
            let index = (active_index + i) % PARTITION_COUNT;
            metadata.initialise_tail_with_term_id(
                index,
                term_id
                    .wrapping_add(i as i32)
                    .wrapping_sub(PARTITION_COUNT as i32),
            );
        }
        metadata.set_active_term_count_ordered(term_id.wrapping_sub(initial_term_id));
        // Acts as the release fence for the writes above.
        metadata.set_end_of_stream_position(i64::MAX);

        let start_position = compute_position(
            term_id,
            term_offset,
            position_bits_to_shift(params.term_length as i32),
            initial_term_id,
        );
        Ok((log_buffers, log_file, start_position))
    }

    /// Links a subscription to a publication: allocates the subscriber position at the join
    /// position and sends `ON_AVAILABLE_IMAGE`.
    fn link(&mut self, publication_index: usize, subscription_index: usize) -> CommandOutcome {
        let now_ns = self.nano_clock.nano_time();
        let sub = &self.subscription_links[subscription_index];
        let publication = &mut self.ipc_publications[publication_index];
        let join_position = publication.join_position();
        let counters = self.cnc.counters();
        let position = stream_counters::allocate_subscriber_position(
            counters,
            sub.client_id,
            sub.registration_id,
            publication.session_id(),
            sub.stream_id,
            &sub.channel,
            join_position,
        )
        .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let _ = counters.set_counter_reference_id(position.id(), publication.registration_id());
        position.set_ordered(join_position);
        publication.add_subscriber(IpcSubscriber {
            subscription_registration_id: sub.registration_id,
            position,
            tether: sub.tether,
            rejoin: sub.rejoin,
            untethered_state: UntetheredState::Active,
            time_of_last_update_ns: now_ns,
        });
        self.client_proxy.on_available_image(
            publication.registration_id(),
            publication.stream_id(),
            publication.session_id(),
            sub.registration_id,
            position.id(),
            &publication.log_file().to_string_lossy(),
            IPC_CHANNEL,
        );
        Ok(())
    }

    fn link_ipc_subscriptions(&mut self, publication_index: usize) {
        for subscription_index in 0..self.subscription_links.len() {
            let sub = &self.subscription_links[subscription_index];
            let publication = &self.ipc_publications[publication_index];
            if sub.matches(publication)
                && !publication.is_linked(sub.registration_id)
                && publication.is_accepting_subscriptions()
            {
                if let Err(failure) = self.link(publication_index, subscription_index) {
                    self.record_error(&failure.message);
                }
            }
        }
    }

    fn on_remove_publication(
        &mut self,
        registration_id: i64,
        correlation_id: i64,
        revoke: bool,
    ) -> CommandOutcome {
        let index = self
            .publication_links
            .iter()
            .position(|l| l.registration_id == registration_id)
            .ok_or_else(|| {
                CommandFailure::new(
                    ErrorCode::UnknownPublication,
                    format!("unknown publication: {registration_id}"),
                )
            })?;
        let link = self.publication_links.swap_remove(index);
        if let Some(publication) = self
            .ipc_publications
            .iter_mut()
            .find(|p| p.registration_id() == link.publication_registration_id)
        {
            if revoke {
                publication.revoke();
            }
            publication.dec_ref();
        } else if let Some(publication) = self
            .network_publications
            .iter_mut()
            .find(|p| p.registration_id == link.publication_registration_id)
        {
            if revoke {
                publication.revoke();
            }
            publication.dec_ref();
        }
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    fn on_add_subscription(
        &mut self,
        channel: &str,
        stream_id: i32,
        registration_id: i64,
        client_id: i64,
    ) -> CommandOutcome {
        let uri = Self::parse_channel(channel)?;
        if uri.is_spy() {
            return Err(CommandFailure::new(
                ErrorCode::NotSupported,
                format!("spy subscriptions are not supported yet: channel={channel}"),
            ));
        }
        let session_id = uri_i32(&uri, param::SESSION_ID)?;
        let tether =
            uri_param(&uri, param::TETHER, parse_bool)?.unwrap_or(self.config.tether_subscriptions);
        let rejoin =
            uri_param(&uri, param::REJOIN, parse_bool)?.unwrap_or(self.config.rejoin_stream);
        if let Some(cc) = uri.get(param::CONGESTION_CONTROL) {
            congestion_control::for_channel(Some(cc), 1408, 65536, 65536, 0)
                .map_err(|e| CommandFailure::invalid_channel(format!("{e}: channel={channel}")))?;
        }
        let udp_channel =
            if uri.is_udp() {
                Some(UdpChannel::from_uri(uri, channel).map_err(|e| {
                    CommandFailure::invalid_channel(format!("{e}: channel={channel}"))
                })?)
            } else {
                None
            };
        self.get_or_add_client(client_id)?;
        let (endpoint_id, status_id) = match &udp_channel {
            Some(udp_channel) => {
                let index = self.get_or_create_receive_endpoint(udp_channel)?;
                let entry = &mut self.receive_endpoints[index];
                entry.ref_count += 1;
                let _ = self.receiver_proxy.send(ReceiverCommand::AddSubscription {
                    endpoint_id: entry.id,
                    stream_id,
                });
                (Some(entry.id), entry.status.id())
            }
            None => (None, NO_ID_ALLOCATED),
        };

        self.subscription_links.push(SubscriptionLink {
            registration_id,
            client_id,
            stream_id,
            channel: channel.to_string(),
            session_id,
            tether,
            rejoin,
            endpoint_id,
        });
        self.client_proxy.send(
            event::ON_SUBSCRIPTION_READY,
            &SubscriptionReady {
                correlation_id: registration_id,
                channel_status_indicator_id: status_id,
            },
        );
        if endpoint_id.is_some() {
            let subscription_index = self.subscription_links.len() - 1;
            for image_index in 0..self.images.len() {
                if self.subscription_links[subscription_index]
                    .matches_image(&self.images[image_index])
                    && self.images[image_index].state() == PublicationImageState::Active
                {
                    self.link_image(image_index, subscription_index)?;
                }
            }
            return Ok(());
        }
        let subscription_index = self.subscription_links.len() - 1;
        for publication_index in 0..self.ipc_publications.len() {
            let publication = &self.ipc_publications[publication_index];
            if self.subscription_links[subscription_index].matches(publication)
                && publication.is_accepting_subscriptions()
            {
                self.link(publication_index, subscription_index)?;
            }
        }
        Ok(())
    }

    /// Detaches and frees a subscription's positions from all publications and images.
    fn cleanup_subscription_link(&mut self, link: &SubscriptionLink) {
        let registration_id = link.registration_id;
        for publication in &mut self.ipc_publications {
            if let Some(counter_id) = publication.remove_subscriber(registration_id) {
                let _ = self.cnc.counters().free(counter_id);
            }
        }
        for image in &mut self.images {
            if let Some(index) = image
                .subscribers
                .iter()
                .position(|s| s.subscription_registration_id == registration_id)
            {
                let subscriber = image.subscribers.swap_remove(index);
                let _ = self.cnc.counters().free(subscriber.position.id());
            }
        }
        if let Some(endpoint_id) = link.endpoint_id {
            let _ = self
                .receiver_proxy
                .send(ReceiverCommand::RemoveSubscription {
                    endpoint_id,
                    stream_id: link.stream_id,
                });
            if let Some(index) = self
                .receive_endpoints
                .iter()
                .position(|e| e.id == endpoint_id)
            {
                self.receive_endpoints[index].ref_count -= 1;
                if self.receive_endpoints[index].ref_count <= 0 {
                    let entry = self.receive_endpoints.swap_remove(index);
                    entry.status.set_ordered(channel_status::CLOSING);
                    let _ = self
                        .receiver_proxy
                        .send(ReceiverCommand::RemoveEndpoint(entry.id));
                    for (_, _, local_address) in &entry.destinations {
                        let _ = self.cnc.counters().free(local_address.id());
                    }
                    let _ = self.cnc.counters().free(entry.status.id());
                }
            }
        }
    }

    fn on_remove_subscription(
        &mut self,
        registration_id: i64,
        correlation_id: i64,
    ) -> CommandOutcome {
        let Some(index) = self
            .subscription_links
            .iter()
            .position(|s| s.registration_id == registration_id)
        else {
            return Err(CommandFailure::new(
                ErrorCode::UnknownSubscription,
                format!("unknown subscription: {registration_id}"),
            ));
        };
        let link = self.subscription_links.remove(index);
        self.cleanup_subscription_link(&link);
        self.client_proxy.operation_succeeded(correlation_id);
        Ok(())
    }

    fn on_client_keepalive(&mut self, client_id: i64) {
        let now_ms = self.epoch_clock.time();
        if let Some(client) = self.clients.iter().find(|c| c.client_id == client_id) {
            client.heartbeat.set_ordered(now_ms);
        }
    }

    fn on_client_close(&mut self, client_id: i64) {
        if let Some(client) = self.clients.iter_mut().find(|c| c.client_id == client_id) {
            client.closed_by_command = true;
            client.heartbeat.set_ordered(0);
        }
    }

    fn on_add_counter(
        &mut self,
        type_id: i32,
        key: &[u8],
        label: &[u8],
        correlation_id: i64,
        client_id: i64,
    ) -> CommandOutcome {
        self.get_or_add_client(client_id)?;
        let key = &key[..key.len().min(aeron_agrona::counters::MAX_KEY_LENGTH)];
        let label = String::from_utf8_lossy(label);
        let counters = self.cnc.counters();
        let counter_id = counters
            .allocate_with_key(type_id, key, &label)
            .map_err(|e| CommandFailure::generic(e.to_string()))?;
        let _ = counters.set_counter_registration_id(counter_id, correlation_id);
        let _ = counters.set_counter_owner_id(counter_id, client_id);
        self.counter_links.push(CounterLink {
            registration_id: correlation_id,
            client_id,
            counter_id,
        });
        self.client_proxy
            .on_counter_ready(correlation_id, counter_id);
        Ok(())
    }

    fn on_remove_counter(&mut self, registration_id: i64, correlation_id: i64) -> CommandOutcome {
        let index = self
            .counter_links
            .iter()
            .position(|l| l.registration_id == registration_id)
            .ok_or_else(|| {
                CommandFailure::new(
                    ErrorCode::UnknownCounter,
                    format!("unknown counter: {registration_id}"),
                )
            })?;
        let link = self.counter_links.swap_remove(index);
        self.client_proxy.operation_succeeded(correlation_id);
        self.client_proxy
            .on_unavailable_counter(registration_id, link.counter_id);
        let _ = self.cnc.counters().free(link.counter_id);
        Ok(())
    }

    fn on_terminate_driver(&mut self, token: &[u8]) {
        if self.termination_requested {
            return;
        }
        if self
            .termination_validator
            .allow_termination(&self.config.aeron_dir, token)
        {
            self.termination_requested = true;
            if let Some(hook) = self.termination_hook.as_mut() {
                hook();
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // Timers and resource management
    // ---------------------------------------------------------------------------------------

    fn process_timers(&mut self, now_ns: i64) -> usize {
        if self.timer_check_deadline_ns - now_ns >= 0 {
            return 0;
        }
        self.timer_check_deadline_ns = now_ns + self.config.timer_interval_ns;
        let now_ms = self.epoch_clock.time();
        self.cnc.heartbeat(now_ms);
        self.check_clients(now_ms);
        self.check_ipc_publications(now_ns);
        self.check_network_publications(now_ns);
        self.check_images(now_ns);
        1
    }

    fn check_clients(&mut self, now_ms: i64) {
        let mut timed_out = Vec::new();
        for client in &mut self.clients {
            if now_ms > client.heartbeat.get() + client.liveness_timeout_ms {
                client.reached_end_of_life = true;
                if !client.closed_by_command {
                    self.cnc
                        .system_counters()
                        .get(system_counters::CLIENT_TIMEOUTS)
                        .increment();
                    self.client_proxy.on_client_timeout(client.client_id);
                }
                self.client_proxy
                    .on_unavailable_counter(client.client_id, client.heartbeat.id());
                timed_out.push((client.client_id, client.heartbeat.id()));
            }
        }
        if timed_out.is_empty() {
            return;
        }
        self.clients.retain(|c| !c.reached_end_of_life);

        for (client_id, heartbeat_counter_id) in timed_out {
            let _ = self.cnc.counters().free(heartbeat_counter_id);

            // Publication links release their reference (Req 8.6).
            let (released, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.publication_links)
                .into_iter()
                .partition(|l| l.client_id == client_id);
            self.publication_links = kept;
            for link in released {
                if let Some(p) = self
                    .ipc_publications
                    .iter_mut()
                    .find(|p| p.registration_id() == link.publication_registration_id)
                {
                    p.dec_ref();
                } else if let Some(p) = self
                    .network_publications
                    .iter_mut()
                    .find(|p| p.registration_id == link.publication_registration_id)
                {
                    p.dec_ref();
                }
            }

            // Subscriptions are closed and their positions freed.
            let (closed, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.subscription_links)
                .into_iter()
                .partition(|s| s.client_id == client_id);
            self.subscription_links = kept;
            for sub in closed {
                self.cleanup_subscription_link(&sub);
            }

            // Counters are freed and reported unavailable.
            let (freed, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.counter_links)
                .into_iter()
                .partition(|l| l.client_id == client_id);
            self.counter_links = kept;
            for link in freed {
                self.client_proxy
                    .on_unavailable_counter(link.registration_id, link.counter_id);
                let _ = self.cnc.counters().free(link.counter_id);
            }
        }
    }

    fn notify_unavailable_images(&mut self, publication_index: usize) {
        let publication = &self.ipc_publications[publication_index];
        for subscriber in publication.subscribers() {
            if let Some(sub) = self
                .subscription_links
                .iter()
                .find(|s| s.registration_id == subscriber.subscription_registration_id)
            {
                self.client_proxy.on_unavailable_image(
                    publication.registration_id(),
                    sub.registration_id,
                    sub.stream_id,
                    &sub.channel,
                );
            }
        }
    }

    fn check_ipc_publications(&mut self, now_ns: i64) {
        let mut index = 0;
        while index < self.ipc_publications.len() {
            // Untethered subscribers (Req 11.3).
            let events = self.ipc_publications[index].check_untethered_subscriptions(now_ns);
            for event in events {
                match event {
                    UntetheredEvent::Unavailable {
                        subscription_registration_id,
                    } => {
                        if let Some(sub) = self
                            .subscription_links
                            .iter()
                            .find(|s| s.registration_id == subscription_registration_id)
                        {
                            let p = &self.ipc_publications[index];
                            self.client_proxy.on_unavailable_image(
                                p.registration_id(),
                                sub.registration_id,
                                sub.stream_id,
                                &sub.channel,
                            );
                        }
                    }
                    UntetheredEvent::Rejoined {
                        subscription_registration_id,
                        position_counter_id,
                        ..
                    } => {
                        let p = &self.ipc_publications[index];
                        self.client_proxy.on_available_image(
                            p.registration_id(),
                            p.stream_id(),
                            p.session_id(),
                            subscription_registration_id,
                            position_counter_id,
                            &p.log_file().to_string_lossy(),
                            IPC_CHANNEL,
                        );
                    }
                    UntetheredEvent::Removed {
                        position_counter_id,
                    } => {
                        let _ = self.cnc.counters().free(position_counter_id);
                    }
                }
            }

            if self.ipc_publications[index].on_time_event(now_ns) {
                // Transitioned to linger: linked subscriptions see the image go away.
                self.notify_unavailable_images(index);
            }

            if self.ipc_publications[index].is_linger_expired(now_ns) {
                let mut publication = self.ipc_publications.swap_remove(index);
                publication.mark_done();
                let counters = self.cnc.counters();
                for (_, counter_id) in publication.remove_all_subscribers() {
                    let _ = counters.free(counter_id);
                }
                let _ = counters.free(publication.publisher_pos().id());
                let _ = counters.free(publication.publisher_limit().id());
                let log_file = publication.log_file().clone();
                drop(publication);
                if std::fs::remove_file(&log_file).is_err() {
                    self.cnc
                        .system_counters()
                        .get(system_counters::FREE_FAILS)
                        .increment();
                }
                continue;
            }
            index += 1;
        }
    }

    fn track_stream_positions(&mut self) -> usize {
        let ipc: usize = self
            .ipc_publications
            .iter_mut()
            .map(|p| p.update_publisher_position_and_limit() as usize)
            .sum();
        let network: usize = self
            .network_publications
            .iter_mut()
            .map(|p| p.update_publisher_position_and_limit())
            .sum();
        let images: usize = self.images.iter_mut().map(|i| i.track_subscribers()).sum();
        ipc + network + images
    }

    /// One duty cycle: commands, timers and stream positions.
    pub fn do_work_at(&mut self, now_ns: i64) -> usize {
        let mut work = self.process_commands();
        work += self.process_events();
        work += self.process_timers(now_ns);
        work += self.track_stream_positions();
        if let Some(sender) = self.sender.as_mut() {
            work += sender.do_work_at(now_ns);
        }
        if let Some(receiver) = self.receiver.as_mut() {
            work += receiver.do_work_at(now_ns);
        }
        work
    }
}

impl Agent for DriverConductor {
    fn do_work(&mut self) -> AgentResult<i32> {
        let now_ns = self.nano_clock.nano_time();
        if self.termination_requested {
            return Err(aeron_agrona::AgentError::Terminated);
        }
        Ok(self.do_work_at(now_ns) as i32)
    }

    fn on_close(&mut self) {
        if self.config.dir_delete_on_shutdown {
            let _ = self.cnc.delete_dir();
        }
    }

    fn role_name(&self) -> &str {
        "driver-conductor"
    }
}

/// Random 64-bit id (receiver ids).
fn random_i64() -> i64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    hasher.finish() as i64
}

/// Randomised starting id (`BitUtil.generateRandomisedId`).
fn initial_session_id() -> i32 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0),
    );
    hasher.finish() as i32
}
