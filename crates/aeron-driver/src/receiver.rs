//! Receiver agent and receive channel endpoints (`io.aeron.driver.Receiver`,
//! `io.aeron.driver.media.ReceiveChannelEndpoint`, `DataPacketDispatcher` at 1.53.0),
//! Req 10.2, 10.6, 13.

use std::net::SocketAddr;
use std::sync::mpsc;
use std::sync::Arc;

use aeron_agrona::{Agent, AgentResult, AtomicCounter, NanoClock};
use aeron_protocol::cnc::CncFile;
use aeron_protocol::frame::{frame_type, rttm, status_message};
use aeron_protocol::logbuffer::check_term_length;

use crate::config::{validate_mtu_length, MAX_UDP_PAYLOAD_LENGTH};
use crate::publication_image::{ImageCounters, ReceiverImage};
use crate::system_counters::{self, SystemCounters};
use crate::udp_channel::{UdpChannel, UdpTransport};
use crate::wire::{self, DataView, RttmView, SetupView};

/// Interval for re-eliciting a SETUP or retrying an image creation (`PENDING_SETUPS_TIMEOUT_NS`).
pub const PENDING_SETUPS_TIMEOUT_NS: i64 = 100_000_000;
/// Max datagrams read per endpoint per duty cycle.
const RECEIVE_BATCH: usize = 64;

/// System counters updated by the receiver.
#[derive(Debug, Clone, Copy)]
pub struct ReceiverCounters {
    pub bytes_received: AtomicCounter<'static>,
    pub invalid_packets: AtomicCounter<'static>,
    pub nak_messages_sent: AtomicCounter<'static>,
    pub loss_gap_fills: AtomicCounter<'static>,
    pub errors: AtomicCounter<'static>,
    pub image: ImageCounters,
}

impl ReceiverCounters {
    pub fn new(counters: &SystemCounters<'static>) -> Self {
        Self {
            bytes_received: counters.get(system_counters::BYTES_RECEIVED),
            invalid_packets: counters.get(system_counters::INVALID_PACKETS),
            nak_messages_sent: counters.get(system_counters::NAK_MESSAGES_SENT),
            loss_gap_fills: counters.get(system_counters::LOSS_GAP_FILLS),
            errors: counters.get(system_counters::ERRORS),
            image: ImageCounters {
                heartbeats_received: counters.get(system_counters::HEARTBEATS_RECEIVED),
                flow_control_under_runs: counters.get(system_counters::FLOW_CONTROL_UNDER_RUNS),
                flow_control_over_runs: counters.get(system_counters::FLOW_CONTROL_OVER_RUNS),
                status_messages_sent: counters.get(system_counters::STATUS_MESSAGES_SENT),
            },
        }
    }
}

/// An outstanding SETUP elicitation or image creation for `(session, stream)`.
#[derive(Debug, Clone, Copy)]
struct PendingSetup {
    session_id: i32,
    stream_id: i32,
    deadline_ns: i64,
}

/// Destination id of the single transport of a non-MDS endpoint.
pub const DEFAULT_DESTINATION_ID: i64 = 0;

/// One socket of a receive channel endpoint (`ReceiveDestinationTransport`).
#[derive(Debug)]
pub struct ReceiveDestination {
    /// Registration id of the add-destination command, or [`DEFAULT_DESTINATION_ID`].
    pub id: i64,
    transport: UdpTransport,
    channel: UdpChannel,
}

impl ReceiveDestination {
    pub fn new(id: i64, transport: UdpTransport, channel: UdpChannel) -> Self {
        Self {
            id,
            transport,
            channel,
        }
    }

    /// Where status messages and NAKs go for an image whose datagrams come from `src`.
    fn control_address_for(&self, src: SocketAddr) -> SocketAddr {
        if self.channel.is_multicast() || self.channel.has_explicit_control() {
            self.channel.remote_control().unwrap_or(src)
        } else {
            src
        }
    }

    fn send(&self, buffer: &[u8], to: SocketAddr, counters: &ReceiverCounters) {
        if self.transport.send_to(buffer, to).is_err() {
            counters.errors.increment();
        }
    }
}

/// UDP transports receiving for one or more subscriptions: one for a normal channel, any
/// number for a multi-destination (`control-mode=manual`) subscription.
#[derive(Debug)]
pub struct ReceiveChannelEndpoint {
    pub id: i64,
    destinations: Vec<ReceiveDestination>,
    channel: UdpChannel,
    receiver_id: i64,
    group_tag: Option<i64>,
    subscriptions: Vec<(i32, i32)>,
    pending_elicits: Vec<PendingSetup>,
    pending_images: Vec<PendingSetup>,
    next_control_elicit_ns: i64,
}

impl ReceiveChannelEndpoint {
    pub fn new(id: i64, transport: UdpTransport, channel: UdpChannel, receiver_id: i64) -> Self {
        let mut endpoint = Self::new_multi_destination(id, channel.clone(), receiver_id);
        endpoint.destinations.push(ReceiveDestination::new(
            DEFAULT_DESTINATION_ID,
            transport,
            channel,
        ));
        endpoint
    }

    /// An MDS endpoint; destinations are added with [`ReceiverCommand::AddDestination`].
    pub fn new_multi_destination(id: i64, channel: UdpChannel, receiver_id: i64) -> Self {
        let group_tag = channel
            .uri()
            .get(aeron_protocol::uri::param::GROUP_TAG)
            .and_then(|v| v.trim().parse::<i64>().ok());
        Self {
            id,
            destinations: Vec::new(),
            channel,
            receiver_id,
            group_tag,
            subscriptions: Vec::new(),
            pending_elicits: Vec::new(),
            pending_images: Vec::new(),
            next_control_elicit_ns: 0,
        }
    }

    pub fn channel(&self) -> &UdpChannel {
        &self.channel
    }

    fn destination(&self, id: i64) -> Option<&ReceiveDestination> {
        self.destinations.iter().find(|d| d.id == id)
    }

    fn is_subscribed(&self, stream_id: i32) -> bool {
        self.subscriptions
            .iter()
            .any(|(s, n)| *s == stream_id && *n > 0)
    }

    fn send_setup_eliciting_sm(
        &self,
        destination: &ReceiveDestination,
        to: SocketAddr,
        session_id: i32,
        stream_id: i32,
        counters: &ReceiverCounters,
    ) {
        let mut b = [0u8; wire::SM_WITH_GROUP_TAG_LENGTH];
        let n = wire::write_status_message(
            &mut b,
            status_message::SEND_SETUP_FLAG,
            session_id,
            stream_id,
            0,
            0,
            0,
            self.receiver_id,
            self.group_tag,
        );
        destination.send(&b[..n], to, counters);
        counters.image.status_messages_sent.increment();
    }

    /// `true` when a pending entry for `(session, stream)` is still in effect; otherwise
    /// records a new one.
    fn check_pending(
        pending: &mut Vec<PendingSetup>,
        session_id: i32,
        stream_id: i32,
        now_ns: i64,
    ) -> bool {
        pending.retain(|p| now_ns - p.deadline_ns < 0);
        if pending
            .iter()
            .any(|p| p.session_id == session_id && p.stream_id == stream_id)
        {
            return true;
        }
        pending.push(PendingSetup {
            session_id,
            stream_id,
            deadline_ns: now_ns + PENDING_SETUPS_TIMEOUT_NS,
        });
        false
    }

    /// Rate limits SETUP elicitation for an unknown source.
    fn is_elicit_pending(&mut self, session_id: i32, stream_id: i32, now_ns: i64) -> bool {
        Self::check_pending(&mut self.pending_elicits, session_id, stream_id, now_ns)
    }

    /// De-duplicates image creation requests while the conductor creates the image.
    fn is_image_pending(&mut self, session_id: i32, stream_id: i32, now_ns: i64) -> bool {
        Self::check_pending(&mut self.pending_images, session_id, stream_id, now_ns)
    }

    fn clear_pending(&mut self, session_id: i32, stream_id: i32) {
        let keep = |p: &PendingSetup| !(p.session_id == session_id && p.stream_id == stream_id);
        self.pending_elicits.retain(keep);
        self.pending_images.retain(keep);
    }
}

/// Commands from the conductor to the receiver (`ReceiverProxy`).
#[derive(Debug)]
pub enum ReceiverCommand {
    AddEndpoint(Box<ReceiveChannelEndpoint>),
    RemoveEndpoint(i64),
    AddSubscription {
        endpoint_id: i64,
        stream_id: i32,
    },
    RemoveSubscription {
        endpoint_id: i64,
        stream_id: i32,
    },
    AddImage(Box<ReceiverImage>),
    /// Adds a transport to an MDS endpoint (`ADD_RCV_DESTINATION`).
    AddDestination {
        endpoint_id: i64,
        destination: Box<ReceiveDestination>,
    },
    /// Removes a transport from an MDS endpoint (`REMOVE_RCV_DESTINATION`).
    RemoveDestination {
        endpoint_id: i64,
        destination_id: i64,
    },
}

/// Request to create an image after a SETUP (`DriverConductorProxy.createPublicationImage`).
#[derive(Debug, Clone)]
pub struct CreateImageRequest {
    pub endpoint_id: i64,
    pub destination_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub initial_term_id: i32,
    pub active_term_id: i32,
    pub term_offset: i32,
    pub term_length: i32,
    pub mtu_length: i32,
    pub source_address: SocketAddr,
    pub control_address: SocketAddr,
}

/// Events from the network agents to the conductor.
#[derive(Debug)]
pub enum ConductorEvent {
    CreateImage(CreateImageRequest),
}

/// The receiver agent.
pub struct Receiver {
    commands: mpsc::Receiver<ReceiverCommand>,
    events: mpsc::Sender<ConductorEvent>,
    endpoints: Vec<ReceiveChannelEndpoint>,
    images: Vec<ReceiverImage>,
    counters: ReceiverCounters,
    clock: Arc<dyn NanoClock + Send + Sync>,
    buffer: Vec<u8>,
    // Keeps the CnC mapping behind the counters alive.
    _cnc: Arc<CncFile>,
}

impl std::fmt::Debug for Receiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Receiver")
            .field("endpoints", &self.endpoints.len())
            .field("images", &self.images.len())
            .finish_non_exhaustive()
    }
}

impl Receiver {
    pub fn new(
        commands: mpsc::Receiver<ReceiverCommand>,
        events: mpsc::Sender<ConductorEvent>,
        counters: ReceiverCounters,
        clock: Arc<dyn NanoClock + Send + Sync>,
        cnc: Arc<CncFile>,
    ) -> Self {
        Self {
            commands,
            events,
            endpoints: Vec::new(),
            images: Vec::new(),
            counters,
            clock,
            buffer: vec![0u8; MAX_UDP_PAYLOAD_LENGTH],
            _cnc: cnc,
        }
    }

    /// Images currently receiving (diagnostics).
    pub fn image_count(&self) -> usize {
        self.images.len()
    }

    fn drop_images(&mut self, pred: impl Fn(&ReceiverImage) -> bool) {
        self.images.retain(|image| {
            if pred(image) {
                image.shared().set_inactive();
                false
            } else {
                true
            }
        });
    }

    fn process_commands(&mut self) -> usize {
        let mut work = 0;
        while let Ok(command) = self.commands.try_recv() {
            work += 1;
            match command {
                ReceiverCommand::AddEndpoint(endpoint) => self.endpoints.push(*endpoint),
                ReceiverCommand::RemoveEndpoint(id) => {
                    self.endpoints.retain(|e| e.id != id);
                    self.drop_images(|i| i.endpoint_id == id);
                }
                ReceiverCommand::AddSubscription {
                    endpoint_id,
                    stream_id,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        match e.subscriptions.iter_mut().find(|(s, _)| *s == stream_id) {
                            Some((_, n)) => *n += 1,
                            None => e.subscriptions.push((stream_id, 1)),
                        }
                        e.next_control_elicit_ns = 0;
                    }
                }
                ReceiverCommand::RemoveSubscription {
                    endpoint_id,
                    stream_id,
                } => {
                    let mut unsubscribed = false;
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        if let Some(entry) =
                            e.subscriptions.iter_mut().find(|(s, _)| *s == stream_id)
                        {
                            entry.1 -= 1;
                            unsubscribed = entry.1 <= 0;
                        }
                        e.subscriptions.retain(|(_, n)| *n > 0);
                    }
                    if unsubscribed {
                        self.drop_images(|i| {
                            i.endpoint_id == endpoint_id && i.stream_id == stream_id
                        });
                    }
                }
                ReceiverCommand::AddDestination {
                    endpoint_id,
                    destination,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        e.destinations.push(*destination);
                        e.next_control_elicit_ns = 0;
                    }
                }
                ReceiverCommand::RemoveDestination {
                    endpoint_id,
                    destination_id,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        e.destinations.retain(|d| d.id != destination_id);
                    }
                    for image in &mut self.images {
                        if image.endpoint_id == endpoint_id {
                            image.retain_controls(0, |d| d != destination_id);
                        }
                    }
                }
                ReceiverCommand::AddImage(image) => {
                    if let Some(e) = self
                        .endpoints
                        .iter_mut()
                        .find(|e| e.id == image.endpoint_id)
                    {
                        e.clear_pending(image.session_id, image.stream_id);
                        if e.is_subscribed(image.stream_id) {
                            self.images.push(*image);
                            continue;
                        }
                    }
                    image.shared().set_inactive();
                }
            }
        }
        work
    }

    fn poll_endpoints(&mut self, now_ns: i64) -> usize {
        let mut work = 0;
        for endpoint_index in 0..self.endpoints.len() {
            for destination_index in 0..self.endpoints[endpoint_index].destinations.len() {
                for _ in 0..RECEIVE_BATCH {
                    let received = self.endpoints[endpoint_index].destinations[destination_index]
                        .transport
                        .recv_from(&mut self.buffer);
                    let (length, src) = match received {
                        Ok(Some(r)) => r,
                        Ok(None) => break,
                        Err(_) => {
                            self.counters.errors.increment();
                            break;
                        }
                    };
                    self.counters.bytes_received.get_and_add(length as i64);
                    work += 1;
                    self.on_datagram(endpoint_index, destination_index, length, src, now_ns);
                }
            }
        }
        work
    }

    fn on_datagram(
        &mut self,
        endpoint_index: usize,
        destination_index: usize,
        length: usize,
        src: SocketAddr,
        now_ns: i64,
    ) {
        let packet = &self.buffer[..length];
        let Some(header) = wire::common_header(packet) else {
            self.counters.invalid_packets.increment();
            return;
        };
        if length < wire::min_length(header.frame_type) {
            self.counters.invalid_packets.increment();
            return;
        }
        let endpoint = &mut self.endpoints[endpoint_index];
        let endpoint_id = endpoint.id;
        let destination_id = endpoint.destinations[destination_index].id;
        let control_address = endpoint.destinations[destination_index].control_address_for(src);
        match header.frame_type {
            frame_type::DATA | frame_type::PAD => {
                let data = DataView(packet);
                let (session_id, stream_id) = (data.session_id(), data.stream_id());
                if let Some(image) = self.images.iter_mut().find(|i| {
                    i.endpoint_id == endpoint_id
                        && i.session_id == session_id
                        && i.stream_id == stream_id
                }) {
                    image.on_destination_packet(destination_id, control_address, now_ns);
                    image.insert_packet(packet, now_ns, &self.counters.image);
                } else if endpoint.is_subscribed(stream_id)
                    && !endpoint.is_elicit_pending(session_id, stream_id, now_ns)
                {
                    // Data from an unknown source: ask it for a SETUP.
                    let destination = &endpoint.destinations[destination_index];
                    endpoint.send_setup_eliciting_sm(
                        destination,
                        control_address,
                        session_id,
                        stream_id,
                        &self.counters,
                    );
                }
            }
            frame_type::SETUP => {
                let setup = SetupView(packet);
                let (session_id, stream_id) = (setup.session_id(), setup.stream_id());
                if !endpoint.is_subscribed(stream_id) {
                    return;
                }
                if let Some(image) = self.images.iter_mut().find(|i| {
                    i.endpoint_id == endpoint_id
                        && i.session_id == session_id
                        && i.stream_id == stream_id
                }) {
                    // A known image heard on another destination (MDS) starts sending status
                    // messages there too.
                    image.on_destination_packet(destination_id, control_address, now_ns);
                    return;
                }
                if check_term_length(setup.term_length() as i64).is_err()
                    || validate_mtu_length(setup.mtu() as usize).is_err()
                {
                    self.counters.invalid_packets.increment();
                    return;
                }
                if endpoint.is_image_pending(session_id, stream_id, now_ns) {
                    return;
                }
                let request = CreateImageRequest {
                    endpoint_id,
                    destination_id,
                    session_id,
                    stream_id,
                    initial_term_id: setup.initial_term_id(),
                    active_term_id: setup.active_term_id(),
                    term_offset: setup.term_offset(),
                    term_length: setup.term_length(),
                    mtu_length: setup.mtu(),
                    source_address: src,
                    control_address,
                };
                let _ = self.events.send(ConductorEvent::CreateImage(request));
            }
            frame_type::RTTM => {
                let msg = RttmView(packet);
                if !msg.is_reply_requested() {
                    let (session_id, stream_id) = (msg.session_id(), msg.stream_id());
                    if let Some(image) = self.images.iter_mut().find(|i| {
                        i.endpoint_id == endpoint_id
                            && i.session_id == session_id
                            && i.stream_id == stream_id
                    }) {
                        image.on_rtt_measurement(
                            now_ns,
                            msg.echo_timestamp(),
                            msg.reception_delta(),
                        );
                    }
                } else {
                    let mut frame = [0u8; rttm::HEADER_LENGTH];
                    wire::write_rttm(
                        &mut frame,
                        0,
                        msg.session_id(),
                        msg.stream_id(),
                        msg.echo_timestamp(),
                        0,
                        endpoint.receiver_id,
                    );
                    endpoint.destinations[destination_index].send(&frame, src, &self.counters);
                }
            }
            frame_type::SM
            | frame_type::NAK
            | frame_type::ERR
            | frame_type::RES
            | frame_type::RSP_SETUP => {}
            _ => {
                self.counters.invalid_packets.increment();
            }
        }
    }

    fn process_images(&mut self, now_ns: i64) -> usize {
        let mut work = 0;
        let mut index = 0;
        while index < self.images.len() {
            let image = &mut self.images[index];
            let rebuild = image.track_rebuild(now_ns);
            work += rebuild.work;
            image.on_track_rebuild(now_ns, rebuild.loss_found);
            let Some(endpoint) = self.endpoints.iter().find(|e| e.id == image.endpoint_id) else {
                index += 1;
                continue;
            };
            image.retain_controls(now_ns, |d| endpoint.destination(d).is_some());
            let controls: Vec<(&ReceiveDestination, SocketAddr)> = image
                .controls
                .iter()
                .filter_map(|c| {
                    endpoint
                        .destination(c.destination_id)
                        .map(|d| (d, c.control_address))
                })
                .collect();
            if let Some(gap) = rebuild.nak {
                let mut frame = [0u8; aeron_protocol::frame::nak::HEADER_LENGTH];
                wire::write_nak(
                    &mut frame,
                    image.session_id,
                    image.stream_id,
                    gap.term_id,
                    gap.term_offset,
                    gap.length,
                );
                for (destination, to) in &controls {
                    destination.send(&frame, *to, &self.counters);
                    self.counters.nak_messages_sent.increment();
                }
                work += 1;
            }
            if rebuild.gap_filled {
                self.counters.loss_gap_fills.increment();
                work += 1;
            }
            if let Some(action) = image.status_message_due(now_ns) {
                let mut b = [0u8; wire::SM_WITH_GROUP_TAG_LENGTH];
                let n = image.encode_status_message(
                    &mut b,
                    &action,
                    endpoint.receiver_id,
                    endpoint.group_tag,
                );
                for (destination, to) in &controls {
                    destination.send(&b[..n], *to, &self.counters);
                    self.counters.image.status_messages_sent.increment();
                }
                work += 1;
            }
            if let Some(echo_timestamp) = image.rtt_measurement_due(now_ns) {
                let mut frame = [0u8; rttm::HEADER_LENGTH];
                wire::write_rttm(
                    &mut frame,
                    rttm::REPLY_FLAG,
                    image.session_id,
                    image.stream_id,
                    echo_timestamp,
                    0,
                    endpoint.receiver_id,
                );
                for (destination, to) in &controls {
                    destination.send(&frame, *to, &self.counters);
                }
            }
            if image.is_expired(now_ns) {
                let image = self.images.swap_remove(index);
                image.shared().set_inactive();
                work += 1;
                continue;
            }
            index += 1;
        }
        work
    }

    fn elicit_from_control(&mut self, now_ns: i64) {
        for endpoint in &mut self.endpoints {
            if endpoint.subscriptions.is_empty() || now_ns - endpoint.next_control_elicit_ns < 0 {
                continue;
            }
            let mut elicited = false;
            for destination in &endpoint.destinations {
                if !destination.channel.has_explicit_control() || destination.channel.is_multicast()
                {
                    continue;
                }
                // Elicit SETUPs from the control address until every subscribed stream has an
                // image fed through this destination.
                let has_all_images = endpoint.subscriptions.iter().all(|(stream_id, _)| {
                    self.images.iter().any(|i| {
                        i.endpoint_id == endpoint.id
                            && i.stream_id == *stream_id
                            && i.controls
                                .iter()
                                .any(|c| c.destination_id == destination.id)
                    })
                });
                if has_all_images {
                    continue;
                }
                if let Some(control) = destination.channel.remote_control() {
                    endpoint.send_setup_eliciting_sm(destination, control, 0, 0, &self.counters);
                    elicited = true;
                }
            }
            if elicited {
                endpoint.next_control_elicit_ns = now_ns + PENDING_SETUPS_TIMEOUT_NS;
            }
        }
    }

    /// One duty cycle at `now_ns`.
    pub fn do_work_at(&mut self, now_ns: i64) -> usize {
        let mut work = self.process_commands();
        work += self.poll_endpoints(now_ns);
        work += self.process_images(now_ns);
        self.elicit_from_control(now_ns);
        work
    }
}

impl Agent for Receiver {
    fn do_work(&mut self) -> AgentResult<i32> {
        let now_ns = self.clock.nano_time();
        Ok(self.do_work_at(now_ns).min(i32::MAX as usize) as i32)
    }

    fn role_name(&self) -> &str {
        "receiver"
    }
}
