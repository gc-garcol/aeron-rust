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

/// A UDP transport receiving for one or more subscriptions.
#[derive(Debug)]
pub struct ReceiveChannelEndpoint {
    pub id: i64,
    transport: UdpTransport,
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
        let group_tag = channel
            .uri()
            .get(aeron_protocol::uri::param::GROUP_TAG)
            .and_then(|v| v.trim().parse::<i64>().ok());
        Self {
            id,
            transport,
            channel,
            receiver_id,
            group_tag,
            subscriptions: Vec::new(),
            pending_elicits: Vec::new(),
            pending_images: Vec::new(),
            next_control_elicit_ns: 0,
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.transport.local_addr()
    }

    pub fn channel(&self) -> &UdpChannel {
        &self.channel
    }

    fn is_subscribed(&self, stream_id: i32) -> bool {
        self.subscriptions
            .iter()
            .any(|(s, n)| *s == stream_id && *n > 0)
    }

    /// Where status messages and NAKs go for an image whose datagrams come from `src`.
    pub fn control_address_for(&self, src: SocketAddr) -> SocketAddr {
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

    fn send_setup_eliciting_sm(
        &self,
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
        self.send(&b[..n], to, counters);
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
    AddSubscription { endpoint_id: i64, stream_id: i32 },
    RemoveSubscription { endpoint_id: i64, stream_id: i32 },
    AddImage(Box<ReceiverImage>),
}

/// Request to create an image after a SETUP (`DriverConductorProxy.createPublicationImage`).
#[derive(Debug, Clone)]
pub struct CreateImageRequest {
    pub endpoint_id: i64,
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
            for _ in 0..RECEIVE_BATCH {
                let received = self.endpoints[endpoint_index]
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
                self.on_datagram(endpoint_index, length, src, now_ns);
            }
        }
        work
    }

    fn on_datagram(&mut self, endpoint_index: usize, length: usize, src: SocketAddr, now_ns: i64) {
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
        match header.frame_type {
            frame_type::DATA | frame_type::PAD => {
                let data = DataView(packet);
                let (session_id, stream_id) = (data.session_id(), data.stream_id());
                if let Some(image) = self.images.iter_mut().find(|i| {
                    i.endpoint_id == endpoint_id
                        && i.session_id == session_id
                        && i.stream_id == stream_id
                }) {
                    image.insert_packet(packet, now_ns, &self.counters.image);
                } else if endpoint.is_subscribed(stream_id)
                    && !endpoint.is_elicit_pending(session_id, stream_id, now_ns)
                {
                    // Data from an unknown source: ask it for a SETUP.
                    let to = endpoint.control_address_for(src);
                    endpoint.send_setup_eliciting_sm(to, session_id, stream_id, &self.counters);
                }
            }
            frame_type::SETUP => {
                let setup = SetupView(packet);
                let (session_id, stream_id) = (setup.session_id(), setup.stream_id());
                if !endpoint.is_subscribed(stream_id)
                    || self.images.iter().any(|i| {
                        i.endpoint_id == endpoint_id
                            && i.session_id == session_id
                            && i.stream_id == stream_id
                    })
                {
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
                    session_id,
                    stream_id,
                    initial_term_id: setup.initial_term_id(),
                    active_term_id: setup.active_term_id(),
                    term_offset: setup.term_offset(),
                    term_length: setup.term_length(),
                    mtu_length: setup.mtu(),
                    source_address: src,
                    control_address: endpoint.control_address_for(src),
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
                    endpoint.send(&frame, src, &self.counters);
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
                endpoint.send(&frame, image.control_address, &self.counters);
                self.counters.nak_messages_sent.increment();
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
                endpoint.send(&b[..n], image.control_address, &self.counters);
                self.counters.image.status_messages_sent.increment();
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
                endpoint.send(&frame, image.control_address, &self.counters);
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
            let has_all_images = endpoint.subscriptions.iter().all(|(stream_id, _)| {
                self.images
                    .iter()
                    .any(|i| i.endpoint_id == endpoint.id && i.stream_id == *stream_id)
            });
            if endpoint.channel.has_explicit_control()
                && !has_all_images
                && !endpoint.channel.is_multicast()
                && !endpoint.subscriptions.is_empty()
                && now_ns - endpoint.next_control_elicit_ns >= 0
            {
                endpoint.next_control_elicit_ns = now_ns + PENDING_SETUPS_TIMEOUT_NS;
                if let Some(control) = endpoint.channel.remote_control() {
                    endpoint.send_setup_eliciting_sm(control, 0, 0, &self.counters);
                }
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
