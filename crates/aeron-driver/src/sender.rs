//! Sender agent and send channel endpoints (`io.aeron.driver.Sender`,
//! `io.aeron.driver.media.SendChannelEndpoint` at 1.53.0), Req 10.1, 10.4, 10.5, 13.5.

use std::net::SocketAddr;
use std::sync::mpsc;
use std::sync::Arc;

use aeron_agrona::{Agent, AgentResult, AtomicCounter, NanoClock};
use aeron_protocol::cnc::CncFile;
use aeron_protocol::frame::frame_type;

use crate::config::MAX_UDP_PAYLOAD_LENGTH;
use crate::network_publication::SenderPublication;
use crate::system_counters::{self, SystemCounters};
use crate::udp_channel::UdpTransport;
use crate::wire::{self, NakView, RttmView, StatusMessageView};

/// Timeout after which a dynamic MDC receiver that stopped sending status messages is
/// dropped (`DESTINATION_ENDPOINT_TIMEOUT_NS`).
pub const DESTINATION_TIMEOUT_NS: i64 = 5_000_000_000;

/// System counters updated by the sender.
#[derive(Debug, Clone, Copy)]
pub struct SenderCounters {
    pub bytes_sent: AtomicCounter<'static>,
    pub heartbeats_sent: AtomicCounter<'static>,
    pub status_messages_received: AtomicCounter<'static>,
    pub nak_messages_received: AtomicCounter<'static>,
    pub short_sends: AtomicCounter<'static>,
    pub retransmits_sent: AtomicCounter<'static>,
    pub retransmitted_bytes: AtomicCounter<'static>,
    pub retransmit_overflow: AtomicCounter<'static>,
    pub invalid_packets: AtomicCounter<'static>,
    pub sender_flow_control_limits: AtomicCounter<'static>,
    pub errors: AtomicCounter<'static>,
}

impl SenderCounters {
    pub fn new(counters: &SystemCounters<'static>) -> Self {
        Self {
            bytes_sent: counters.get(system_counters::BYTES_SENT),
            heartbeats_sent: counters.get(system_counters::HEARTBEATS_SENT),
            status_messages_received: counters.get(system_counters::STATUS_MESSAGES_RECEIVED),
            nak_messages_received: counters.get(system_counters::NAK_MESSAGES_RECEIVED),
            short_sends: counters.get(system_counters::SHORT_SENDS),
            retransmits_sent: counters.get(system_counters::RETRANSMITS_SENT),
            retransmitted_bytes: counters.get(system_counters::RETRANSMITTED_BYTES),
            retransmit_overflow: counters.get(system_counters::RETRANSMIT_OVERFLOW),
            invalid_packets: counters.get(system_counters::INVALID_PACKETS),
            sender_flow_control_limits: counters.get(system_counters::SENDER_FLOW_CONTROL_LIMITS),
            errors: counters.get(system_counters::ERRORS),
        }
    }
}

/// Intercepts datagrams sent by send channel endpoints, e.g. to simulate loss, reordering
/// or duplication in tests (upstream `DebugSendChannelEndpoint` loss generators). The
/// filter calls `send` zero or more times, now or later, for each datagram.
pub trait SendFilter: Send + Sync + std::fmt::Debug {
    fn on_send(&self, buffer: &[u8], to: SocketAddr, send: &mut dyn FnMut(&[u8], SocketAddr));
}

/// Where an endpoint sends data.
#[derive(Debug)]
pub enum Destinations {
    /// Unicast endpoint or multicast data group.
    Single(SocketAddr),
    /// Dynamic MDC: receivers registered by their status messages (Req 10.4).
    Dynamic(Vec<DynamicDestination>),
    /// Manual MDC: destinations added by command (Req 10.5).
    Manual(Vec<ManualDestination>),
}

/// A receiver registered by status messages.
#[derive(Debug, Clone, Copy)]
pub struct DynamicDestination {
    pub address: SocketAddr,
    pub receiver_id: i64,
    pub time_of_last_activity_ns: i64,
}

/// A destination added with an add-destination command.
#[derive(Debug, Clone)]
pub struct ManualDestination {
    pub registration_id: i64,
    pub address: SocketAddr,
}

/// A UDP transport used by one or more network publications.
#[derive(Debug)]
pub struct SendChannelEndpoint {
    pub id: i64,
    transport: UdpTransport,
    destinations: Destinations,
    filter: Option<Arc<dyn SendFilter>>,
}

impl SendChannelEndpoint {
    pub fn new(id: i64, transport: UdpTransport, destinations: Destinations) -> Self {
        Self {
            id,
            transport,
            destinations,
            filter: None,
        }
    }

    /// Routes outgoing datagrams through `filter`.
    pub fn set_filter(&mut self, filter: Arc<dyn SendFilter>) {
        self.filter = Some(filter);
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.transport.local_addr()
    }

    pub fn destinations(&self) -> &Destinations {
        &self.destinations
    }

    fn send_one(&self, buffer: &[u8], to: SocketAddr, counters: &SenderCounters) -> usize {
        if let Some(filter) = &self.filter {
            let transport = &self.transport;
            filter.on_send(buffer, to, &mut |b, a| {
                if let Ok(n) = transport.send_to(b, a) {
                    counters.bytes_sent.get_and_add(n as i64);
                }
            });
            // Datagrams taken by the filter count as sent, like datagrams lost in the network.
            return buffer.len();
        }
        match self.transport.send_to(buffer, to) {
            Ok(n) => {
                counters.bytes_sent.get_and_add(n as i64);
                n
            }
            Err(_) => {
                counters.errors.increment();
                0
            }
        }
    }

    /// Sends `buffer` to every destination. Returns `buffer.len()` when sent to all (or there
    /// are none), otherwise the bytes of the last failed send.
    pub fn send(&mut self, buffer: &[u8], counters: &SenderCounters) -> usize {
        match &self.destinations {
            Destinations::Single(to) => self.send_one(buffer, *to, counters),
            Destinations::Dynamic(list) => {
                let mut result = buffer.len();
                for d in list {
                    let n = self.send_one(buffer, d.address, counters);
                    if n != buffer.len() {
                        result = n;
                    }
                }
                result
            }
            Destinations::Manual(list) => {
                let mut result = buffer.len();
                for d in list {
                    let n = self.send_one(buffer, d.address, counters);
                    if n != buffer.len() {
                        result = n;
                    }
                }
                result
            }
        }
    }

    /// Sends to one address (RTTM replies).
    pub fn send_to(&mut self, buffer: &[u8], to: SocketAddr, counters: &SenderCounters) -> usize {
        self.send_one(buffer, to, counters)
    }

    /// Registers or refreshes a dynamic MDC receiver from its status message.
    pub fn on_status_message(&mut self, sm: &StatusMessageView<'_>, src: SocketAddr, now_ns: i64) {
        if let Destinations::Dynamic(list) = &mut self.destinations {
            let receiver_id = sm.receiver_id();
            match list
                .iter_mut()
                .find(|d| d.receiver_id == receiver_id && d.address == src)
            {
                Some(d) => d.time_of_last_activity_ns = now_ns,
                None => list.push(DynamicDestination {
                    address: src,
                    receiver_id,
                    time_of_last_activity_ns: now_ns,
                }),
            }
        }
    }

    /// Drops dynamic receivers that timed out.
    pub fn check_destinations(&mut self, now_ns: i64) {
        if let Destinations::Dynamic(list) = &mut self.destinations {
            list.retain(|d| now_ns - d.time_of_last_activity_ns <= DESTINATION_TIMEOUT_NS);
        }
    }

    /// Adds a manual destination.
    pub fn add_destination(&mut self, registration_id: i64, address: SocketAddr) {
        if let Destinations::Manual(list) = &mut self.destinations {
            if !list.iter().any(|d| d.address == address) {
                list.push(ManualDestination {
                    registration_id,
                    address,
                });
            }
        }
    }

    /// Removes a manual destination by address.
    pub fn remove_destination(&mut self, address: SocketAddr) {
        if let Destinations::Manual(list) = &mut self.destinations {
            list.retain(|d| d.address != address);
        }
    }

    /// Removes a manual destination by registration id.
    pub fn remove_destination_by_id(&mut self, registration_id: i64) {
        if let Destinations::Manual(list) = &mut self.destinations {
            list.retain(|d| d.registration_id != registration_id);
        }
    }
}

/// Commands from the conductor to the sender (`SenderProxy`).
#[derive(Debug)]
pub enum SenderCommand {
    AddEndpoint(Box<SendChannelEndpoint>),
    RemoveEndpoint(i64),
    AddPublication(Box<SenderPublication>),
    RemovePublication(i64),
    AddDestination {
        endpoint_id: i64,
        registration_id: i64,
        address: SocketAddr,
    },
    RemoveDestination {
        endpoint_id: i64,
        address: SocketAddr,
    },
    RemoveDestinationById {
        endpoint_id: i64,
        registration_id: i64,
    },
}

/// The sender agent.
pub struct Sender {
    commands: mpsc::Receiver<SenderCommand>,
    endpoints: Vec<SendChannelEndpoint>,
    publications: Vec<SenderPublication>,
    counters: SenderCounters,
    clock: Arc<dyn NanoClock + Send + Sync>,
    receive_buffer: Vec<u8>,
    round_robin_index: usize,
    duty_cycle_counter: i32,
    duty_cycle_ratio: i32,
    destination_check_deadline_ns: i64,
    // Keeps the CnC mapping behind the counters alive.
    _cnc: Arc<CncFile>,
}

impl std::fmt::Debug for Sender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sender")
            .field("endpoints", &self.endpoints.len())
            .field("publications", &self.publications.len())
            .finish_non_exhaustive()
    }
}

impl Sender {
    pub fn new(
        commands: mpsc::Receiver<SenderCommand>,
        counters: SenderCounters,
        clock: Arc<dyn NanoClock + Send + Sync>,
        send_to_status_poll_ratio: i32,
        cnc: Arc<CncFile>,
    ) -> Self {
        Self {
            commands,
            endpoints: Vec::new(),
            publications: Vec::new(),
            counters,
            clock,
            receive_buffer: vec![0u8; MAX_UDP_PAYLOAD_LENGTH],
            round_robin_index: 0,
            duty_cycle_counter: 0,
            duty_cycle_ratio: send_to_status_poll_ratio.max(1),
            destination_check_deadline_ns: 0,
            _cnc: cnc,
        }
    }

    /// Publications currently sent (diagnostics).
    pub fn publication_count(&self) -> usize {
        self.publications.len()
    }

    fn process_commands(&mut self) -> usize {
        let mut work = 0;
        while let Ok(command) = self.commands.try_recv() {
            work += 1;
            match command {
                SenderCommand::AddEndpoint(endpoint) => self.endpoints.push(*endpoint),
                SenderCommand::RemoveEndpoint(id) => self.endpoints.retain(|e| e.id != id),
                SenderCommand::AddPublication(publication) => self.publications.push(*publication),
                SenderCommand::RemovePublication(registration_id) => {
                    if let Some(index) = self
                        .publications
                        .iter()
                        .position(|p| p.registration_id == registration_id)
                    {
                        let publication = self.publications.swap_remove(index);
                        publication.shared().release_sender();
                    }
                }
                SenderCommand::AddDestination {
                    endpoint_id,
                    registration_id,
                    address,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        e.add_destination(registration_id, address);
                    }
                }
                SenderCommand::RemoveDestination {
                    endpoint_id,
                    address,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        e.remove_destination(address);
                    }
                }
                SenderCommand::RemoveDestinationById {
                    endpoint_id,
                    registration_id,
                } => {
                    if let Some(e) = self.endpoints.iter_mut().find(|e| e.id == endpoint_id) {
                        e.remove_destination_by_id(registration_id);
                    }
                }
            }
        }
        work
    }

    fn do_send(&mut self, now_ns: i64) -> usize {
        let length = self.publications.len();
        if length == 0 {
            return 0;
        }
        let mut bytes_sent = 0;
        let start = self.round_robin_index % length;
        self.round_robin_index = (start + 1) % length;
        for i in 0..length {
            let index = (start + i) % length;
            let publication = &mut self.publications[index];
            if let Some(endpoint) = self
                .endpoints
                .iter_mut()
                .find(|e| e.id == publication.endpoint_id)
            {
                bytes_sent += publication.send(now_ns, endpoint, &self.counters);
            }
        }
        bytes_sent
    }

    fn poll_control(&mut self, now_ns: i64) -> usize {
        let mut work = 0;
        for endpoint_index in 0..self.endpoints.len() {
            loop {
                let received = self.endpoints[endpoint_index]
                    .transport
                    .recv_from(&mut self.receive_buffer);
                let (length, src) = match received {
                    Ok(Some(r)) => r,
                    Ok(None) => break,
                    Err(_) => {
                        self.counters.errors.increment();
                        break;
                    }
                };
                work += 1;
                self.on_control_frame(endpoint_index, length, src, now_ns);
            }
        }
        work
    }

    fn on_control_frame(
        &mut self,
        endpoint_index: usize,
        length: usize,
        src: SocketAddr,
        now_ns: i64,
    ) {
        let frame = &self.receive_buffer[..length];
        let Some(header) = wire::common_header(frame) else {
            self.counters.invalid_packets.increment();
            return;
        };
        if length < wire::min_length(header.frame_type) {
            self.counters.invalid_packets.increment();
            return;
        }
        let endpoint_id = self.endpoints[endpoint_index].id;
        let find = |publications: &[SenderPublication], session_id: i32, stream_id: i32| {
            publications.iter().position(|p| {
                p.endpoint_id == endpoint_id
                    && p.session_id == session_id
                    && p.stream_id == stream_id
            })
        };
        match header.frame_type {
            frame_type::SM => {
                let sm = StatusMessageView(frame);
                self.counters.status_messages_received.increment();
                self.endpoints[endpoint_index].on_status_message(&sm, src, now_ns);
                if sm.session_id() == 0 && sm.stream_id() == 0 && sm.is_setup_requested() {
                    // A multi-destination receiver asks every publication for a SETUP.
                    for p in self
                        .publications
                        .iter_mut()
                        .filter(|p| p.endpoint_id == endpoint_id)
                    {
                        p.on_status_message(&sm, src, now_ns);
                    }
                } else if let Some(index) =
                    find(&self.publications, sm.session_id(), sm.stream_id())
                {
                    self.publications[index].on_status_message(&sm, src, now_ns);
                }
            }
            frame_type::NAK => {
                let nak = NakView(frame);
                self.counters.nak_messages_received.increment();
                if let Some(index) = find(&self.publications, nak.session_id(), nak.stream_id()) {
                    let endpoint = &mut self.endpoints[endpoint_index];
                    self.publications[index].on_nak(&nak, now_ns, endpoint, &self.counters);
                }
            }
            frame_type::RTTM => {
                let msg = RttmView(frame);
                if let Some(index) = find(&self.publications, msg.session_id(), msg.stream_id()) {
                    let endpoint = &mut self.endpoints[endpoint_index];
                    self.publications[index].on_rtt_measurement(
                        &msg,
                        src,
                        endpoint,
                        &self.counters,
                    );
                }
            }
            frame_type::ERR | frame_type::RSP_SETUP | frame_type::RES => {}
            _ => {
                self.counters.invalid_packets.increment();
            }
        }
    }

    /// One duty cycle at `now_ns`.
    pub fn do_work_at(&mut self, now_ns: i64) -> usize {
        let mut work = self.process_commands();
        let bytes_sent = self.do_send(now_ns);
        work += bytes_sent;
        self.duty_cycle_counter += 1;
        if bytes_sent == 0 || self.duty_cycle_counter >= self.duty_cycle_ratio {
            work += self.poll_control(now_ns);
            self.duty_cycle_counter = 0;
        }
        if now_ns - self.destination_check_deadline_ns >= 0 {
            self.destination_check_deadline_ns = now_ns + 1_000_000_000;
            for endpoint in &mut self.endpoints {
                endpoint.check_destinations(now_ns);
            }
        }
        work
    }
}

impl Agent for Sender {
    fn do_work(&mut self) -> AgentResult<i32> {
        let now_ns = self.clock.nano_time();
        Ok(self.do_work_at(now_ns).min(i32::MAX as usize) as i32)
    }

    fn role_name(&self) -> &str {
        "sender"
    }
}
