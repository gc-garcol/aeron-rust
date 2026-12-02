//! Network image of a remote publication (`io.aeron.driver.PublicationImage` at 1.53.0),
//! Req 10.2, 10.6, 13.
//!
//! Split by owning agent like [`crate::network_publication`]:
//! - [`ReceiverImage`] (receiver): inserts packets, tracks the rebuild position, detects loss,
//!   sends status messages, NAKs and RTT measurements, and detects liveness/end of stream;
//! - [`PublicationImage`] (conductor): subscriber positions, buffer cleaning and lifecycle;
//! - [`ImageShared`]: the minimum subscriber position and the inactive flag.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use aeron_agrona::AtomicCounter;
use aeron_protocol::frame::{data, status_message};
use aeron_protocol::logbuffer::{
    compute_position, compute_term_id_from_position, frame_descriptor, index_by_position,
    position_bits_to_shift, LogBufferView, LogBuffers,
};

use crate::congestion_control::CongestionControl;
use crate::loss_detector::{fill_gap, scan_for_gap, Gap, LossDetector};
use crate::network_publication::align;
use crate::wire::{self, DataView};

/// State shared between conductor and receiver.
#[derive(Debug)]
pub struct ImageShared {
    min_subscriber_position: AtomicI64,
    inactive: AtomicBool,
}

impl ImageShared {
    pub fn new(join_position: i64) -> Self {
        Self {
            min_subscriber_position: AtomicI64::new(join_position),
            inactive: AtomicBool::new(false),
        }
    }

    /// Slowest subscriber position as last computed by the conductor.
    pub fn min_subscriber_position(&self) -> i64 {
        self.min_subscriber_position.load(Ordering::Acquire)
    }

    pub fn set_min_subscriber_position(&self, position: i64) {
        self.min_subscriber_position
            .store(position, Ordering::Release);
    }

    /// `true` once the receiver dropped the image (liveness timeout, end of stream consumed
    /// or endpoint/subscription removed).
    pub fn is_inactive(&self) -> bool {
        self.inactive.load(Ordering::Acquire)
    }

    pub fn set_inactive(&self) {
        self.inactive.store(true, Ordering::Release);
    }
}

/// Receiver counters touched per packet.
#[derive(Debug, Clone, Copy)]
pub struct ImageCounters {
    pub heartbeats_received: AtomicCounter<'static>,
    pub flow_control_under_runs: AtomicCounter<'static>,
    pub flow_control_over_runs: AtomicCounter<'static>,
    pub status_messages_sent: AtomicCounter<'static>,
}

/// What to send to the source after a duty cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusMessageAction {
    pub term_id: i32,
    pub term_offset: i32,
    pub window: i32,
}

/// Outcome of [`ReceiverImage::track_rebuild`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildResult {
    pub work: usize,
    /// A new gap was detected (feeds congestion control).
    pub loss_found: bool,
    /// NAK to send for an expired gap on a reliable stream.
    pub nak: Option<Gap>,
    /// An expired gap was filled with padding on an unreliable stream.
    pub gap_filled: bool,
}

/// Where an image's status messages, NAKs and RTT replies go for one receive destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageControl {
    /// Receive destination (transport) the image's datagrams arrive on.
    pub destination_id: i64,
    pub control_address: SocketAddr,
    pub time_of_last_packet_ns: i64,
}

/// Receiver-side state of an image.
#[derive(Debug)]
pub struct ReceiverImage {
    pub correlation_id: i64,
    pub endpoint_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    /// One entry per receive destination feeding the image (several for MDS subscriptions).
    pub controls: Vec<ImageControl>,
    initial_term_id: i32,
    term_length: usize,
    position_bits_to_shift: u32,
    hwm: AtomicCounter<'static>,
    rebuild: AtomicCounter<'static>,
    rebuild_position: i64,
    congestion_control: Box<dyn CongestionControl>,
    loss_detector: LossDetector,
    reliable: bool,
    default_header: [u8; data::HEADER_LENGTH],
    receiver_window: i32,
    force_status_message: bool,
    next_sm_position: i64,
    next_sm_window: i32,
    time_of_last_sm_ns: i64,
    time_of_last_packet_ns: i64,
    liveness_timeout_ns: i64,
    status_message_timeout_ns: i64,
    is_end_of_stream: bool,
    end_of_stream_position: i64,
    shared: Arc<ImageShared>,
    log: LogBufferView<'static>,
    // Last: keeps the mapping behind `log` alive.
    _log_buffers: Arc<LogBuffers>,
}

impl ReceiverImage {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        correlation_id: i64,
        endpoint_id: i64,
        session_id: i32,
        stream_id: i32,
        destination_id: i64,
        control_address: SocketAddr,
        join_position: i64,
        congestion_control: Box<dyn CongestionControl>,
        loss_detector: LossDetector,
        reliable: bool,
        liveness_timeout_ns: i64,
        status_message_timeout_ns: i64,
        hwm: AtomicCounter<'static>,
        rebuild: AtomicCounter<'static>,
        shared: Arc<ImageShared>,
        log_buffers: Arc<LogBuffers>,
        now_ns: i64,
    ) -> Self {
        // SAFETY: `log_buffers` is stored in this struct (last field, dropped after `log`).
        let log = unsafe { log_buffers.detached_view() };
        let term_length = log.term_length();
        let receiver_window = congestion_control.initial_window_length();
        Self {
            correlation_id,
            endpoint_id,
            session_id,
            stream_id,
            controls: vec![ImageControl {
                destination_id,
                control_address,
                time_of_last_packet_ns: now_ns,
            }],
            initial_term_id: log.metadata().initial_term_id(),
            term_length,
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            hwm,
            rebuild,
            rebuild_position: join_position,
            congestion_control,
            loss_detector,
            reliable,
            default_header: log.metadata().default_frame_header(),
            receiver_window,
            force_status_message: false,
            next_sm_position: join_position,
            next_sm_window: receiver_window,
            time_of_last_sm_ns: now_ns - status_message_timeout_ns - 1,
            time_of_last_packet_ns: now_ns,
            liveness_timeout_ns,
            status_message_timeout_ns,
            is_end_of_stream: false,
            end_of_stream_position: i64::MAX,
            shared,
            log,
            _log_buffers: log_buffers,
        }
    }

    pub fn shared(&self) -> &Arc<ImageShared> {
        &self.shared
    }

    /// Records a datagram from `control_address` on `destination_id` (MDS: a new destination
    /// starts receiving status messages from then on).
    pub fn on_destination_packet(
        &mut self,
        destination_id: i64,
        control_address: SocketAddr,
        now_ns: i64,
    ) {
        match self
            .controls
            .iter_mut()
            .find(|c| c.destination_id == destination_id)
        {
            Some(c) => {
                c.control_address = control_address;
                c.time_of_last_packet_ns = now_ns;
            }
            None => {
                self.controls.push(ImageControl {
                    destination_id,
                    control_address,
                    time_of_last_packet_ns: now_ns,
                });
                self.publish_active_transport_count();
            }
        }
    }

    /// Mirrors the number of live destinations into the log metadata
    /// (`activeTransportCount`, read by clients such as replication live merge).
    fn publish_active_transport_count(&self) {
        self.log
            .metadata()
            .set_active_transport_count(self.controls.len() as i32);
    }

    /// Drops destinations that went quiet for the image liveness timeout (keeps at least the
    /// most recent one) and those removed from the endpoint.
    pub fn retain_controls(&mut self, now_ns: i64, is_destination: impl Fn(i64) -> bool) {
        let timeout = self.liveness_timeout_ns;
        let before = self.controls.len();
        self.controls.retain(|c| is_destination(c.destination_id));
        if self.controls.len() > 1 {
            let newest = self
                .controls
                .iter()
                .map(|c| c.time_of_last_packet_ns)
                .max()
                .unwrap_or(now_ns);
            self.controls.retain(|c| {
                c.time_of_last_packet_ns == newest || now_ns - c.time_of_last_packet_ns <= timeout
            });
        }
        if self.controls.len() != before {
            self.publish_active_transport_count();
        }
    }

    pub fn rebuild_position(&self) -> i64 {
        self.rebuild_position
    }

    pub fn hwm_position(&self) -> i64 {
        self.hwm.get()
    }

    pub fn initial_term_id(&self) -> i32 {
        self.initial_term_id
    }

    pub fn position_bits_to_shift(&self) -> u32 {
        self.position_bits_to_shift
    }

    pub fn term_length(&self) -> usize {
        self.term_length
    }

    pub fn log(&self) -> LogBufferView<'static> {
        self.log
    }

    /// Current receiver window advertised in status messages.
    pub fn receiver_window(&self) -> i32 {
        self.receiver_window
    }

    /// Applies congestion control after a rebuild step (`onTrackRebuild`).
    pub fn on_track_rebuild(&mut self, now_ns: i64, loss_occurred: bool) {
        let outcome = self
            .congestion_control
            .on_track_rebuild(now_ns, loss_occurred);
        self.receiver_window = outcome.window;
        self.force_status_message |= outcome.force_status_message;
    }

    /// Returns the echo timestamp for an RTT measurement request when one is due.
    pub fn rtt_measurement_due(&mut self, now_ns: i64) -> Option<i64> {
        if self.congestion_control.should_measure_rtt(now_ns) {
            self.congestion_control.on_rtt_measurement_sent(now_ns);
            Some(now_ns)
        } else {
            None
        }
    }

    /// Handles an RTT measurement reply (`PublicationImage.onRttMeasurement`).
    pub fn on_rtt_measurement(&mut self, now_ns: i64, echo_timestamp: i64, reception_delta: i64) {
        let rtt_ns = now_ns - echo_timestamp - reception_delta;
        self.congestion_control.on_rtt_measurement(now_ns, rtt_ns);
    }

    /// Inserts a DATA/PAD datagram (one or more frames) or handles a heartbeat
    /// (`PublicationImage.insertPacket`). Returns the bytes accepted.
    pub fn insert_packet(&mut self, packet: &[u8], now_ns: i64, counters: &ImageCounters) -> usize {
        let header = DataView(packet);
        let term_id = header.term_id();
        let term_offset = header.term_offset();
        let is_heartbeat = header.is_heartbeat();
        let packet_position = compute_position(
            term_id,
            term_offset,
            self.position_bits_to_shift,
            self.initial_term_id,
        );
        let proposed_position = if is_heartbeat {
            packet_position
        } else {
            packet_position + packet.len() as i64
        };
        if packet_position < self.next_sm_position {
            counters.flow_control_under_runs.increment();
            return 0;
        }
        if proposed_position > self.next_sm_position + self.next_sm_window as i64 {
            counters.flow_control_over_runs.increment();
            return 0;
        }
        if term_offset < 0 || term_offset as usize + packet.len() > self.term_length {
            return 0;
        }
        self.time_of_last_packet_ns = now_ns;
        if is_heartbeat {
            counters.heartbeats_received.increment();
            if header.flags() & data::EOS_FLAG != 0 && !self.is_end_of_stream {
                self.is_end_of_stream = true;
                self.end_of_stream_position = packet_position;
                self.log
                    .metadata()
                    .set_end_of_stream_position(packet_position);
            }
        } else {
            let term = self.log.term(index_by_position(
                packet_position,
                self.position_bits_to_shift,
            ));
            insert(&term, term_offset as usize, packet);
        }
        self.hwm.propose_max_ordered(proposed_position);
        packet.len()
    }

    /// Advances the rebuild position over contiguous frames, then looks for a gap up to the
    /// high-water mark and runs the NAK timer (Req 13.1). Unreliable streams fill an expired
    /// gap with padding instead of NAKing it (Req 13.4).
    pub fn track_rebuild(&mut self, now_ns: i64) -> RebuildResult {
        let hwm = self.hwm.get();
        let mut work = 0;
        while self.rebuild_position < hwm {
            let term = self.log.term(index_by_position(
                self.rebuild_position,
                self.position_bits_to_shift,
            ));
            let offset = self.rebuild_position as usize & (self.term_length - 1);
            let frame_length = frame_descriptor::frame_length_volatile(&term, offset);
            if frame_length <= 0 {
                break;
            }
            self.rebuild_position += align(frame_length as usize) as i64;
            work += 1;
        }
        if work > 0 {
            self.rebuild.set_ordered(self.rebuild_position);
        }
        let mut gap = None;
        if self.rebuild_position < hwm {
            let bits = self.position_bits_to_shift;
            let term = self
                .log
                .term(index_by_position(self.rebuild_position, bits));
            let offset = self.rebuild_position as usize & (self.term_length - 1);
            let limit_offset = if self.rebuild_position >> bits == hwm >> bits {
                hwm as usize & (self.term_length - 1)
            } else {
                self.term_length
            };
            let term_id =
                compute_term_id_from_position(self.rebuild_position, bits, self.initial_term_id);
            gap = scan_for_gap(&term, term_id, offset, limit_offset).1;
        }
        let outcome = self.loss_detector.on_scan(gap, now_ns);
        let mut result = RebuildResult {
            work,
            loss_found: outcome.loss_found,
            nak: None,
            gap_filled: false,
        };
        if let Some(expired) = outcome.expired {
            if self.reliable {
                result.nak = Some(expired);
            } else {
                let position = compute_position(
                    expired.term_id,
                    expired.term_offset,
                    self.position_bits_to_shift,
                    self.initial_term_id,
                );
                let term = self
                    .log
                    .term(index_by_position(position, self.position_bits_to_shift));
                result.gap_filled = fill_gap(&term, &self.default_header, &expired);
            }
        }
        result
    }

    /// Decides whether a status message is due (`trackRebuild` + `sendPendingStatusMessage`).
    pub fn status_message_due(&mut self, now_ns: i64) -> Option<StatusMessageAction> {
        let position = self.shared.min_subscriber_position();
        let threshold = (self.next_sm_window / 4) as i64;
        if position >= self.next_sm_position + threshold
            || now_ns - (self.time_of_last_sm_ns + self.status_message_timeout_ns) > 0
            || self.force_status_message
        {
            self.force_status_message = false;
            self.next_sm_position = self.next_sm_position.max(position);
            self.next_sm_window = self.receiver_window;
            self.time_of_last_sm_ns = now_ns;
            let sm_position = self.next_sm_position;
            return Some(StatusMessageAction {
                term_id: compute_term_id_from_position(
                    sm_position,
                    self.position_bits_to_shift,
                    self.initial_term_id,
                ),
                term_offset: (sm_position as usize & (self.term_length - 1)) as i32,
                window: self.next_sm_window,
            });
        }
        None
    }

    /// `true` when the image should be dropped: no packets for the liveness timeout
    /// (Req 10.6) or end of stream reached and consumed.
    pub fn is_expired(&self, now_ns: i64) -> bool {
        now_ns - self.time_of_last_packet_ns > self.liveness_timeout_ns
            || (self.is_end_of_stream
                && self.rebuild_position >= self.end_of_stream_position
                && self.shared.min_subscriber_position() >= self.end_of_stream_position)
    }

    /// Writes a status message for `action` into `buffer` and returns its length.
    pub fn encode_status_message(
        &self,
        buffer: &mut [u8; wire::SM_WITH_GROUP_TAG_LENGTH],
        action: &StatusMessageAction,
        receiver_id: i64,
        group_tag: Option<i64>,
    ) -> usize {
        let flags = if self.is_end_of_stream {
            status_message::END_OF_STREAM_FLAG
        } else {
            0
        };
        wire::write_status_message(
            buffer,
            flags,
            self.session_id,
            self.stream_id,
            action.term_id,
            action.term_offset,
            action.window,
            receiver_id,
            group_tag,
        )
    }
}

/// Copies a datagram into the term, publishing the first frame length last
/// (`TermRebuilder.insert`). Already written regions are left untouched.
pub fn insert(term: &aeron_agrona::AtomicBuffer<'_>, term_offset: usize, packet: &[u8]) {
    if term.get_i32(term_offset).unwrap_or(1) != 0 {
        return;
    }
    let length = packet.len();
    if length > data::HEADER_LENGTH {
        term.put_bytes(
            term_offset + data::HEADER_LENGTH,
            &packet[data::HEADER_LENGTH..],
        )
        .expect("bounded by the term");
    }
    term.put_bytes(term_offset + 4, &packet[4..data::HEADER_LENGTH])
        .expect("bounded by the term");
    term.put_i32_ordered(term_offset, wire::get_i32(packet, 0))
        .expect("bounded by the term");
}

/// Lifecycle state of an image (conductor side).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationImageState {
    Active,
    Linger { deadline_ns: i64 },
}

/// A subscription's position on an image.
#[derive(Debug, Clone, Copy)]
pub struct ImageSubscriber {
    pub subscription_registration_id: i64,
    pub position: AtomicCounter<'static>,
}

/// Conductor-side state of an image.
#[derive(Debug)]
pub struct PublicationImage {
    pub correlation_id: i64,
    pub endpoint_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub source_identity: String,
    pub hwm: AtomicCounter<'static>,
    pub rebuild: AtomicCounter<'static>,
    pub subscribers: Vec<ImageSubscriber>,
    term_length: usize,
    position_bits_to_shift: u32,
    clean_position: i64,
    linger_timeout_ns: i64,
    state: PublicationImageState,
    shared: Arc<ImageShared>,
    log_file: PathBuf,
    log: LogBufferView<'static>,
    // Last: keeps the mapping behind `log` alive.
    log_buffers: Arc<LogBuffers>,
}

impl PublicationImage {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        correlation_id: i64,
        endpoint_id: i64,
        session_id: i32,
        stream_id: i32,
        source_identity: String,
        join_position: i64,
        linger_timeout_ns: i64,
        hwm: AtomicCounter<'static>,
        rebuild: AtomicCounter<'static>,
        shared: Arc<ImageShared>,
        log_buffers: Arc<LogBuffers>,
        log_file: PathBuf,
    ) -> Self {
        // SAFETY: `log_buffers` is stored in this struct (last field, dropped after `log`).
        let log = unsafe { log_buffers.detached_view() };
        let term_length = log.term_length();
        Self {
            correlation_id,
            endpoint_id,
            session_id,
            stream_id,
            source_identity,
            hwm,
            rebuild,
            subscribers: Vec::new(),
            term_length,
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            clean_position: join_position,
            linger_timeout_ns,
            state: PublicationImageState::Active,
            shared,
            log_file,
            log,
            log_buffers,
        }
    }

    pub fn state(&self) -> PublicationImageState {
        self.state
    }

    pub fn shared(&self) -> &Arc<ImageShared> {
        &self.shared
    }

    pub fn log_file(&self) -> &PathBuf {
        &self.log_file
    }

    pub fn log_buffers(&self) -> &Arc<LogBuffers> {
        &self.log_buffers
    }

    /// Position new subscribers join at.
    pub fn join_position(&self) -> i64 {
        self.rebuild.get()
    }

    /// Publishes the slowest subscriber position for status messages and cleans consumed
    /// terms so they can be rebuilt (`trackRebuild` on the conductor side).
    pub fn track_subscribers(&mut self) -> usize {
        if self.state != PublicationImageState::Active || self.subscribers.is_empty() {
            return 0;
        }
        let min = self
            .subscribers
            .iter()
            .map(|s| s.position.get())
            .min()
            .expect("non-empty");
        let previous = self.shared.min_subscriber_position();
        if min != previous {
            self.shared.set_min_subscriber_position(min);
        }
        self.clean_buffer_to(min - self.term_length as i64);
        usize::from(min != previous)
    }

    fn clean_buffer_to(&mut self, position: i64) {
        let clean_position = self.clean_position;
        if position > clean_position {
            let term = self.log.term(index_by_position(
                clean_position,
                self.position_bits_to_shift,
            ));
            let bytes_for_cleaning = (position - clean_position) as usize;
            let term_offset = (clean_position as usize) & (self.term_length - 1);
            let length = bytes_for_cleaning.min(self.term_length - term_offset);
            term.set_memory(term_offset, length, 0)
                .expect("clean range within term");
            self.clean_position = clean_position + length as i64;
        }
    }

    /// Lifecycle: an inactive image lingers then is released. Returns `(went_inactive,
    /// releasable)`.
    pub fn on_time_event(&mut self, now_ns: i64) -> (bool, bool) {
        match self.state {
            PublicationImageState::Active => {
                if self.shared.is_inactive() {
                    self.state = PublicationImageState::Linger {
                        deadline_ns: now_ns + self.linger_timeout_ns,
                    };
                    self.log.metadata().set_is_connected(false);
                    (true, false)
                } else {
                    (false, false)
                }
            }
            PublicationImageState::Linger { deadline_ns } => (false, now_ns - deadline_ns >= 0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_agrona::AlignedBuffer;

    #[test]
    fn insert_publishes_length_last_and_skips_written_regions() {
        let backing = AlignedBuffer::new(4096);
        let term = backing.buffer();
        let mut packet = vec![0u8; 64];
        wire::put_i32(&mut packet, 0, 40);
        packet[6] = 1;
        wire::put_i32(&mut packet, 8, 128);
        packet[32..40].copy_from_slice(b"payload!");
        insert(&term, 128, &packet);
        assert_eq!(term.get_i32(128).unwrap(), 40);
        assert_eq!(term.get_i32(136).unwrap(), 128);
        let mut payload = [0u8; 8];
        term.get_bytes(160, &mut payload).unwrap();
        assert_eq!(&payload, b"payload!");
        let mut other = packet.clone();
        other[32] = b'X';
        insert(&term, 128, &other);
        term.get_bytes(160, &mut payload).unwrap();
        assert_eq!(&payload, b"payload!");
    }
}
