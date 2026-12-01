//! Network publication (`io.aeron.driver.NetworkPublication` at 1.53.0), Req 10.1, 10.4.
//!
//! The publication is split by owning agent:
//! - [`NetworkPublication`] is owned by the conductor (reference counting, publisher limit,
//!   connection timeout, drain/linger lifecycle);
//! - [`SenderPublication`] is owned by the sender (SETUP, data, heartbeats, status messages,
//!   NAKs and RTT measurements);
//! - [`PublicationShared`] carries the few values both sides touch, as atomics.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use aeron_agrona::AtomicCounter;
use aeron_protocol::frame::{data, rttm, setup, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::{
    compute_max_message_length, compute_position, compute_term_id_from_position, frame_descriptor,
    index_by_position, position_bits_to_shift, term_id, term_offset, LogBufferView, LogBuffers,
};

use crate::flow_control::FlowControl;
use crate::retransmit_handler::{NakOutcome, RetransmitAction, RetransmitHandler};
use crate::sender::{SendChannelEndpoint, SenderCounters};
use crate::wire::{self, NakView, RttmView, StatusMessageView};

/// Interval between SETUP frames until a status message arrives (`PUBLICATION_SETUP_TIMEOUT_NS`).
pub const PUBLICATION_SETUP_TIMEOUT_NS: i64 = 100_000_000;
/// Idle interval after which a heartbeat is sent (`PUBLICATION_HEARTBEAT_TIMEOUT_NS`).
pub const PUBLICATION_HEARTBEAT_TIMEOUT_NS: i64 = 100_000_000;

/// State shared between conductor and sender.
#[derive(Debug, Default)]
pub struct PublicationShared {
    time_of_last_status_message_ns: AtomicI64,
    has_receivers: AtomicBool,
    sender_released: AtomicBool,
}

impl PublicationShared {
    pub fn time_of_last_status_message_ns(&self) -> i64 {
        self.time_of_last_status_message_ns.load(Ordering::Acquire)
    }

    pub fn has_receivers(&self) -> bool {
        self.has_receivers.load(Ordering::Acquire)
    }

    pub fn set_has_receivers(&self, value: bool) {
        self.has_receivers.store(value, Ordering::Release);
    }

    /// `true` once the sender dropped the publication; its counters may then be freed.
    pub fn is_sender_released(&self) -> bool {
        self.sender_released.load(Ordering::Acquire)
    }

    pub fn release_sender(&self) {
        self.sender_released.store(true, Ordering::Release);
    }
}

/// Scans `term` from `offset` for up to `max_length` bytes of contiguous committed frames
/// (`TermScanner.scanForAvailability`). Returns `(available, padding)`: a trailing padding
/// frame contributes only its header to `available` and the rest to `padding`.
pub fn scan_for_availability(
    term: &aeron_agrona::AtomicBuffer<'_>,
    offset: usize,
    max_length: usize,
) -> (usize, usize) {
    let max_length = max_length.min(term.capacity() - offset);
    let mut available = 0usize;
    let mut padding = 0usize;
    loop {
        let frame_offset = offset + available;
        let frame_length = frame_descriptor::frame_length_volatile(term, frame_offset);
        if frame_length <= 0 {
            break;
        }
        let mut aligned = align(frame_length as usize);
        if frame_descriptor::is_padding_frame(term, frame_offset) {
            padding = aligned - data::HEADER_LENGTH;
            aligned = data::HEADER_LENGTH;
        }
        available += aligned;
        if available > max_length {
            available -= aligned;
            padding = 0;
            break;
        }
        if padding != 0 || available >= max_length {
            break;
        }
    }
    (available, padding)
}

#[inline]
pub(crate) fn align(length: usize) -> usize {
    (length + FRAME_ALIGNMENT - 1) & !(FRAME_ALIGNMENT - 1)
}

/// Sender-side state of a network publication.
#[derive(Debug)]
pub struct SenderPublication {
    pub registration_id: i64,
    pub endpoint_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    initial_term_id: i32,
    term_length: usize,
    position_bits_to_shift: u32,
    mtu_length: usize,
    ttl: i32,
    sender_position: AtomicCounter<'static>,
    sender_limit: AtomicCounter<'static>,
    flow_control: Box<dyn FlowControl>,
    retransmit_handler: RetransmitHandler,
    due_retransmits: Vec<RetransmitAction>,
    has_initial_connection: bool,
    is_setup_elicited: bool,
    time_of_last_setup_ns: i64,
    time_of_last_data_or_heartbeat_ns: i64,
    shared: Arc<PublicationShared>,
    log: LogBufferView<'static>,
    // Last: keeps the mapping behind `log` alive.
    _log_buffers: Arc<LogBuffers>,
}

impl SenderPublication {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registration_id: i64,
        endpoint_id: i64,
        session_id: i32,
        stream_id: i32,
        ttl: i32,
        sender_position: AtomicCounter<'static>,
        sender_limit: AtomicCounter<'static>,
        flow_control: Box<dyn FlowControl>,
        retransmit_handler: RetransmitHandler,
        shared: Arc<PublicationShared>,
        log_buffers: Arc<LogBuffers>,
        now_ns: i64,
    ) -> Self {
        // SAFETY: `log_buffers` is stored in this struct (last field, dropped after `log`).
        let log = unsafe { log_buffers.detached_view() };
        let metadata = log.metadata();
        let term_length = log.term_length();
        Self {
            registration_id,
            endpoint_id,
            session_id,
            stream_id,
            initial_term_id: metadata.initial_term_id(),
            term_length,
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            mtu_length: metadata.mtu_length() as usize,
            ttl,
            sender_position,
            sender_limit,
            flow_control,
            retransmit_handler,
            due_retransmits: Vec::with_capacity(16),
            has_initial_connection: false,
            is_setup_elicited: false,
            time_of_last_setup_ns: now_ns - PUBLICATION_SETUP_TIMEOUT_NS - 1,
            time_of_last_data_or_heartbeat_ns: now_ns,
            shared,
            log,
            _log_buffers: log_buffers,
        }
    }

    /// Shared state handle.
    pub fn shared(&self) -> &Arc<PublicationShared> {
        &self.shared
    }

    /// Current sender position.
    pub fn sender_position(&self) -> i64 {
        self.sender_position.get()
    }

    /// Current sender limit.
    pub fn sender_limit(&self) -> i64 {
        self.sender_limit.get()
    }

    fn is_end_of_stream(&self, sender_position: i64) -> bool {
        let metadata = self.log.metadata();
        metadata.signal_eos() && sender_position >= metadata.end_of_stream_position()
    }

    /// One send cycle (`NetworkPublication.send`). Returns bytes sent.
    pub fn send(
        &mut self,
        now_ns: i64,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        let sender_position = self.sender_position.get();
        let active_term_id = compute_term_id_from_position(
            sender_position,
            self.position_bits_to_shift,
            self.initial_term_id,
        );
        let term_offset = (sender_position as usize & (self.term_length - 1)) as i32;

        if !self.has_initial_connection || self.is_setup_elicited {
            self.setup_message_check(now_ns, active_term_id, term_offset, endpoint, counters);
        }

        let mut bytes_sent =
            self.send_data(now_ns, sender_position, term_offset, endpoint, counters);
        if bytes_sent == 0 {
            bytes_sent = self.heartbeat_message_check(
                now_ns,
                active_term_id,
                term_offset,
                endpoint,
                counters,
            );
            let is_eos = self.is_end_of_stream(sender_position);
            let limit =
                self.flow_control
                    .on_idle(now_ns, self.sender_limit.get(), sender_position, is_eos);
            self.sender_limit.set_ordered(limit);
        }
        bytes_sent += self.process_retransmits(now_ns, endpoint, counters);
        bytes_sent
    }

    fn process_retransmits(
        &mut self,
        now_ns: i64,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        let mut due = std::mem::take(&mut self.due_retransmits);
        self.retransmit_handler.process_timeouts(now_ns, &mut due);
        let mut bytes = 0;
        for action in due.drain(..) {
            bytes += self.resend(
                action.term_id,
                action.term_offset,
                action.length,
                endpoint,
                counters,
            );
        }
        self.due_retransmits = due;
        bytes
    }

    fn setup_message_check(
        &mut self,
        now_ns: i64,
        active_term_id: i32,
        term_offset: i32,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) {
        if self.time_of_last_setup_ns + PUBLICATION_SETUP_TIMEOUT_NS - now_ns < 0 {
            let mut frame = [0u8; setup::HEADER_LENGTH];
            wire::write_setup(
                &mut frame,
                term_offset,
                self.session_id,
                self.stream_id,
                self.initial_term_id,
                active_term_id,
                self.term_length as i32,
                self.mtu_length as i32,
                self.ttl,
            );
            endpoint.send(&frame, counters);
            self.time_of_last_setup_ns = now_ns;
            self.time_of_last_data_or_heartbeat_ns = now_ns;
            if self.has_initial_connection {
                self.is_setup_elicited = false;
            }
        }
    }

    fn send_data(
        &mut self,
        now_ns: i64,
        sender_position: i64,
        term_offset: i32,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        let available_window = self.sender_limit.get() - sender_position;
        if available_window <= 0 {
            if self.has_initial_connection {
                counters.sender_flow_control_limits.increment();
            }
            return 0;
        }
        let scan_limit = (available_window as usize).min(self.mtu_length);
        let term = self.log.term(index_by_position(
            sender_position,
            self.position_bits_to_shift,
        ));
        let (available, padding) = scan_for_availability(&term, term_offset as usize, scan_limit);
        if available == 0 {
            return 0;
        }
        // SAFETY: the range [term_offset, term_offset + available) lies within the term and
        // holds frames already committed by the publisher (observed with a volatile frame
        // length read); it is not rewritten until the publisher limit passes it again.
        let bytes = unsafe { term.slice(term_offset as usize, available) }
            .expect("scan is bounded by the term");
        let sent = endpoint.send(bytes, counters);
        if sent == available {
            self.time_of_last_data_or_heartbeat_ns = now_ns;
            self.sender_position
                .set_ordered(sender_position + (available + padding) as i64);
        } else {
            counters.short_sends.increment();
        }
        sent
    }

    fn heartbeat_message_check(
        &mut self,
        now_ns: i64,
        active_term_id: i32,
        term_offset: i32,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        if self.time_of_last_data_or_heartbeat_ns + PUBLICATION_HEARTBEAT_TIMEOUT_NS - now_ns >= 0 {
            return 0;
        }
        let sender_position = self.sender_position.get();
        let flags = if self.is_end_of_stream(sender_position) {
            data::BEGIN_AND_END_FLAGS | data::EOS_FLAG
        } else {
            data::BEGIN_AND_END_FLAGS
        };
        let mut frame = [0u8; data::HEADER_LENGTH];
        wire::write_heartbeat(
            &mut frame,
            flags,
            term_offset,
            self.session_id,
            self.stream_id,
            active_term_id,
        );
        let sent = endpoint.send(&frame, counters);
        counters.heartbeats_sent.increment();
        self.time_of_last_data_or_heartbeat_ns = now_ns;
        sent
    }

    /// Handles a status message (`NetworkPublication.onStatusMessage`).
    pub fn on_status_message(&mut self, sm: &StatusMessageView<'_>, src: SocketAddr, now_ns: i64) {
        if !self.has_initial_connection {
            self.has_initial_connection = true;
        }
        if sm.is_setup_requested() {
            // Setup-eliciting SMs carry no consumption position; respond with SETUP promptly.
            self.is_setup_elicited = true;
            self.time_of_last_setup_ns = now_ns - PUBLICATION_SETUP_TIMEOUT_NS - 1;
            return;
        }
        self.shared
            .time_of_last_status_message_ns
            .store(now_ns, Ordering::Release);
        let limit = self.flow_control.on_status_message(
            sm,
            src,
            self.sender_limit.get(),
            self.initial_term_id,
            self.position_bits_to_shift,
            now_ns,
        );
        self.sender_limit.set_ordered(limit);
        if self.flow_control.has_required_receivers() {
            self.shared.set_has_receivers(true);
            self.log.metadata().set_is_connected(true);
        }
    }

    /// `true` when `position` is still held in the term buffers behind the sender position.
    fn is_resendable(&self, position: i64) -> bool {
        let sender_position = self.sender_position.get();
        let bottom_resend_window = sender_position
            - (self.term_length as i64 / 2)
            - compute_max_message_length(self.term_length) as i64;
        position < sender_position && position >= bottom_resend_window
    }

    /// Handles a NAK (`NetworkPublication.onNak`, Req 13.2, 13.3): a region still in the
    /// term buffer is retransmitted after the retransmit delay, duplicates within the linger
    /// period are ignored, and NAKs for overwritten (or unsent) data are ignored and counted.
    pub fn on_nak(
        &mut self,
        nak: &NakView<'_>,
        now_ns: i64,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        let position = compute_position(
            nak.term_id(),
            nak.term_offset(),
            self.position_bits_to_shift,
            self.initial_term_id,
        );
        if !self.is_resendable(position) {
            // Counted on the retransmit overflow counter: the system counter for NAKs that
            // could not be served.
            counters.retransmit_overflow.increment();
            return 0;
        }
        match self.retransmit_handler.on_nak(
            nak.term_id(),
            nak.term_offset(),
            nak.length(),
            self.term_length,
            self.term_length,
            now_ns,
        ) {
            NakOutcome::ResendNow(a) => {
                self.resend(a.term_id, a.term_offset, a.length, endpoint, counters)
            }
            NakOutcome::Overflow => {
                counters.retransmit_overflow.increment();
                0
            }
            NakOutcome::Delayed | NakOutcome::Duplicate | NakOutcome::Invalid => 0,
        }
    }

    /// Resends `[term_offset, term_offset + length)` of `term_id` if still in the term buffer
    /// (`NetworkPublication.resend`). Returns bytes sent.
    pub fn resend(
        &mut self,
        resend_term_id: i32,
        term_offset: i32,
        length: i32,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) -> usize {
        let resend_position = compute_position(
            resend_term_id,
            term_offset,
            self.position_bits_to_shift,
            self.initial_term_id,
        );
        if !self.is_resendable(resend_position) {
            counters.retransmit_overflow.increment();
            return 0;
        }
        let term = self.log.term(index_by_position(
            resend_position,
            self.position_bits_to_shift,
        ));
        let mut remaining = length.max(0) as usize;
        let mut offset = term_offset as usize;
        let mut total = 0;
        while remaining > 0 && offset < self.term_length {
            let scan_limit = remaining.min(self.mtu_length);
            let (available, padding) = scan_for_availability(&term, offset, scan_limit);
            if available == 0 {
                break;
            }
            // SAFETY: the range was committed by the publisher and lies within the term.
            let bytes = unsafe { term.slice(offset, available) }.expect("bounded by the term");
            let sent = endpoint.send(bytes, counters);
            if sent != available {
                counters.short_sends.increment();
                break;
            }
            counters.retransmits_sent.increment();
            counters.retransmitted_bytes.get_and_add(available as i64);
            total += sent;
            let advance = available + padding;
            offset += advance;
            remaining = remaining.saturating_sub(advance);
        }
        total
    }

    /// Answers an RTT measurement request (`NetworkPublication.onRttMeasurement`).
    pub fn on_rtt_measurement(
        &mut self,
        msg: &RttmView<'_>,
        src: SocketAddr,
        endpoint: &mut SendChannelEndpoint,
        counters: &SenderCounters,
    ) {
        if msg.is_reply_requested() {
            let mut frame = [0u8; rttm::HEADER_LENGTH];
            wire::write_rttm(
                &mut frame,
                0,
                self.session_id,
                self.stream_id,
                msg.echo_timestamp(),
                0,
                msg.receiver_id(),
            );
            endpoint.send_to(&frame, src, counters);
        }
    }
}

/// Lifecycle state of a network publication (conductor side).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkPublicationState {
    Active,
    Draining,
    Linger {
        deadline_ns: i64,
    },
    /// Removal requested from the sender; waiting for it to release.
    Closing,
}

/// Conductor-side state of a network publication.
#[derive(Debug)]
pub struct NetworkPublication {
    pub registration_id: i64,
    pub channel: String,
    pub canonical_form: String,
    pub endpoint_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub is_exclusive: bool,
    pub mtu_length: usize,
    pub term_length: usize,
    initial_term_id: i32,
    position_bits_to_shift: u32,
    term_window_length: i64,
    linger_timeout_ns: i64,
    connection_timeout_ns: i64,
    ref_count: i32,
    state: NetworkPublicationState,
    clean_position: i64,
    pub publisher_pos: AtomicCounter<'static>,
    pub publisher_limit: AtomicCounter<'static>,
    pub sender_position: AtomicCounter<'static>,
    pub sender_limit: AtomicCounter<'static>,
    shared: Arc<PublicationShared>,
    log_file: PathBuf,
    log: LogBufferView<'static>,
    // Last: keeps the mapping behind `log` alive.
    log_buffers: Arc<LogBuffers>,
}

impl NetworkPublication {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registration_id: i64,
        channel: String,
        canonical_form: String,
        endpoint_id: i64,
        session_id: i32,
        stream_id: i32,
        is_exclusive: bool,
        term_window_length: i64,
        linger_timeout_ns: i64,
        connection_timeout_ns: i64,
        publisher_pos: AtomicCounter<'static>,
        publisher_limit: AtomicCounter<'static>,
        sender_position: AtomicCounter<'static>,
        sender_limit: AtomicCounter<'static>,
        shared: Arc<PublicationShared>,
        log_buffers: Arc<LogBuffers>,
        log_file: PathBuf,
    ) -> Self {
        // SAFETY: `log_buffers` is stored in this struct (last field, dropped after `log`).
        let log = unsafe { log_buffers.detached_view() };
        let metadata = log.metadata();
        let term_length = log.term_length();
        let mut publication = Self {
            registration_id,
            channel,
            canonical_form,
            endpoint_id,
            session_id,
            stream_id,
            is_exclusive,
            mtu_length: metadata.mtu_length() as usize,
            term_length,
            initial_term_id: metadata.initial_term_id(),
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            term_window_length,
            linger_timeout_ns,
            connection_timeout_ns,
            ref_count: 0,
            state: NetworkPublicationState::Active,
            clean_position: 0,
            publisher_pos,
            publisher_limit,
            sender_position,
            sender_limit,
            shared,
            log_file,
            log,
            log_buffers,
        };
        publication.clean_position = publication.producer_position();
        publication
    }

    pub fn state(&self) -> NetworkPublicationState {
        self.state
    }

    pub fn log_file(&self) -> &PathBuf {
        &self.log_file
    }

    pub fn log_buffers(&self) -> &Arc<LogBuffers> {
        &self.log_buffers
    }

    pub fn shared(&self) -> &Arc<PublicationShared> {
        &self.shared
    }

    pub fn ref_count(&self) -> i32 {
        self.ref_count
    }

    pub fn is_connected(&self) -> bool {
        self.shared.has_receivers()
    }

    /// Current producer (tail) position.
    pub fn producer_position(&self) -> i64 {
        let raw_tail = self.log.metadata().active_raw_tail_volatile();
        compute_position(
            term_id(raw_tail),
            term_offset(raw_tail, self.term_length as i64),
            self.position_bits_to_shift,
            self.initial_term_id,
        )
    }

    pub fn inc_ref(&mut self) {
        self.ref_count += 1;
    }

    /// Removes a publisher reference; at zero the end of stream is published and the
    /// publication drains.
    pub fn dec_ref(&mut self) {
        self.ref_count -= 1;
        if self.ref_count == 0 {
            let producer_position = self.producer_position();
            self.publisher_limit.set_ordered(producer_position);
            self.log
                .metadata()
                .set_end_of_stream_position(producer_position);
            if self.state == NetworkPublicationState::Active {
                self.state = NetworkPublicationState::Draining;
            }
        }
    }

    /// Marks the publication revoked.
    pub fn revoke(&self) {
        self.log.metadata().set_is_publication_revoked(true);
    }

    /// Publisher limit from the sender position while connected (`updatePublisherPositionAndLimit`).
    pub fn update_publisher_position_and_limit(&mut self) -> usize {
        if self.state != NetworkPublicationState::Active {
            return 0;
        }
        let producer_position = self.producer_position();
        self.publisher_pos.set_ordered(producer_position);
        let sender_position = self.sender_position.get();
        if self.is_connected() {
            let proposed = sender_position + self.term_window_length;
            if proposed > self.publisher_limit.get() {
                self.clean_buffer_to(sender_position - self.term_length as i64);
                self.publisher_limit.set_ordered(proposed);
                return 1;
            }
        } else if self.publisher_limit.get() > sender_position {
            self.publisher_limit.set_ordered(sender_position);
            return 1;
        }
        0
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
            term.set_memory(term_offset + 8, length - 8, 0)
                .expect("clean range within term");
            term.put_i64_ordered(term_offset, 0)
                .expect("clean range within term");
            self.clean_position = clean_position + length as i64;
        }
    }

    /// Timer driven lifecycle. Returns `true` when the sender must be asked to remove the
    /// publication.
    pub fn on_time_event(&mut self, now_ns: i64) -> bool {
        if self.shared.has_receivers()
            && now_ns > self.shared.time_of_last_status_message_ns() + self.connection_timeout_ns
        {
            self.shared.set_has_receivers(false);
            self.log.metadata().set_is_connected(false);
        }
        match self.state {
            NetworkPublicationState::Active | NetworkPublicationState::Closing => false,
            NetworkPublicationState::Draining => {
                let producer_position = self.producer_position();
                if self.sender_position.get() >= producer_position || !self.is_connected() {
                    self.state = NetworkPublicationState::Linger {
                        deadline_ns: now_ns + self.linger_timeout_ns,
                    };
                }
                false
            }
            NetworkPublicationState::Linger { deadline_ns } => {
                if now_ns - deadline_ns >= 0 {
                    self.state = NetworkPublicationState::Closing;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// `true` when the sender has released the publication and resources can be freed.
    pub fn is_releasable(&self) -> bool {
        self.state == NetworkPublicationState::Closing && self.shared.is_sender_released()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_agrona::AlignedBuffer;
    use aeron_protocol::frame::frame_type;

    fn put_frame(term: &aeron_agrona::AtomicBuffer<'_>, offset: usize, length: i32, ftype: u16) {
        term.put_bytes(offset + 6, &ftype.to_le_bytes()).unwrap();
        frame_descriptor::frame_length_ordered(term, offset, length);
    }

    #[test]
    fn scanner_stops_at_limit_gap_and_padding() {
        let backing = AlignedBuffer::new(64 * 1024);
        let term = backing.buffer();
        put_frame(&term, 0, 100, frame_type::DATA); // aligned 128
        put_frame(&term, 128, 32, frame_type::DATA); // 32
        assert_eq!(scan_for_availability(&term, 0, 4096), (160, 0));
        assert_eq!(scan_for_availability(&term, 0, 150), (128, 0));
        assert_eq!(scan_for_availability(&term, 0, 100), (0, 0));
        put_frame(&term, 160, 1024, frame_type::PAD);
        assert_eq!(scan_for_availability(&term, 0, 4096), (192, 992));
        assert_eq!(scan_for_availability(&term, 160, 4096), (32, 992));
    }
}
