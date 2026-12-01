//! Driver-side IPC publication (`io.aeron.driver.IpcPublication` at 1.53.0), Req 11.1-11.3.

use std::path::PathBuf;
use std::sync::Arc;

use aeron_agrona::AtomicCounter;
use aeron_protocol::logbuffer::{
    compute_position, index_by_position, position_bits_to_shift, term_id, term_offset,
    LogBufferView, LogBuffers,
};

/// Lifecycle state of an IPC publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpcPublicationState {
    /// Accepting publishers and subscribers.
    Active,
    /// No publishers left; waiting for subscribers to consume the remaining data.
    Draining,
    /// Retained for the linger timeout before resources are released (Req 9.6).
    Linger { deadline_ns: i64 },
    /// Resources released.
    Done,
}

/// State of an untethered subscriber (upstream `UntetheredSubscription.State`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UntetheredState {
    Active,
    Linger,
    Resting,
}

/// A subscriber position attached to the publication.
#[derive(Debug)]
pub struct IpcSubscriber {
    /// Registration id of the subscription.
    pub subscription_registration_id: i64,
    /// Subscriber position counter written by the client.
    pub position: AtomicCounter<'static>,
    /// `false` for `tether=false` subscriptions.
    pub tether: bool,
    /// `rejoin` flag of the subscription.
    pub rejoin: bool,
    /// Untethered state machine (only meaningful when `tether` is false).
    pub untethered_state: UntetheredState,
    /// Last time the untethered subscriber was within the window, or entered its state.
    pub time_of_last_update_ns: i64,
}

impl IpcSubscriber {
    /// `true` when the subscriber participates in flow control and draining.
    pub fn is_counted(&self) -> bool {
        self.tether || self.untethered_state == UntetheredState::Active
    }
}

/// Timeouts and window settings resolved for a publication.
#[derive(Debug, Clone, Copy)]
pub struct IpcPublicationParams {
    pub term_window_length: i64,
    pub linger_timeout_ns: i64,
    pub untethered_window_limit_timeout_ns: i64,
    pub untethered_linger_timeout_ns: i64,
    pub untethered_resting_timeout_ns: i64,
}

/// Untethered subscriber transitions reported to the conductor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UntetheredEvent {
    /// Subscriber fell behind for too long; send `ON_UNAVAILABLE_IMAGE`.
    Unavailable { subscription_registration_id: i64 },
    /// Subscriber rejoins after resting; send `ON_AVAILABLE_IMAGE` with the join position.
    Rejoined {
        subscription_registration_id: i64,
        position_counter_id: i32,
        join_position: i64,
    },
    /// Subscriber dropped (no rejoin); its position counter must be freed.
    Removed { position_counter_id: i32 },
}

/// A driver-managed IPC publication sharing one log buffer between publishers and subscribers.
#[derive(Debug)]
pub struct IpcPublication {
    registration_id: i64,
    channel: String,
    session_id: i32,
    stream_id: i32,
    is_exclusive: bool,
    initial_term_id: i32,
    starting_term_id: i32,
    starting_term_offset: i32,
    term_length: usize,
    mtu_length: usize,
    position_bits_to_shift: u32,
    params: IpcPublicationParams,
    trip_gain: i64,
    trip_limit: i64,
    consumer_position: i64,
    clean_position: i64,
    ref_count: i32,
    state: IpcPublicationState,
    publisher_pos: AtomicCounter<'static>,
    publisher_limit: AtomicCounter<'static>,
    subscribers: Vec<IpcSubscriber>,
    log: LogBufferView<'static>,
    log_file: PathBuf,
    // Last: keeps the mapping behind `log` alive.
    log_buffers: Arc<LogBuffers>,
}

impl IpcPublication {
    /// Creates a publication over an initialised log.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registration_id: i64,
        channel: String,
        session_id: i32,
        stream_id: i32,
        is_exclusive: bool,
        starting_term_id: i32,
        starting_term_offset: i32,
        params: IpcPublicationParams,
        publisher_pos: AtomicCounter<'static>,
        publisher_limit: AtomicCounter<'static>,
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
            session_id,
            stream_id,
            is_exclusive,
            initial_term_id: metadata.initial_term_id(),
            starting_term_id,
            starting_term_offset,
            term_length,
            mtu_length: metadata.mtu_length() as usize,
            position_bits_to_shift: position_bits_to_shift(term_length as i32),
            trip_gain: params.term_window_length >> 3,
            params,
            trip_limit: 0,
            consumer_position: 0,
            clean_position: 0,
            ref_count: 0,
            state: IpcPublicationState::Active,
            publisher_pos,
            publisher_limit,
            subscribers: Vec::new(),
            log,
            log_file,
            log_buffers,
        };
        let producer_position = publication.producer_position();
        publication.consumer_position = producer_position;
        publication.clean_position = producer_position;
        publication
    }

    pub fn registration_id(&self) -> i64 {
        self.registration_id
    }

    pub fn channel(&self) -> &str {
        &self.channel
    }

    pub fn session_id(&self) -> i32 {
        self.session_id
    }

    pub fn stream_id(&self) -> i32 {
        self.stream_id
    }

    pub fn is_exclusive(&self) -> bool {
        self.is_exclusive
    }

    pub fn initial_term_id(&self) -> i32 {
        self.initial_term_id
    }

    pub fn starting_term_id(&self) -> i32 {
        self.starting_term_id
    }

    pub fn starting_term_offset(&self) -> i32 {
        self.starting_term_offset
    }

    pub fn term_length(&self) -> usize {
        self.term_length
    }

    pub fn mtu_length(&self) -> usize {
        self.mtu_length
    }

    pub fn state(&self) -> IpcPublicationState {
        self.state
    }

    pub fn ref_count(&self) -> i32 {
        self.ref_count
    }

    pub fn log_file(&self) -> &PathBuf {
        &self.log_file
    }

    pub fn log(&self) -> LogBufferView<'static> {
        self.log
    }

    /// Shared handle on the mapped log (keeps [`IpcPublication::log`] valid when cloned).
    pub fn log_buffers(&self) -> &Arc<LogBuffers> {
        &self.log_buffers
    }

    pub fn publisher_limit(&self) -> &AtomicCounter<'static> {
        &self.publisher_limit
    }

    pub fn publisher_pos(&self) -> &AtomicCounter<'static> {
        &self.publisher_pos
    }

    pub fn subscribers(&self) -> &[IpcSubscriber] {
        &self.subscribers
    }

    pub fn consumer_position(&self) -> i64 {
        self.consumer_position
    }

    pub fn params(&self) -> &IpcPublicationParams {
        &self.params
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

    /// Position a new subscriber joins at: the slowest counted subscriber, or the consumer
    /// position when there are none.
    pub fn join_position(&self) -> i64 {
        self.subscribers
            .iter()
            .filter(|s| s.is_counted())
            .map(|s| s.position.get())
            .fold(self.consumer_position, i64::min)
    }

    /// `true` while new subscribers may be linked.
    pub fn is_accepting_subscriptions(&self) -> bool {
        match self.state {
            IpcPublicationState::Active => true,
            IpcPublicationState::Draining => !self.is_drained(self.producer_position()),
            _ => false,
        }
    }

    /// `true` if `subscription_registration_id` is linked.
    pub fn is_linked(&self, subscription_registration_id: i64) -> bool {
        self.subscribers
            .iter()
            .any(|s| s.subscription_registration_id == subscription_registration_id)
    }

    /// Adds a publisher reference.
    pub fn inc_ref(&mut self) {
        self.ref_count += 1;
    }

    /// Removes a publisher reference; at zero the end of stream is published and the
    /// publication drains (Req 9.6).
    pub fn dec_ref(&mut self) {
        self.ref_count -= 1;
        if self.ref_count == 0 {
            let producer_position = self.producer_position();
            self.publisher_limit.set_ordered(producer_position);
            self.log
                .metadata()
                .set_end_of_stream_position(producer_position);
            if !self.log.metadata().is_publication_revoked()
                && self.state == IpcPublicationState::Active
            {
                self.state = IpcPublicationState::Draining;
            }
        }
    }

    /// Marks the publication revoked.
    pub fn revoke(&self) {
        self.log.metadata().set_is_publication_revoked(true);
    }

    /// Attaches a subscriber position.
    pub fn add_subscriber(&mut self, subscriber: IpcSubscriber) {
        self.subscribers.push(subscriber);
        self.log.metadata().set_is_connected(true);
    }

    /// Detaches a subscriber, returning its position counter id for freeing.
    pub fn remove_subscriber(&mut self, subscription_registration_id: i64) -> Option<i32> {
        let index = self
            .subscribers
            .iter()
            .position(|s| s.subscription_registration_id == subscription_registration_id)?;
        let removed = self.subscribers.swap_remove(index);
        if !self.subscribers.iter().any(IpcSubscriber::is_counted) {
            self.log.metadata().set_is_connected(false);
        }
        Some(removed.position.id())
    }

    /// Removes every subscriber, returning their position counter ids.
    pub fn remove_all_subscribers(&mut self) -> Vec<(i64, i32)> {
        self.log.metadata().set_is_connected(false);
        self.subscribers
            .drain(..)
            .map(|s| (s.subscription_registration_id, s.position.id()))
            .collect()
    }

    /// Updates the publisher position and limit from the subscribers (Req 11.2). Called on
    /// every conductor duty cycle. Returns the work count.
    pub fn update_publisher_position_and_limit(&mut self) -> i32 {
        if self.state != IpcPublicationState::Active {
            return 0;
        }
        let producer_position = self.producer_position();
        self.publisher_pos.set_ordered(producer_position);

        let mut counted = self
            .subscribers
            .iter()
            .filter(|s| s.is_counted())
            .peekable();
        if counted.peek().is_some() {
            let mut min_subscriber_position = i64::MAX;
            let mut max_subscriber_position = self.consumer_position;
            for subscriber in counted {
                let position = subscriber.position.get();
                min_subscriber_position = min_subscriber_position.min(position);
                max_subscriber_position = max_subscriber_position.max(position);
            }
            if max_subscriber_position > self.consumer_position {
                self.consumer_position = max_subscriber_position;
            }
            let new_limit_position = min_subscriber_position + self.params.term_window_length;
            if new_limit_position >= self.trip_limit {
                self.clean_buffer_to(min_subscriber_position);
                self.publisher_limit.set_ordered(new_limit_position);
                self.trip_limit = new_limit_position + self.trip_gain;
                return 1;
            }
        } else if self.publisher_limit.get() > self.consumer_position {
            self.trip_limit = self.consumer_position;
            self.publisher_limit.set_ordered(self.consumer_position);
            self.clean_buffer_to(self.consumer_position);
            return 1;
        }
        0
    }

    /// Zeroes consumed space up to `position` so terms can be reused (`cleanBufferTo`).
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

    fn is_drained(&self, producer_position: i64) -> bool {
        self.subscribers
            .iter()
            .filter(|s| s.is_counted())
            .all(|s| s.position.get() >= producer_position)
    }

    /// Checks untethered subscribers (Req 11.3), returning events for the conductor.
    pub fn check_untethered_subscriptions(&mut self, now_ns: i64) -> Vec<UntetheredEvent> {
        let window = self.params.term_window_length;
        let untethered_window_limit = (self.consumer_position - window) + (window >> 2);
        let mut events = Vec::new();
        let mut i = 0;
        while i < self.subscribers.len() {
            let params = self.params;
            let s = &mut self.subscribers[i];
            if s.tether {
                i += 1;
                continue;
            }
            match s.untethered_state {
                UntetheredState::Active => {
                    if s.position.get() > untethered_window_limit {
                        s.time_of_last_update_ns = now_ns;
                    } else if s.time_of_last_update_ns + params.untethered_window_limit_timeout_ns
                        - now_ns
                        <= 0
                    {
                        events.push(UntetheredEvent::Unavailable {
                            subscription_registration_id: s.subscription_registration_id,
                        });
                        s.untethered_state = UntetheredState::Linger;
                        s.time_of_last_update_ns = now_ns;
                    }
                }
                UntetheredState::Linger => {
                    if s.time_of_last_update_ns + params.untethered_linger_timeout_ns - now_ns <= 0
                    {
                        if s.rejoin {
                            s.untethered_state = UntetheredState::Resting;
                            s.time_of_last_update_ns = now_ns;
                        } else {
                            let removed = self.subscribers.swap_remove(i);
                            events.push(UntetheredEvent::Removed {
                                position_counter_id: removed.position.id(),
                            });
                            continue;
                        }
                    }
                }
                UntetheredState::Resting => {
                    if s.time_of_last_update_ns + params.untethered_resting_timeout_ns - now_ns <= 0
                    {
                        let subscription_registration_id = s.subscription_registration_id;
                        let position_counter_id = s.position.id();
                        // The resting subscriber is not counted, so it rejoins at the slowest
                        // active subscriber (or the consumer position).
                        let join_position = self.join_position();
                        let s = &mut self.subscribers[i];
                        s.position.set_ordered(join_position);
                        s.untethered_state = UntetheredState::Active;
                        s.time_of_last_update_ns = now_ns;
                        events.push(UntetheredEvent::Rejoined {
                            subscription_registration_id,
                            position_counter_id,
                            join_position,
                        });
                    }
                }
            }
            i += 1;
        }
        events
    }

    /// Timer-driven state machine (`onTimeEvent`). Returns `true` when the publication has
    /// transitioned to linger (the conductor then notifies linked subscriptions).
    pub fn on_time_event(&mut self, now_ns: i64) -> bool {
        match self.state {
            IpcPublicationState::Active => {
                if self.log.metadata().is_publication_revoked() {
                    let revoked_position = self.producer_position();
                    self.publisher_limit.set_ordered(revoked_position);
                    self.log
                        .metadata()
                        .set_end_of_stream_position(revoked_position);
                    self.log.metadata().set_is_connected(false);
                    self.enter_linger(now_ns);
                    return true;
                }
                let connected = self.subscribers.iter().any(IpcSubscriber::is_counted);
                if self.log.metadata().is_connected() != connected {
                    self.log.metadata().set_is_connected(connected);
                }
                self.publisher_pos.set_ordered(self.producer_position());
                false
            }
            IpcPublicationState::Draining => {
                let producer_position = self.producer_position();
                self.publisher_pos.set_ordered(producer_position);
                if self.is_drained(producer_position) {
                    self.enter_linger(now_ns);
                    return true;
                }
                false
            }
            IpcPublicationState::Linger { .. } | IpcPublicationState::Done => false,
        }
    }

    fn enter_linger(&mut self, now_ns: i64) {
        self.state = IpcPublicationState::Linger {
            deadline_ns: now_ns + self.params.linger_timeout_ns,
        };
    }

    /// `true` when lingering is over and no publisher references remain.
    pub fn is_linger_expired(&self, now_ns: i64) -> bool {
        matches!(self.state, IpcPublicationState::Linger { deadline_ns } if now_ns - deadline_ns >= 0)
            && self.ref_count == 0
    }

    /// Marks resources released.
    pub fn mark_done(&mut self) {
        self.state = IpcPublicationState::Done;
    }
}
