//! Client-side publication handles (`io.aeron.Publication`, `ConcurrentPublication`,
//! `ExclusivePublication` at 1.53.0), Req 14.1-14.10, 27.4.
//!
//! The steady-state `offer` / `try_claim` paths read the publisher limit counter, append into
//! the term buffer and return an [`OfferResult`]; they perform no heap allocation and take no
//! locks.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use aeron_agrona::{align, AtomicCounter};
use aeron_protocol::cnc::CncFile;
use aeron_protocol::command::{event, RemoveMessage};
use aeron_protocol::frame::{data, FRAME_ALIGNMENT};
use aeron_protocol::logbuffer::{LogBufferView, LogBuffers};

use crate::aeron::{lock, SharedConductor};
use crate::term_appender::{
    AppendError, AppendOutcome, BufferClaim, ClaimOutcome, ConcurrentTermAppender,
    ExclusiveTermAppender, ReservedValueSupplier,
};

/// Outcome of an offer (Req 14.10). Back-pressure and similar conditions are normal control
/// flow, not errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferResult {
    /// Appended; the new stream position.
    Position(i64),
    /// No subscriber is connected (Req 14.4).
    NotConnected,
    /// The publisher limit was reached (Req 14.5).
    BackPressured,
    /// An administrative action, e.g. term rotation, is in progress; retry (Req 14.6).
    AdminAction,
    /// The publication is closed (Req 14.7).
    Closed,
    /// The log reached its maximum possible position (Req 14.8).
    MaxPositionExceeded,
}

impl OfferResult {
    /// Upstream numeric code (`Publication.NOT_CONNECTED` etc.), or the position on success.
    pub fn as_raw(self) -> i64 {
        match self {
            OfferResult::Position(p) => p,
            OfferResult::NotConnected => -1,
            OfferResult::BackPressured => -2,
            OfferResult::AdminAction => -3,
            OfferResult::Closed => -4,
            OfferResult::MaxPositionExceeded => -5,
        }
    }

    /// `true` for [`OfferResult::Position`].
    pub fn is_success(self) -> bool {
        matches!(self, OfferResult::Position(_))
    }

    fn from_append(outcome: AppendOutcome) -> Self {
        match outcome {
            AppendOutcome::Position(p) => OfferResult::Position(p),
            AppendOutcome::AdminAction => OfferResult::AdminAction,
            AppendOutcome::MaxPositionExceeded => OfferResult::MaxPositionExceeded,
        }
    }
}

/// Outcome of a `try_claim`.
#[derive(Debug)]
pub enum TryClaim<'a> {
    /// Space was claimed; fill it and [`BufferClaim::commit`] (dropping aborts).
    Claimed {
        position: i64,
        claim: BufferClaim<'a>,
    },
    /// Nothing was claimed.
    NotClaimed(OfferResult),
}

/// State shared by both publication flavours.
pub(crate) struct PublicationInner {
    conductor: SharedConductor,
    client_closed: Arc<AtomicBool>,
    channel: String,
    original_registration_id: i64,
    registration_id: i64,
    stream_id: i32,
    session_id: i32,
    publication_limit: AtomicCounter<'static>,
    channel_status_id: i32,
    log: LogBufferView<'static>,
    closed: AtomicBool,
    // Mappings behind the 'static views above; declared last so they drop last.
    _log_buffers: Arc<LogBuffers>,
    _cnc: Arc<CncFile>,
}

impl PublicationInner {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        conductor: SharedConductor,
        client_closed: Arc<AtomicBool>,
        channel: String,
        original_registration_id: i64,
        registration_id: i64,
        stream_id: i32,
        session_id: i32,
        publication_limit: AtomicCounter<'static>,
        channel_status_id: i32,
        log_buffers: Arc<LogBuffers>,
        cnc: Arc<CncFile>,
    ) -> Self {
        // SAFETY: `log_buffers` is kept alive by this struct for as long as `log` is used.
        let log = unsafe { log_buffers.detached_view() };
        Self {
            conductor,
            client_closed,
            channel,
            original_registration_id,
            registration_id,
            stream_id,
            session_id,
            publication_limit,
            channel_status_id,
            log,
            closed: AtomicBool::new(false),
            _log_buffers: log_buffers,
            _cnc: cnc,
        }
    }

    pub(crate) fn log(&self) -> LogBufferView<'static> {
        self.log
    }

    /// Lock-free closed check used on the hot path.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.client_closed.load(Ordering::Acquire)
    }

    #[inline]
    fn limit(&self) -> i64 {
        self.publication_limit.get()
    }

    /// `Publication.backPressureStatus`.
    #[inline]
    fn back_pressure_status(
        &self,
        position: i64,
        length: usize,
        max_possible_position: i64,
    ) -> OfferResult {
        if position + align(length + data::HEADER_LENGTH, FRAME_ALIGNMENT) as i64
            >= max_possible_position
        {
            OfferResult::MaxPositionExceeded
        } else if self.log.metadata().is_connected() {
            OfferResult::BackPressured
        } else {
            OfferResult::NotConnected
        }
    }

    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let conductor = lock(&self.conductor);
        if conductor.is_closed() {
            return;
        }
        let msg = RemoveMessage {
            client_id: conductor.client_id(),
            correlation_id: conductor.next_correlation_id(),
            registration_id: self.original_registration_id,
            flags: None,
        };
        // Fire and forget, as upstream: the driver releases the reference asynchronously.
        let _ = conductor.send(event::REMOVE_PUBLICATION, &msg);
    }
}

impl Drop for PublicationInner {
    fn drop(&mut self) {
        self.close();
    }
}

fn total_length(vectors: &[&[u8]]) -> usize {
    vectors.iter().map(|v| v.len()).sum()
}

macro_rules! common_accessors {
    () => {
        /// Channel URI of the publication.
        pub fn channel(&self) -> &str {
            &self.inner.channel
        }

        /// Stream id.
        pub fn stream_id(&self) -> i32 {
            self.inner.stream_id
        }

        /// Session id assigned by the driver.
        pub fn session_id(&self) -> i32 {
            self.inner.session_id
        }

        /// Registration id of the underlying driver publication.
        pub fn registration_id(&self) -> i64 {
            self.inner.registration_id
        }

        /// Correlation id of this client's add command.
        pub fn original_registration_id(&self) -> i64 {
            self.inner.original_registration_id
        }

        /// Channel status indicator counter id (-1 for IPC).
        pub fn channel_status_id(&self) -> i32 {
            self.inner.channel_status_id
        }

        /// Publisher limit counter id.
        pub fn publication_limit_id(&self) -> i32 {
            self.inner.publication_limit.id()
        }

        /// Current publisher limit.
        pub fn position_limit(&self) -> i64 {
            self.inner.limit()
        }

        /// Term buffer length.
        pub fn term_buffer_length(&self) -> usize {
            self.inner.log().term_length()
        }

        /// MTU of the publication.
        pub fn mtu_length(&self) -> i32 {
            self.inner.log().metadata().mtu_length()
        }

        /// Initial term id.
        pub fn initial_term_id(&self) -> i32 {
            self.inner.log().metadata().initial_term_id()
        }

        /// `true` when at least one subscriber is connected.
        pub fn is_connected(&self) -> bool {
            !self.is_closed() && self.inner.log().metadata().is_connected()
        }

        /// `true` once closed (or the client is closed).
        pub fn is_closed(&self) -> bool {
            self.inner.is_closed()
        }

        /// Closes the publication.
        pub fn close(&self) {
            self.inner.close();
        }
    };
}

/// A publication that may be shared by many threads (concurrent, Req 14.1).
pub struct Publication {
    pub(crate) inner: PublicationInner,
    appender: ConcurrentTermAppender<'static>,
}

impl Publication {
    pub(crate) fn new(inner: PublicationInner) -> Self {
        let appender = ConcurrentTermAppender::new(inner.log());
        Self { inner, appender }
    }

    common_accessors!();

    /// Max payload length of a single frame (MTU minus header).
    pub fn max_payload_length(&self) -> usize {
        self.appender.max_payload_length()
    }

    /// Max message length (fragmented).
    pub fn max_message_length(&self) -> usize {
        self.appender.max_message_length()
    }

    /// Current stream position of the tail.
    pub fn position(&self) -> Option<i64> {
        self.appender.tail().map(|t| t.position)
    }

    /// Offers a message (Req 14.2).
    #[inline]
    pub fn offer(&self, buffer: &[u8]) -> Result<OfferResult, AppendError> {
        self.offer_vectored(&[buffer], None)
    }

    /// Offers a message gathered from several buffers, with an optional reserved value
    /// supplier (Req 14.3, 14.9).
    #[inline]
    pub fn offer_vectored(
        &self,
        vectors: &[&[u8]],
        reserved_value_supplier: Option<&mut ReservedValueSupplier<'_>>,
    ) -> Result<OfferResult, AppendError> {
        if self.inner.is_closed() {
            return Ok(OfferResult::Closed);
        }
        let limit = self.inner.limit();
        let Some(tail) = self.appender.tail() else {
            return Ok(OfferResult::AdminAction);
        };
        if tail.position < limit {
            Ok(OfferResult::from_append(self.appender.append(
                tail.partition_index,
                vectors,
                reserved_value_supplier,
            )?))
        } else {
            Ok(self.inner.back_pressure_status(
                tail.position,
                total_length(vectors),
                self.appender.max_possible_position(),
            ))
        }
    }

    /// Claims space for a single-frame message of `length` bytes for zero-copy publication.
    #[inline]
    pub fn try_claim(&self, length: usize) -> Result<TryClaim<'static>, AppendError> {
        if self.inner.is_closed() {
            return Ok(TryClaim::NotClaimed(OfferResult::Closed));
        }
        let limit = self.inner.limit();
        let Some(tail) = self.appender.tail() else {
            return Ok(TryClaim::NotClaimed(OfferResult::AdminAction));
        };
        if tail.position < limit {
            Ok(match self.appender.claim(tail.partition_index, length)? {
                ClaimOutcome::Claimed(position, claim) => TryClaim::Claimed { position, claim },
                ClaimOutcome::AdminAction => TryClaim::NotClaimed(OfferResult::AdminAction),
                ClaimOutcome::MaxPositionExceeded => {
                    TryClaim::NotClaimed(OfferResult::MaxPositionExceeded)
                }
            })
        } else {
            Ok(TryClaim::NotClaimed(self.inner.back_pressure_status(
                tail.position,
                length,
                self.appender.max_possible_position(),
            )))
        }
    }
}

/// A publication with a single writer (Req 14.1); `offer` takes `&mut self`.
pub struct ExclusivePublication {
    pub(crate) inner: PublicationInner,
    appender: ExclusiveTermAppender<'static>,
}

impl ExclusivePublication {
    pub(crate) fn new(inner: PublicationInner) -> Self {
        let appender = ExclusiveTermAppender::new(inner.log());
        Self { inner, appender }
    }

    common_accessors!();

    /// Max payload length of a single frame (MTU minus header).
    pub fn max_payload_length(&self) -> usize {
        self.appender.max_payload_length()
    }

    /// Max message length (fragmented).
    pub fn max_message_length(&self) -> usize {
        self.appender.max_message_length()
    }

    /// Current stream position.
    pub fn position(&self) -> i64 {
        self.appender.position()
    }

    /// Offers a message (Req 14.2).
    #[inline]
    pub fn offer(&mut self, buffer: &[u8]) -> Result<OfferResult, AppendError> {
        if buffer.len() > self.appender.max_payload_length() {
            return self.offer_vectored(&[buffer], None);
        }
        if self.inner.is_closed() {
            return Ok(OfferResult::Closed);
        }
        let position = self.appender.position();
        if position < self.inner.limit() {
            Ok(OfferResult::from_append(
                self.appender.append_unfragmented(buffer),
            ))
        } else {
            Ok(self.inner.back_pressure_status(
                position,
                buffer.len(),
                self.appender.max_possible_position(),
            ))
        }
    }

    /// Offers a message gathered from several buffers, with an optional reserved value
    /// supplier (Req 14.3, 14.9).
    #[inline]
    pub fn offer_vectored(
        &mut self,
        vectors: &[&[u8]],
        reserved_value_supplier: Option<&mut ReservedValueSupplier<'_>>,
    ) -> Result<OfferResult, AppendError> {
        if self.inner.is_closed() {
            return Ok(OfferResult::Closed);
        }
        let limit = self.inner.limit();
        let position = self.appender.position();
        if position < limit {
            Ok(OfferResult::from_append(
                self.appender.append(vectors, reserved_value_supplier)?,
            ))
        } else {
            Ok(self.inner.back_pressure_status(
                position,
                total_length(vectors),
                self.appender.max_possible_position(),
            ))
        }
    }

    /// Claims space for a single-frame message of `length` bytes for zero-copy publication.
    #[inline]
    pub fn try_claim(&mut self, length: usize) -> Result<TryClaim<'static>, AppendError> {
        if self.inner.is_closed() {
            return Ok(TryClaim::NotClaimed(OfferResult::Closed));
        }
        let limit = self.inner.limit();
        let position = self.appender.position();
        if position < limit {
            Ok(match self.appender.claim(length)? {
                ClaimOutcome::Claimed(position, claim) => TryClaim::Claimed { position, claim },
                ClaimOutcome::AdminAction => TryClaim::NotClaimed(OfferResult::AdminAction),
                ClaimOutcome::MaxPositionExceeded => {
                    TryClaim::NotClaimed(OfferResult::MaxPositionExceeded)
                }
            })
        } else {
            Ok(TryClaim::NotClaimed(self.inner.back_pressure_status(
                position,
                length,
                self.appender.max_possible_position(),
            )))
        }
    }

    /// Offers a block of complete, already framed DATA/PAD frames (`offerBlock`), as used by
    /// archive replay. The first frame must be a DATA frame at the publication's current term
    /// id and offset with its session and stream id, and the block must not cross the term.
    pub fn offer_block(&mut self, block: &[u8]) -> Result<OfferResult, AppendError> {
        use aeron_protocol::frame::{data, frame_type, FRAME_ALIGNMENT};
        if self.inner.is_closed() {
            return Ok(OfferResult::Closed);
        }
        self.appender.rotate_if_term_full();
        let position = self.appender.position();
        if position >= self.inner.limit() {
            return Ok(self.inner.back_pressure_status(
                position,
                block.len(),
                self.appender.max_possible_position(),
            ));
        }
        if block.len() < data::HEADER_LENGTH || !block.len().is_multiple_of(FRAME_ALIGNMENT) {
            return Err(AppendError::InvalidBlock("length is not frame aligned"));
        }
        let term_offset = self.appender.term_offset();
        let term_id = self.appender.term_id();
        if term_offset + block.len() > self.appender.term_length() {
            return Err(AppendError::InvalidBlock(
                "block crosses the end of the term",
            ));
        }
        let i32_at = |o: usize| i32::from_le_bytes(block[o..o + 4].try_into().expect("4 bytes"));
        if u16::from_le_bytes([block[6], block[7]]) != frame_type::DATA {
            return Err(AppendError::InvalidBlock("first frame is not a DATA frame"));
        }
        if i32_at(data::TERM_OFFSET_FIELD_OFFSET) as usize != term_offset
            || i32_at(data::TERM_ID_FIELD_OFFSET) != term_id
        {
            return Err(AppendError::InvalidBlock(
                "first frame is not at the publication position",
            ));
        }
        if i32_at(data::SESSION_ID_FIELD_OFFSET) != self.session_id()
            || i32_at(data::STREAM_ID_FIELD_OFFSET) != self.stream_id()
        {
            return Err(AppendError::InvalidBlock(
                "first frame session or stream id differs from the publication",
            ));
        }
        Ok(OfferResult::from_append(self.appender.append_block(block)))
    }

    /// Publisher limit minus position: bytes that may be offered without back pressure.
    pub fn available_window(&self) -> i64 {
        self.inner.limit() - self.appender.position()
    }

    /// Position bits to shift of the log (log2 of the term length).
    pub fn position_bits_to_shift(&self) -> u32 {
        self.appender.term_length().trailing_zeros()
    }

    /// Appends a padding frame of `length` bytes to move the stream position forward.
    #[inline]
    pub fn append_padding(&mut self, length: usize) -> Result<OfferResult, AppendError> {
        if self.inner.is_closed() {
            return Ok(OfferResult::Closed);
        }
        let limit = self.inner.limit();
        let position = self.appender.position();
        if position < limit {
            Ok(OfferResult::from_append(
                self.appender.append_padding(length)?,
            ))
        } else {
            Ok(self.inner.back_pressure_status(
                position,
                length,
                self.appender.max_possible_position(),
            ))
        }
    }
}

impl std::fmt::Debug for Publication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publication")
            .field("registration_id", &self.inner.registration_id)
            .field("session_id", &self.inner.session_id)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ExclusivePublication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExclusivePublication")
            .field("registration_id", &self.inner.registration_id)
            .field("session_id", &self.inner.session_id)
            .finish_non_exhaustive()
    }
}
