//! Client-side publication handles (`io.aeron.Publication`). Offer paths are added in task 7.2.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use aeron_agrona::AtomicCounter;
use aeron_protocol::cnc::CncFile;
use aeron_protocol::command::{event, RemoveMessage};
use aeron_protocol::logbuffer::{LogBufferView, LogBuffers};

use crate::aeron::{lock, SharedConductor};

/// State shared by both publication flavours.
pub(crate) struct PublicationInner {
    conductor: SharedConductor,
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

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire) || lock(&self.conductor).is_closed()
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

/// A publication that may be shared by many threads and clients (concurrent).
pub struct Publication {
    pub(crate) inner: PublicationInner,
}

impl Publication {
    pub(crate) fn new(inner: PublicationInner) -> Self {
        Self { inner }
    }

    common_accessors!();
}

/// A publication with a single writer.
pub struct ExclusivePublication {
    pub(crate) inner: PublicationInner,
}

impl ExclusivePublication {
    pub(crate) fn new(inner: PublicationInner) -> Self {
        Self { inner }
    }

    common_accessors!();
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
