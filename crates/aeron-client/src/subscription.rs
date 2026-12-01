//! Client-side subscription state and images.

use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use aeron_agrona::AtomicCounter;
use aeron_protocol::cnc::CncFile;
use aeron_protocol::logbuffer::LogBuffers;

use crate::header::{ControlledPollAction, Header};
use crate::image::Image;

/// An image owned by the client: the reader plus the mappings it reads from.
pub struct ClientImage {
    image: Image<'static, AtomicCounter<'static>>,
    // Mappings behind the 'static views in `image`; declared after it so they drop last.
    _log_buffers: Arc<LogBuffers>,
    _cnc: Arc<CncFile>,
}

impl std::fmt::Debug for ClientImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientImage")
            .field("session_id", &self.image.session_id())
            .field("correlation_id", &self.image.correlation_id())
            .field("position", &self.image.position())
            .finish()
    }
}

impl ClientImage {
    /// Wraps an image together with the mappings that keep its views valid.
    ///
    /// # Safety
    ///
    /// `image` must only reference memory owned by `log_buffers` and `cnc`.
    pub(crate) unsafe fn new(
        image: Image<'static, AtomicCounter<'static>>,
        log_buffers: Arc<LogBuffers>,
        cnc: Arc<CncFile>,
    ) -> Self {
        Self {
            image,
            _log_buffers: log_buffers,
            _cnc: cnc,
        }
    }
}

impl Deref for ClientImage {
    type Target = Image<'static, AtomicCounter<'static>>;

    fn deref(&self) -> &Self::Target {
        &self.image
    }
}

/// Handler invoked when an image becomes available or unavailable.
pub type ImageHandler = Arc<dyn Fn(&ClientImage) + Send + Sync>;

/// State shared between a subscription handle and the client conductor.
pub(crate) struct SubscriptionState {
    pub(crate) registration_id: i64,
    pub(crate) stream_id: i32,
    pub(crate) channel: String,
    /// Copy-on-write image list: readers clone the `Arc` (no allocation) and poll lock-free.
    pub(crate) images: Mutex<Arc<Vec<Arc<ClientImage>>>>,
    pub(crate) closed: AtomicBool,
    pub(crate) channel_status_id: AtomicI32,
    pub(crate) available_image_handler: Option<ImageHandler>,
    pub(crate) unavailable_image_handler: Option<ImageHandler>,
}

impl SubscriptionState {
    pub(crate) fn new(
        registration_id: i64,
        stream_id: i32,
        channel: String,
        available_image_handler: Option<ImageHandler>,
        unavailable_image_handler: Option<ImageHandler>,
    ) -> Self {
        Self {
            registration_id,
            stream_id,
            channel,
            images: Mutex::new(Arc::new(Vec::new())),
            closed: AtomicBool::new(false),
            channel_status_id: AtomicI32::new(-1),
            available_image_handler,
            unavailable_image_handler,
        }
    }

    /// Snapshot of the current images.
    pub(crate) fn images(&self) -> Arc<Vec<Arc<ClientImage>>> {
        Arc::clone(&self.images.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn add_image(&self, image: Arc<ClientImage>) {
        let mut guard = self.images.lock().unwrap_or_else(|e| e.into_inner());
        let mut images = Vec::with_capacity(guard.len() + 1);
        images.extend(guard.iter().cloned());
        images.push(image);
        *guard = Arc::new(images);
    }

    pub(crate) fn remove_image(&self, correlation_id: i64) -> Option<Arc<ClientImage>> {
        let mut guard = self.images.lock().unwrap_or_else(|e| e.into_inner());
        let index = guard
            .iter()
            .position(|i| i.correlation_id() == correlation_id)?;
        let mut images: Vec<_> = guard.iter().cloned().collect();
        let removed = images.remove(index);
        *guard = Arc::new(images);
        Some(removed)
    }

    pub(crate) fn has_image(&self, correlation_id: i64) -> bool {
        self.images()
            .iter()
            .any(|i| i.correlation_id() == correlation_id)
    }

    /// Closes the subscription and all its images, returning them.
    pub(crate) fn close_all(&self) -> Vec<Arc<ClientImage>> {
        self.closed.store(true, Ordering::Release);
        let mut guard = self.images.lock().unwrap_or_else(|e| e.into_inner());
        let images: Vec<_> = guard.iter().cloned().collect();
        *guard = Arc::new(Vec::new());
        for image in &images {
            image.close();
        }
        images
    }
}

/// A subscription handle. Poll methods are added in task 7.3.
pub struct Subscription {
    conductor: crate::aeron::SharedConductor,
    state: Arc<SubscriptionState>,
    round_robin_index: AtomicUsize,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("registration_id", &self.state.registration_id)
            .field("stream_id", &self.state.stream_id)
            .finish_non_exhaustive()
    }
}

impl Subscription {
    pub(crate) fn new(
        conductor: crate::aeron::SharedConductor,
        state: Arc<SubscriptionState>,
    ) -> Self {
        Self {
            conductor,
            state,
            round_robin_index: AtomicUsize::new(0),
        }
    }

    /// Visits images starting at a rotating index (fairness across publishers, as upstream),
    /// stopping once `limit` units of work are done.
    #[inline]
    fn for_each_image(
        &self,
        limit: usize,
        mut f: impl FnMut(&ClientImage, usize) -> usize,
    ) -> usize {
        let images = self.state.images();
        let length = images.len();
        if length == 0 {
            return 0;
        }
        let mut start = self.round_robin_index.fetch_add(1, Ordering::Relaxed) + 1;
        if start >= length {
            start = 0;
            self.round_robin_index.store(0, Ordering::Relaxed);
        }
        let mut work = 0;
        for i in (start..length).chain(0..start) {
            if work >= limit {
                break;
            }
            work += f(&images[i], limit - work);
        }
        work
    }

    /// Polls up to `fragment_limit` fragments across all images (Req 15.1). Payloads are
    /// zero-copy slices into the term buffers; no heap allocation on the steady-state path.
    #[inline]
    pub fn poll<F>(&self, mut handler: F, fragment_limit: usize) -> usize
    where
        F: FnMut(&[u8], &Header<'_>),
    {
        self.for_each_image(fragment_limit, |image, remaining| {
            image.poll(&mut handler, remaining)
        })
    }

    /// Controlled poll across all images (Req 15.3).
    #[inline]
    pub fn controlled_poll<F>(&self, mut handler: F, fragment_limit: usize) -> usize
    where
        F: FnMut(&[u8], &Header<'_>) -> ControlledPollAction,
    {
        self.for_each_image(fragment_limit, |image, remaining| {
            image.controlled_poll(&mut handler, remaining)
        })
    }

    /// Block poll across all images: `handler(block, session_id, term_id)`, up to
    /// `block_length_limit` bytes per image. Returns total bytes consumed (Req 15.4).
    pub fn block_poll<F>(&self, mut handler: F, block_length_limit: usize) -> usize
    where
        F: FnMut(&[u8], i32, i32),
    {
        self.state
            .images()
            .iter()
            .map(|image| image.block_poll(&mut handler, block_length_limit))
            .sum()
    }

    /// Raw block poll across all images: `handler(file_offset, block, session_id, term_id)`.
    pub fn raw_poll<F>(&self, mut handler: F, block_length_limit: usize) -> usize
    where
        F: FnMut(u64, &[u8], i32, i32),
    {
        self.state
            .images()
            .iter()
            .map(|image| image.raw_poll(&mut handler, block_length_limit))
            .sum()
    }

    /// Registration id.
    pub fn registration_id(&self) -> i64 {
        self.state.registration_id
    }

    /// Stream id.
    pub fn stream_id(&self) -> i32 {
        self.state.stream_id
    }

    /// Channel URI.
    pub fn channel(&self) -> &str {
        &self.state.channel
    }

    /// Channel status indicator counter id (-1 for IPC).
    pub fn channel_status_id(&self) -> i32 {
        self.state.channel_status_id.load(Ordering::Acquire)
    }

    /// Snapshot of the connected images.
    pub fn images(&self) -> Arc<Vec<Arc<ClientImage>>> {
        self.state.images()
    }

    /// Number of connected images.
    pub fn image_count(&self) -> usize {
        self.state.images().len()
    }

    /// Image for a session id, if connected.
    pub fn image_by_session_id(&self, session_id: i32) -> Option<Arc<ClientImage>> {
        self.state
            .images()
            .iter()
            .find(|i| i.session_id() == session_id)
            .cloned()
    }

    /// `true` when at least one image is connected.
    pub fn is_connected(&self) -> bool {
        self.state.images().iter().any(|i| !i.is_closed())
    }

    /// `true` once closed.
    pub fn is_closed(&self) -> bool {
        self.state.closed.load(Ordering::Acquire)
    }

    /// Closes the subscription and its images, and tells the driver.
    pub fn close(&self) {
        if self.state.closed.load(Ordering::Acquire) {
            return;
        }
        let mut conductor = crate::aeron::lock(&self.conductor);
        conductor.unregister_subscription(self.state.registration_id);
        self.state.close_all();
        if conductor.is_closed() {
            return;
        }
        let msg = aeron_protocol::command::RemoveMessage {
            client_id: conductor.client_id(),
            correlation_id: conductor.next_correlation_id(),
            registration_id: self.state.registration_id,
            flags: None,
        };
        let _ = conductor.send(aeron_protocol::command::event::REMOVE_SUBSCRIPTION, &msg);
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.close();
    }
}
