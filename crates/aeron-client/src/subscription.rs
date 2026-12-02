//! Client-side subscription state and images.

use arc_swap::ArcSwap;
use std::cell::{Cell, UnsafeCell};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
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
    /// Copy-on-write image list: pollers load it lock-free without touching a reference
    /// count; writers (the conductor) replace it under `images_write`.
    pub(crate) images: ArcSwap<Vec<Arc<ClientImage>>>,
    /// Bumped after every change of `images` so handles can keep a cached snapshot.
    images_version: AtomicU64,
    images_write: Mutex<()>,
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
            images: ArcSwap::from_pointee(Vec::new()),
            images_version: AtomicU64::new(0),
            images_write: Mutex::new(()),
            closed: AtomicBool::new(false),
            channel_status_id: AtomicI32::new(-1),
            available_image_handler,
            unavailable_image_handler,
        }
    }

    /// Snapshot of the current images.
    pub(crate) fn images(&self) -> Arc<Vec<Arc<ClientImage>>> {
        self.images.load_full()
    }

    fn write_lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.images_write.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, images: Vec<Arc<ClientImage>>) {
        self.images.store(Arc::new(images));
        self.images_version.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn add_image(&self, image: Arc<ClientImage>) {
        let _guard = self.write_lock();
        let current = self.images.load();
        let mut images = Vec::with_capacity(current.len() + 1);
        images.extend(current.iter().cloned());
        images.push(image);
        self.publish(images);
    }

    pub(crate) fn remove_image(&self, correlation_id: i64) -> Option<Arc<ClientImage>> {
        let _guard = self.write_lock();
        let current = self.images.load();
        let index = current
            .iter()
            .position(|i| i.correlation_id() == correlation_id)?;
        let mut images: Vec<_> = current.iter().cloned().collect();
        let removed = images.remove(index);
        self.publish(images);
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
        let _guard = self.write_lock();
        let images: Vec<_> = self.images.load().iter().cloned().collect();
        self.publish(Vec::new());
        for image in &images {
            image.close();
        }
        images
    }
}

/// Images snapshot cached by a subscription handle.
struct ImageCache {
    version: u64,
    images: Arc<Vec<Arc<ClientImage>>>,
}

/// A subscription handle.
///
/// Like upstream `Subscription`, a handle is polled from one thread at a time: it is `Send`
/// but not `Sync`, which lets polling use a cached image list refreshed only when the
/// conductor changes it (no atomic reference counting on the poll path).
pub struct Subscription {
    conductor: crate::aeron::SharedConductor,
    state: Arc<SubscriptionState>,
    round_robin_index: Cell<usize>,
    cache: UnsafeCell<ImageCache>,
    polling: Cell<bool>,
}

/// Clears the re-entrancy flag when a poll ends, including by panic.
struct PollingGuard<'a>(&'a Cell<bool>);

impl Drop for PollingGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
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
        let cache = ImageCache {
            version: state.images_version.load(Ordering::Acquire),
            images: state.images.load_full(),
        };
        Self {
            conductor,
            state,
            round_robin_index: Cell::new(0),
            cache: UnsafeCell::new(cache),
            polling: Cell::new(false),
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
        if self.polling.get() {
            // Re-entrant poll from a handler: leave the cache to the outer poll.
            let images = self.state.images.load_full();
            return self.visit(&images, limit, &mut f);
        }
        let version = self.state.images_version.load(Ordering::Acquire);
        // SAFETY: the handle is not `Sync`, so only this thread touches `cache`, and the
        // `polling` flag rules out re-entrant access while the reference below is alive.
        let cache = unsafe { &mut *self.cache.get() };
        if cache.version != version {
            cache.images = self.state.images.load_full();
            cache.version = version;
        }
        self.polling.set(true);
        let _guard = PollingGuard(&self.polling);
        self.visit(&cache.images, limit, &mut f)
    }

    #[inline]
    fn visit(
        &self,
        images: &[Arc<ClientImage>],
        limit: usize,
        f: &mut impl FnMut(&ClientImage, usize) -> usize,
    ) -> usize {
        let length = images.len();
        match length {
            0 => return 0,
            1 => return f(&images[0], limit),
            _ => {}
        }
        let mut start = self.round_robin_index.get() + 1;
        if start >= length {
            start = 0;
        }
        self.round_robin_index.set(start);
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

    /// Bound local socket addresses of the subscription's transports
    /// (`Subscription.localSocketAddresses`, from the driver's type 14 counters); empty for
    /// IPC or until the channel is active.
    pub fn local_socket_addresses(&self) -> Vec<String> {
        const ACTIVE: i64 = 1;
        let status_id = self.channel_status_id();
        if status_id < 0 {
            return Vec::new();
        }
        let reader = crate::aeron::lock(&self.conductor).counters();
        if reader.counter_value(status_id).ok() != Some(ACTIVE) {
            return Vec::new();
        }
        let mut out = Vec::new();
        let _ = reader.for_each(|id, type_id, key, _| {
            if type_id == aeron_protocol::counter_types::DRIVER_LOCAL_SOCKET_ADDRESS_STATUS_TYPE_ID
                && i32::from_le_bytes(key[0..4].try_into().expect("4 bytes")) == status_id
                && reader.counter_value(id).ok() == Some(ACTIVE)
            {
                let length = i32::from_le_bytes(key[4..8].try_into().expect("4 bytes"));
                if length > 0 && (8 + length as usize) <= key.len() {
                    out.push(String::from_utf8_lossy(&key[8..8 + length as usize]).into_owned());
                }
            }
        });
        out
    }

    /// The single bound endpoint (`Subscription.resolvedEndpoint`), if exactly known.
    pub fn resolved_endpoint(&self) -> Option<String> {
        self.local_socket_addresses().into_iter().next()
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
