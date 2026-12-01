//! Clocks (Agrona `EpochClock` / `NanoClock` equivalents).

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Wall-clock time in milliseconds since the Unix epoch.
pub trait EpochClock {
    /// Current time in milliseconds since the epoch.
    fn time(&self) -> i64;
}

/// Monotonic time in nanoseconds from an arbitrary origin.
pub trait NanoClock {
    /// Current monotonic time in nanoseconds.
    fn nano_time(&self) -> i64;
}

/// [`EpochClock`] backed by the system clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemEpochClock;

impl EpochClock for SystemEpochClock {
    fn time(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// [`NanoClock`] backed by [`Instant`], measured from the first use in the process.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemNanoClock;

impl NanoClock for SystemNanoClock {
    fn nano_time(&self) -> i64 {
        static ORIGIN: OnceLock<Instant> = OnceLock::new();
        ORIGIN.get_or_init(Instant::now).elapsed().as_nanos() as i64
    }
}

/// Clock whose time is set explicitly; usable as both epoch and nano clock (tests, agents
/// that cache time per duty cycle).
#[derive(Debug, Default)]
pub struct CachedClock {
    time: AtomicI64,
}

impl CachedClock {
    /// Creates a clock at time 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the time.
    pub fn update(&self, time: i64) {
        self.time.store(time, Ordering::Release);
    }

    /// Advances the time by `delta`.
    pub fn advance(&self, delta: i64) {
        self.time.fetch_add(delta, Ordering::AcqRel);
    }

    /// Current cached time.
    pub fn get(&self) -> i64 {
        self.time.load(Ordering::Acquire)
    }
}

impl EpochClock for CachedClock {
    fn time(&self) -> i64 {
        self.get()
    }
}

impl NanoClock for CachedClock {
    fn nano_time(&self) -> i64 {
        self.get()
    }
}

impl<T: EpochClock + ?Sized> EpochClock for &T {
    fn time(&self) -> i64 {
        (**self).time()
    }
}

impl<T: EpochClock + ?Sized> EpochClock for Arc<T> {
    fn time(&self) -> i64 {
        (**self).time()
    }
}

impl<T: NanoClock + ?Sized> NanoClock for &T {
    fn nano_time(&self) -> i64 {
        (**self).nano_time()
    }
}

impl<T: NanoClock + ?Sized> NanoClock for Arc<T> {
    fn nano_time(&self) -> i64 {
        (**self).nano_time()
    }
}
