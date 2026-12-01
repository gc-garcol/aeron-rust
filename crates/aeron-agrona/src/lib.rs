//! Shared primitives compatible with Agrona: atomic buffer, ring and broadcast buffers,
//! counters, error log, idle strategies and agent runner.

pub mod agent;
pub mod atomic_buffer;
pub mod broadcast;
pub mod clock;
pub mod counters;
pub mod error_log;
pub mod idle_strategy;
pub mod ring_buffer;

pub use agent::{Agent, AgentError, AgentInvoker, AgentResult, AgentRunner, ErrorHandler};
pub use idle_strategy::{
    BackoffIdleStrategy, BusySpinIdleStrategy, IdleStrategy, NoOpIdleStrategy,
    SleepingIdleStrategy, YieldingIdleStrategy,
};

pub use atomic_buffer::{
    AlignedBuffer, AtomicBuffer, BufferError, BufferResult, MappedBuffer, CACHE_LINE_LENGTH,
};
pub use broadcast::{
    BroadcastError, BroadcastReceiver, BroadcastTransmitter, CopyBroadcastReceiver,
};
pub use clock::{CachedClock, EpochClock, NanoClock, SystemEpochClock, SystemNanoClock};
pub use counters::{AtomicCounter, CountersError, CountersManager, CountersReader};
pub use error_log::{DistinctErrorLog, ErrorLogReader, ErrorObservation};
pub use ring_buffer::{ManyToOneRingBuffer, OneToOneRingBuffer, RingBuffer, RingBufferError};

/// Action returned by controlled handlers (Agrona `ControlledMessageHandler.Action`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlledAction {
    /// Abort the current read; the message is not consumed and will be redelivered.
    Abort,
    /// Stop after the current message; it is consumed.
    Break,
    /// Consume the current message and commit progress so far.
    Commit,
    /// Continue processing.
    Continue,
}

/// Rounds `value` up to the next multiple of `alignment` (which must be a power of two).
#[inline]
pub const fn align(value: usize, alignment: usize) -> usize {
    (value + (alignment - 1)) & !(alignment - 1)
}

/// Returns `true` when `value` is a positive power of two.
#[inline]
pub const fn is_power_of_two(value: i64) -> bool {
    value > 0 && (value & (value - 1)) == 0
}
