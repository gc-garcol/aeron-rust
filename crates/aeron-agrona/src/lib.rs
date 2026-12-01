//! Shared primitives compatible with Agrona: atomic buffer, ring and broadcast buffers,
//! counters, error log, idle strategies and agent runner.

pub mod atomic_buffer;

pub use atomic_buffer::{
    AlignedBuffer, AtomicBuffer, BufferError, BufferResult, MappedBuffer, CACHE_LINE_LENGTH,
};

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
