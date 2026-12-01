//! [`AtomicBuffer`]: ordered, little-endian access to a heap or memory-mapped region (Req 2).
//!
//! The buffer is a non-owning *view* (`ptr` + `len`) over memory that may be shared between
//! threads or processes, exactly like Agrona's `UnsafeBuffer`. Copies of the view alias the
//! same memory; concurrent access is coordinated by the higher-level protocols built on top
//! (ring buffers, log buffers, counters) through the volatile / ordered / atomic operations.
//!
//! Owned backing storage is provided by [`AlignedBuffer`] (heap) and [`MappedBuffer`] (mmap).

use std::alloc::{self, Layout};
use std::fs::{File, OpenOptions};
use std::io;
use std::marker::PhantomData;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};

use memmap2::MmapMut;

/// Alignment used for heap-backed buffers (one cache line, also suitable for all atomics).
pub const CACHE_LINE_LENGTH: usize = 64;

/// Errors returned by [`AtomicBuffer`] accessors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BufferError {
    /// The access `[index, index + length)` does not fit within the buffer capacity (Req 2.3).
    #[error("index={index} length={length} out of bounds for capacity={capacity}")]
    OutOfBounds {
        index: usize,
        length: usize,
        capacity: usize,
    },
    /// An atomic access was requested at an address not aligned to the type size (Req 2.4).
    #[error("index={index} is not aligned to {alignment} bytes")]
    Misaligned { index: usize, alignment: usize },
}

/// Result alias for buffer accessors.
pub type BufferResult<T> = Result<T, BufferError>;

/// A view over a contiguous memory region supporting plain, volatile (acquire), ordered
/// (release), compare-and-set and get-and-add access. All multi-byte values are stored
/// little-endian regardless of host byte order (Req 2.2).
#[derive(Clone, Copy)]
pub struct AtomicBuffer<'a> {
    ptr: *mut u8,
    len: usize,
    _marker: PhantomData<&'a [u8]>,
}

// SAFETY: `AtomicBuffer` is a view over shared memory designed for concurrent use; all
// cross-thread coordination happens through atomic operations on the underlying memory,
// mirroring Agrona's `UnsafeBuffer`. The view itself holds no thread-affine state.
unsafe impl Send for AtomicBuffer<'_> {}
// SAFETY: see the `Send` impl above; shared references only expose the same operations.
unsafe impl Sync for AtomicBuffer<'_> {}

impl std::fmt::Debug for AtomicBuffer<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AtomicBuffer")
            .field("addr", &self.ptr)
            .field("capacity", &self.len)
            .finish()
    }
}

macro_rules! plain_accessors {
    ($get:ident, $put:ident, $ty:ty) => {
        #[doc = concat!("Plain little-endian read of a `", stringify!($ty), "` at `index`.")]
        #[inline]
        pub fn $get(&self, index: usize) -> BufferResult<$ty> {
            const N: usize = std::mem::size_of::<$ty>();
            self.bounds_check(index, N)?;
            // SAFETY: `bounds_check` (when enabled) guarantees `[index, index + N)` lies within
            // the region the view was constructed over, which is valid for reads for 'a.
            // `read_unaligned` imposes no alignment requirement.
            let bytes = unsafe { ptr::read_unaligned(self.ptr.add(index) as *const [u8; N]) };
            Ok(<$ty>::from_le_bytes(bytes))
        }

        #[doc = concat!("Plain little-endian write of a `", stringify!($ty), "` at `index`.")]
        #[inline]
        pub fn $put(&self, index: usize, value: $ty) -> BufferResult<()> {
            const N: usize = std::mem::size_of::<$ty>();
            self.bounds_check(index, N)?;
            // SAFETY: `bounds_check` (when enabled) guarantees `[index, index + N)` lies within
            // the region, which is valid for writes for 'a. `write_unaligned` needs no alignment.
            unsafe {
                ptr::write_unaligned(self.ptr.add(index) as *mut [u8; N], value.to_le_bytes())
            };
            Ok(())
        }
    };
}

impl<'a> AtomicBuffer<'a> {
    /// Wraps a mutable byte slice. The slice stays borrowed for the lifetime of the view.
    pub fn wrap(slice: &'a mut [u8]) -> Self {
        Self {
            ptr: slice.as_mut_ptr(),
            len: slice.len(),
            _marker: PhantomData,
        }
    }

    /// Wraps a raw memory region.
    ///
    /// # Safety
    ///
    /// `ptr` must be valid for reads and writes of `len` bytes for the whole lifetime `'a`,
    /// and the memory must not be deallocated or unmapped while any copy of the view exists.
    pub unsafe fn from_raw_parts(ptr: *mut u8, len: usize) -> Self {
        Self {
            ptr,
            len,
            _marker: PhantomData,
        }
    }

    /// Capacity of the buffer in bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.len
    }

    /// Base address of the region.
    #[inline]
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Returns a view over the sub-region `[offset, offset + length)`.
    pub fn view(&self, offset: usize, length: usize) -> BufferResult<AtomicBuffer<'a>> {
        self.checked_range(offset, length)?;
        Ok(AtomicBuffer {
            // SAFETY: `checked_range` (always enforced here) guarantees the sub-region lies
            // within this view, so the offset pointer stays inside the same allocation.
            ptr: unsafe { self.ptr.add(offset) },
            len: length,
            _marker: PhantomData,
        })
    }

    /// Always-on range check (used where a check must never be compiled out).
    #[inline]
    fn checked_range(&self, index: usize, length: usize) -> BufferResult<()> {
        match index.checked_add(length) {
            Some(end) if end <= self.len => Ok(()),
            _ => Err(BufferError::OutOfBounds {
                index,
                length,
                capacity: self.len,
            }),
        }
    }

    /// Feature-gated bounds check (Req 2.3).
    #[inline(always)]
    pub fn bounds_check(&self, index: usize, length: usize) -> BufferResult<()> {
        if cfg!(feature = "bounds-check") {
            self.checked_range(index, length)
        } else {
            Ok(())
        }
    }

    #[inline(always)]
    fn atomic_check(&self, index: usize, alignment: usize) -> BufferResult<()> {
        self.bounds_check(index, alignment)?;
        if !(self.ptr as usize)
            .wrapping_add(index)
            .is_multiple_of(alignment)
        {
            return Err(BufferError::Misaligned { index, alignment });
        }
        Ok(())
    }

    #[inline(always)]
    fn atomic_i32(&self, index: usize) -> BufferResult<&'a AtomicI32> {
        self.atomic_check(index, std::mem::size_of::<i32>())?;
        // SAFETY: the address is in bounds and 4-byte aligned (checked above); `AtomicI32`
        // has the same size and alignment as `i32`, and the region is valid for 'a.
        Ok(unsafe { &*(self.ptr.add(index) as *const AtomicI32) })
    }

    #[inline(always)]
    fn atomic_i64(&self, index: usize) -> BufferResult<&'a AtomicI64> {
        self.atomic_check(index, std::mem::size_of::<i64>())?;
        // SAFETY: the address is in bounds and 8-byte aligned (checked above); `AtomicI64`
        // has the same size and alignment as `i64` on all supported targets, and the region
        // is valid for 'a.
        Ok(unsafe { &*(self.ptr.add(index) as *const AtomicI64) })
    }

    plain_accessors!(get_u8, put_u8, u8);
    plain_accessors!(get_i8, put_i8, i8);
    plain_accessors!(get_u16, put_u16, u16);
    plain_accessors!(get_i16, put_i16, i16);
    plain_accessors!(get_u32, put_u32, u32);
    plain_accessors!(get_i32, put_i32, i32);
    plain_accessors!(get_u64, put_u64, u64);
    plain_accessors!(get_i64, put_i64, i64);
    plain_accessors!(get_f32, put_f32, f32);
    plain_accessors!(get_f64, put_f64, f64);

    // ---- i32 ordered / atomic operations ----

    /// Volatile (acquire) read of an `i32`.
    #[inline]
    pub fn get_i32_volatile(&self, index: usize) -> BufferResult<i32> {
        Ok(i32::from_le(
            self.atomic_i32(index)?.load(Ordering::Acquire),
        ))
    }

    /// Volatile (sequentially consistent) write of an `i32`.
    #[inline]
    pub fn put_i32_volatile(&self, index: usize, value: i32) -> BufferResult<()> {
        self.atomic_i32(index)?
            .store(value.to_le(), Ordering::SeqCst);
        Ok(())
    }

    /// Ordered (release) write of an `i32`.
    #[inline]
    pub fn put_i32_ordered(&self, index: usize, value: i32) -> BufferResult<()> {
        self.atomic_i32(index)?
            .store(value.to_le(), Ordering::Release);
        Ok(())
    }

    /// Atomic compare-and-set of an `i32`; returns `true` when the value was swapped.
    #[inline]
    pub fn compare_and_set_i32(
        &self,
        index: usize,
        expected: i32,
        update: i32,
    ) -> BufferResult<bool> {
        Ok(self
            .atomic_i32(index)?
            .compare_exchange(
                expected.to_le(),
                update.to_le(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok())
    }

    /// Atomic get-and-add of an `i32`; returns the previous value.
    #[inline]
    pub fn get_and_add_i32(&self, index: usize, delta: i32) -> BufferResult<i32> {
        let atomic = self.atomic_i32(index)?;
        if cfg!(target_endian = "little") {
            Ok(atomic.fetch_add(delta, Ordering::SeqCst))
        } else {
            // Big-endian hosts store little-endian bytes, so add via a CAS loop
            // (explicit loop rather than `fetch_update`, deprecated in newer toolchains).
            let mut raw = atomic.load(Ordering::SeqCst);
            loop {
                let next = i32::from_le(raw).wrapping_add(delta).to_le();
                match atomic.compare_exchange_weak(raw, next, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(prev) => return Ok(i32::from_le(prev)),
                    Err(witness) => raw = witness,
                }
            }
        }
    }

    // ---- i64 ordered / atomic operations ----

    /// Volatile (acquire) read of an `i64`.
    #[inline]
    pub fn get_i64_volatile(&self, index: usize) -> BufferResult<i64> {
        Ok(i64::from_le(
            self.atomic_i64(index)?.load(Ordering::Acquire),
        ))
    }

    /// Volatile (sequentially consistent) write of an `i64`.
    #[inline]
    pub fn put_i64_volatile(&self, index: usize, value: i64) -> BufferResult<()> {
        self.atomic_i64(index)?
            .store(value.to_le(), Ordering::SeqCst);
        Ok(())
    }

    /// Ordered (release) write of an `i64`.
    #[inline]
    pub fn put_i64_ordered(&self, index: usize, value: i64) -> BufferResult<()> {
        self.atomic_i64(index)?
            .store(value.to_le(), Ordering::Release);
        Ok(())
    }

    /// Atomic compare-and-set of an `i64`; returns `true` when the value was swapped.
    #[inline]
    pub fn compare_and_set_i64(
        &self,
        index: usize,
        expected: i64,
        update: i64,
    ) -> BufferResult<bool> {
        Ok(self
            .atomic_i64(index)?
            .compare_exchange(
                expected.to_le(),
                update.to_le(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok())
    }

    /// Atomic compare-and-exchange of an `i64`: `Ok(previous)` when swapped, otherwise
    /// `Err(witness)` with the value actually found.
    #[inline]
    pub fn compare_and_exchange_i64(
        &self,
        index: usize,
        expected: i64,
        update: i64,
    ) -> BufferResult<Result<i64, i64>> {
        Ok(self
            .atomic_i64(index)?
            .compare_exchange(
                expected.to_le(),
                update.to_le(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .map(i64::from_le)
            .map_err(i64::from_le))
    }

    /// Atomic get-and-add of an `i64`; returns the previous value.
    #[inline]
    pub fn get_and_add_i64(&self, index: usize, delta: i64) -> BufferResult<i64> {
        let atomic = self.atomic_i64(index)?;
        if cfg!(target_endian = "little") {
            Ok(atomic.fetch_add(delta, Ordering::SeqCst))
        } else {
            // See `get_and_add_i32`.
            let mut raw = atomic.load(Ordering::SeqCst);
            loop {
                let next = i64::from_le(raw).wrapping_add(delta).to_le();
                match atomic.compare_exchange_weak(raw, next, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(prev) => return Ok(i64::from_le(prev)),
                    Err(witness) => raw = witness,
                }
            }
        }
    }

    /// Atomic add-ordered: single-writer increment published with release semantics.
    #[inline]
    pub fn add_i64_ordered(&self, index: usize, delta: i64) -> BufferResult<()> {
        let value = self.get_i64(index)?;
        self.put_i64_ordered(index, value.wrapping_add(delta))
    }

    // ---- bulk byte operations ----

    /// Copies `dst.len()` bytes starting at `index` into `dst`.
    #[inline]
    pub fn get_bytes(&self, index: usize, dst: &mut [u8]) -> BufferResult<()> {
        self.bounds_check(index, dst.len())?;
        // SAFETY: the source range is within the region (bounds check) and `dst` is a distinct
        // exclusive slice, so the ranges cannot overlap.
        unsafe { ptr::copy_nonoverlapping(self.ptr.add(index), dst.as_mut_ptr(), dst.len()) };
        Ok(())
    }

    /// Copies `src` into the buffer starting at `index`.
    #[inline]
    pub fn put_bytes(&self, index: usize, src: &[u8]) -> BufferResult<()> {
        self.bounds_check(index, src.len())?;
        // SAFETY: the destination range is within the region (bounds check). `src` may alias
        // the region if the caller obtained it via `slice`, so use the overlap-safe `copy`.
        unsafe { ptr::copy(src.as_ptr(), self.ptr.add(index), src.len()) };
        Ok(())
    }

    /// Copies `length` bytes from `src` at `src_index` into this buffer at `index`.
    #[inline]
    pub fn put_buffer(
        &self,
        index: usize,
        src: &AtomicBuffer<'_>,
        src_index: usize,
        length: usize,
    ) -> BufferResult<()> {
        self.bounds_check(index, length)?;
        src.bounds_check(src_index, length)?;
        // SAFETY: both ranges are within their respective regions (bounds checks); `copy`
        // tolerates overlap when both views alias the same memory.
        unsafe { ptr::copy(src.ptr.add(src_index), self.ptr.add(index), length) };
        Ok(())
    }

    /// Sets `length` bytes starting at `index` to `value`.
    #[inline]
    pub fn set_memory(&self, index: usize, length: usize, value: u8) -> BufferResult<()> {
        self.bounds_check(index, length)?;
        // SAFETY: the range is within the region (bounds check) and valid for writes.
        unsafe { ptr::write_bytes(self.ptr.add(index), value, length) };
        Ok(())
    }

    /// Borrows `[index, index + length)` as a byte slice (zero-copy).
    ///
    /// # Safety
    ///
    /// No other thread or process may write to the range while the returned slice is alive.
    /// Protocols guarantee this for published log-buffer frames, which writers do not touch
    /// again until the term is recycled.
    #[inline]
    pub unsafe fn slice(&self, index: usize, length: usize) -> BufferResult<&'a [u8]> {
        self.checked_range(index, length)?;
        // SAFETY: the range is in bounds (always checked here); absence of concurrent writes
        // is the caller's obligation per this function's contract.
        Ok(unsafe { std::slice::from_raw_parts(self.ptr.add(index), length) })
    }

    /// Borrows `[index, index + length)` as a mutable byte slice (zero-copy).
    ///
    /// # Safety
    ///
    /// The caller must have exclusive access to the range while the returned slice is alive
    /// (no concurrent readers or writers, and no other live slice over the range).
    #[allow(clippy::mut_from_ref)]
    #[inline]
    pub unsafe fn slice_mut(&self, index: usize, length: usize) -> BufferResult<&'a mut [u8]> {
        self.checked_range(index, length)?;
        // SAFETY: the range is in bounds (always checked here); exclusivity is the caller's
        // obligation per this function's contract.
        Ok(unsafe { std::slice::from_raw_parts_mut(self.ptr.add(index), length) })
    }
}

/// Heap-allocated, zero-initialized, cache-line aligned backing storage.
pub struct AlignedBuffer {
    ptr: *mut u8,
    len: usize,
    layout: Layout,
}

// SAFETY: `AlignedBuffer` exclusively owns its allocation; access is only through views
// whose concurrency model is documented on `AtomicBuffer`.
unsafe impl Send for AlignedBuffer {}
// SAFETY: shared references only hand out `AtomicBuffer` views, which are `Sync`.
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    /// Allocates `len` zeroed bytes aligned to [`CACHE_LINE_LENGTH`].
    pub fn new(len: usize) -> Self {
        Self::with_alignment(len, CACHE_LINE_LENGTH)
    }

    /// Allocates `len` zeroed bytes with the given power-of-two alignment.
    pub fn with_alignment(len: usize, alignment: usize) -> Self {
        let layout = Layout::from_size_align(len.max(1), alignment).expect("invalid buffer layout");
        // SAFETY: `layout` has a non-zero size (`len.max(1)`).
        let ptr = unsafe { alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            alloc::handle_alloc_error(layout);
        }
        Self { ptr, len, layout }
    }

    /// Capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.len
    }

    /// Returns an [`AtomicBuffer`] view over the whole allocation.
    pub fn buffer(&self) -> AtomicBuffer<'_> {
        // SAFETY: the allocation is valid for `len` bytes and outlives the returned view
        // because the view borrows `self`.
        unsafe { AtomicBuffer::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        // SAFETY: `ptr` was allocated in `with_alignment` with exactly `self.layout`.
        unsafe { alloc::dealloc(self.ptr, self.layout) };
    }
}

impl std::fmt::Debug for AlignedBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedBuffer")
            .field("capacity", &self.len)
            .finish()
    }
}

/// Memory-mapped file backing storage (shared mapping, visible to other processes).
#[derive(Debug)]
pub struct MappedBuffer {
    map: MmapMut,
    ptr: *mut u8,
}

// SAFETY: `MappedBuffer` owns the mapping; `ptr` is the mapping's base address and is only
// handed out through `AtomicBuffer` views, whose concurrency model is documented there.
unsafe impl Send for MappedBuffer {}
// SAFETY: shared references only hand out `AtomicBuffer` views, which are `Sync`.
unsafe impl Sync for MappedBuffer {}

impl MappedBuffer {
    /// Creates (or truncates) `path`, sizes it to `len` bytes of zeros and maps it.
    pub fn create(path: impl AsRef<Path>, len: usize) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.set_len(len as u64)?;
        Self::map_file(&file)
    }

    /// Maps an existing file read-write in its entirety.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Self::map_file(&file)
    }

    fn map_file(file: &File) -> io::Result<Self> {
        // SAFETY: the mapping is shared by design (Aeron shares CnC and log buffer files across
        // processes); all access goes through `AtomicBuffer`, whose operations tolerate
        // concurrent modification of the underlying memory. Truncation of the file by another
        // process while mapped is outside the supported contract, as in upstream Aeron.
        let mut map = unsafe { MmapMut::map_mut(file)? };
        let ptr = map.as_mut_ptr();
        Ok(Self { map, ptr })
    }

    /// Capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.map.len()
    }

    /// Returns an [`AtomicBuffer`] view over the whole mapping.
    pub fn buffer(&self) -> AtomicBuffer<'_> {
        // SAFETY: `ptr` is the base of a read-write mapping of `len` bytes obtained via
        // `as_mut_ptr`, and the mapping stays alive while `self` is borrowed by the view.
        unsafe { AtomicBuffer::from_raw_parts(self.ptr, self.map.len()) }
    }

    /// Flushes outstanding modifications to the file.
    pub fn flush(&self) -> io::Result<()> {
        self.map.flush()
    }

    /// Returns a view not tied to the borrow of `self`, for storing alongside an owner
    /// (typically an `Arc<MappedBuffer>`) in long-lived agent state.
    ///
    /// # Safety
    ///
    /// The caller must keep this `MappedBuffer` alive (e.g. hold an `Arc` clone) for as long
    /// as the returned view, or anything derived from it, is used; the mapping is unmapped
    /// when the `MappedBuffer` is dropped.
    pub unsafe fn detached_buffer(&self) -> AtomicBuffer<'static> {
        // SAFETY: the mapping is valid for `len` bytes until `self` is dropped, which the
        // caller guarantees outlives every use of the returned view.
        unsafe { AtomicBuffer::from_raw_parts(self.ptr, self.map.len()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heap_buffer_basic_ops() {
        let backing = AlignedBuffer::new(64);
        let buf = backing.buffer();
        buf.put_i64(8, -42).unwrap();
        assert_eq!(buf.get_i64(8).unwrap(), -42);
        buf.put_i64_ordered(16, 7).unwrap();
        assert_eq!(buf.get_i64_volatile(16).unwrap(), 7);
        assert!(buf.compare_and_set_i64(16, 7, 9).unwrap());
        assert!(!buf.compare_and_set_i64(16, 7, 11).unwrap());
        assert_eq!(buf.get_and_add_i64(16, 1).unwrap(), 9);
        assert_eq!(buf.get_i64(16).unwrap(), 10);
        assert_eq!(buf.get_and_add_i32(24, 5).unwrap(), 0);
        assert_eq!(buf.get_i32_volatile(24).unwrap(), 5);
        let sub = buf.view(8, 16).unwrap();
        assert_eq!(sub.get_i64(0).unwrap(), -42);
    }

    #[test]
    fn mapped_buffer_persists_to_file() {
        let path =
            std::env::temp_dir().join(format!("aeron-agrona-mmap-{}.dat", std::process::id()));
        {
            let mapped = MappedBuffer::create(&path, 4096).unwrap();
            mapped
                .buffer()
                .put_i64_ordered(128, 0x0102_0304_0506_0708)
                .unwrap();
            mapped.flush().unwrap();
        }
        let reopened = MappedBuffer::open(&path).unwrap();
        assert_eq!(reopened.capacity(), 4096);
        assert_eq!(
            reopened.buffer().get_i64_volatile(128).unwrap(),
            0x0102_0304_0506_0708
        );
        drop(reopened);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[128..136], &[8, 7, 6, 5, 4, 3, 2, 1]);
        std::fs::remove_file(&path).unwrap();
    }
}
