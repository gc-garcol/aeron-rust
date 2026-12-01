//! Steady-state `offer` and `poll` perform no heap allocation (Req 27.4).
//!
//! A counting global allocator records allocations made by the measuring thread only, so the
//! driver and client conductor threads do not affect the count.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use aeron_benches::EmbeddedDriver;
use aeron_client::{FragmentAssembler, Header, OfferResult, TryClaim};

struct CountingAllocator;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

fn record() {
    // `try_with` avoids touching TLS during thread teardown.
    let _ = TRACKING.try_with(|t| {
        if t.get() {
            let _ = ALLOCATIONS.try_with(|a| a.set(a.get() + 1));
        }
    });
}

// SAFETY: every method forwards to the system allocator unchanged; counting only touches
// const-initialised thread locals, which never allocate.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record();
        // SAFETY: forwarded with the caller's layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record();
        // SAFETY: forwarded with the caller's layout.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record();
        // SAFETY: forwarded unchanged; `ptr` was allocated by `System` via this allocator.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged; `ptr` was allocated by `System` via this allocator.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn allocations_during(f: impl FnOnce()) -> u64 {
    ALLOCATIONS.with(|a| a.set(0));
    TRACKING.with(|t| t.set(true));
    f();
    TRACKING.with(|t| t.set(false));
    ALLOCATIONS.with(|a| a.get())
}

#[test]
fn steady_state_offer_and_poll_do_not_allocate() {
    let driver = EmbeddedDriver::launch("no-alloc");
    let aeron = driver.client();
    let subscription = aeron.add_subscription("aeron:ipc", 1001).unwrap();
    let mut exclusive = aeron.add_exclusive_publication("aeron:ipc", 1001).unwrap();
    let shared = aeron.add_publication("aeron:ipc", 1001).unwrap();
    while subscription.image_count() < 2 || !exclusive.is_connected() || !shared.is_connected() {
        std::thread::yield_now();
    }

    let small = [1u8; 32];
    let large = vec![2u8; 4000]; // fragmented
    let mut received = 0u64;
    let mut assembler = FragmentAssembler::new(|_: &[u8], _: &Header<'_>| received += 1);
    let mut cycle = |n: usize| {
        for i in 0..n {
            let payload: &[u8] = if i % 10 == 0 { &large } else { &small };
            while !matches!(exclusive.offer(payload), Ok(OfferResult::Position(_))) {
                subscription.poll(|b, h| assembler.on_fragment(b, h), 64);
            }
            while !matches!(shared.offer(&small), Ok(OfferResult::Position(_))) {
                subscription.poll(|b, h| assembler.on_fragment(b, h), 64);
            }
            while !matches!(
                shared.offer_vectored(&[&small[..8], &small[8..]], None),
                Ok(OfferResult::Position(_))
            ) {
                subscription.poll(|b, h| assembler.on_fragment(b, h), 64);
            }
            if let Ok(TryClaim::Claimed { mut claim, .. }) = exclusive.try_claim(16) {
                claim.put_bytes(0, &small[..16]);
                claim.commit();
            }
            subscription.poll(|b, h| assembler.on_fragment(b, h), 64);
            subscription.controlled_poll(|_, _| aeron_client::ControlledPollAction::Continue, 8);
        }
        while subscription.poll(|b, h| assembler.on_fragment(b, h), 256) > 0 {}
    };

    // The counter sees allocations on this thread.
    assert_eq!(
        allocations_during(|| drop(std::hint::black_box(vec![0u8; 64]))),
        1
    );

    // Warm up: fragment assembler buffers grow and the image list is cached.
    cycle(20_000);
    let allocations = allocations_during(|| cycle(100_000));
    assert_eq!(allocations, 0, "steady-state offer/poll allocated");
    drop(assembler);
    assert!(received > 0);
}
