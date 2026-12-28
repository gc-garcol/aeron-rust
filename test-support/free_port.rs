//! Ports for tests, included with `#[path]` by the test files that need them.

use std::net::UdpSocket;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// A free localhost UDP port below the ephemeral range (32768 and up on Linux). A port the OS
/// picks for a socket bound to port 0 can be handed out again, to an egress or replication
/// socket of the same test, before the test binds it; these cannot.
pub fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    const FIRST: u32 = 21_000;
    const COUNT: u32 = 11_000;
    if NEXT.load(Ordering::Relaxed) == 0 {
        // Test processes run side by side: each starts somewhere else.
        let seed = std::process::id().wrapping_mul(7919)
            ^ SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0);
        let _ = NEXT.compare_exchange(0, 1 + seed % COUNT, Ordering::Relaxed, Ordering::Relaxed);
    }
    loop {
        let port = (FIRST + NEXT.fetch_add(1, Ordering::Relaxed) % COUNT) as u16;
        if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}
