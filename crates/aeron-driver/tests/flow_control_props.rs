//! Unicast flow control sender limit invariant (Req 12.6).

use std::net::SocketAddr;

use aeron_driver::flow_control::{FlowControl, UnicastFlowControl};
use aeron_driver::wire::{write_status_message, StatusMessageView, SM_WITH_GROUP_TAG_LENGTH};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Event {
    StatusMessage {
        term_count: i32,
        term_offset: i32,
        window: i32,
    },
    Idle,
}

fn event() -> impl Strategy<Value = Event> {
    prop_oneof![
        4 => (0..1024i32, 0..(64 * 1024 / 32), 0..(1 << 20)).prop_map(|(term_count, o, window)| {
            Event::StatusMessage {
                term_count,
                term_offset: o * 32,
                window,
            }
        }),
        1 => Just(Event::Idle),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: aeron-rust-port, Property 11: For all sequences of Status Messages, the sender
    // limit computed by unicast Flow_Control is non-decreasing over time.
    #[test]
    fn unicast_sender_limit_is_monotonic(
        initial_term_id in any::<i32>(),
        start in 0i64..(1 << 30),
        events in prop::collection::vec(event(), 1..200),
    ) {
        let bits = 16u32; // 64 KiB terms
        let mut fc = UnicastFlowControl;
        let src: SocketAddr = "127.0.0.1:40123".parse().unwrap();
        let mut limit = start;
        for (now, e) in events.iter().enumerate() {
            let next = match e {
                Event::StatusMessage { term_count, term_offset, window } => {
                    let mut b = [0u8; SM_WITH_GROUP_TAG_LENGTH];
                    let n = write_status_message(
                        &mut b,
                        0,
                        1,
                        2,
                        initial_term_id.wrapping_add(*term_count),
                        *term_offset,
                        *window,
                        7,
                        None,
                    );
                    fc.on_status_message(
                        &StatusMessageView(&b[..n]),
                        src,
                        limit,
                        initial_term_id,
                        bits,
                        now as i64,
                    )
                }
                Event::Idle => fc.on_idle(now as i64, limit, limit, false),
            };
            prop_assert!(next >= limit, "limit decreased from {} to {}", limit, next);
            limit = next;
        }
    }
}
