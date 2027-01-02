//! Receives the numbers that are sent from the time it is connected.

use std::sync::atomic::{AtomicBool, Ordering};

use aeron_client::Aeron;

use crate::{Result, SubscriberConfig, IDLE, STREAM_ID};

/// Passes on each number, while `running`.
pub fn run(
    aeron: &Aeron,
    config: &SubscriberConfig,
    running: &AtomicBool,
    mut on_number: impl FnMut(i64),
) -> Result<()> {
    let channel = config.channel();
    let subscription = aeron.add_subscription(&channel, STREAM_ID)?;
    println!("subscriber: {channel}");
    while running.load(Ordering::Relaxed) {
        let polled = subscription.poll(
            |message, _| {
                if let Some(bytes) = message.first_chunk() {
                    on_number(i64::from_le_bytes(*bytes));
                }
            },
            10,
        );
        if polled == 0 {
            std::thread::sleep(IDLE);
        }
    }
    Ok(())
}
