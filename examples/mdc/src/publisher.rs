//! Sends the numbers 1, 2, 3... to all subscribers.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use aeron_client::{Aeron, ExclusivePublication, OfferResult};

use crate::{Destinations, PublisherConfig, Result, IDLE, STREAM_ID};

/// Adds the publication, and its destinations if they are manual. One can also add and remove
/// them later.
pub fn add_publication(aeron: &Aeron, config: &PublisherConfig) -> Result<ExclusivePublication> {
    let publication = aeron.add_exclusive_publication(&config.channel(), STREAM_ID)?;
    if let Destinations::Manual(endpoints) = &config.destinations {
        for endpoint in endpoints {
            aeron.add_destination(
                publication.registration_id(),
                &format!("aeron:udp?endpoint={endpoint}"),
            )?;
        }
    }
    Ok(publication)
}

/// Sends a number every `interval` while `running`, and waits while nobody is connected.
pub fn run(
    aeron: &Aeron,
    config: &PublisherConfig,
    interval: Duration,
    running: &AtomicBool,
    mut on_sent: impl FnMut(i64),
) -> Result<()> {
    let mut publication = add_publication(aeron, config)?;
    println!("publisher: {}", config.channel());
    let mut next = 1i64;
    let mut due = Instant::now();
    let mut waiting = false;
    while running.load(Ordering::Relaxed) {
        if Instant::now() < due {
            std::thread::sleep(IDLE);
            continue;
        }
        match publication.offer(&next.to_le_bytes())? {
            OfferResult::Position(_) => {
                on_sent(next);
                next += 1;
                due = Instant::now() + interval;
                waiting = false;
            }
            // The same number is tried again. For `BackPressured`, flow control holds it back.
            result => {
                if result == OfferResult::NotConnected && !waiting {
                    println!("publisher: waiting for subscribers");
                    waiting = true;
                }
                std::thread::sleep(IDLE);
            }
        }
    }
    Ok(())
}
