//! Offer results of client publications against the Rust driver (Req 14.4-14.8).
//! CnC version mismatch (Req 8.4) is covered by `client_conductor::cnc_version_mismatch_is_reported`.

mod common;

use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, OfferResult, TryClaim};
use aeron_driver::DriverConductor;

const TERM_LENGTH: i64 = 64 * 1024;

struct Driver {
    runner: AgentRunner,
    dir: std::path::PathBuf,
}

impl Driver {
    fn start(name: &str) -> Self {
        let config = common::config(name, &[]);
        let dir = config.aeron_dir.clone();
        let runner = AgentRunner::start(
            DriverConductor::new(config).unwrap(),
            YieldingIdleStrategy,
            Box::new(|e| eprintln!("driver: {e}")),
        )
        .unwrap();
        Self { runner, dir }
    }

    fn connect(&self) -> Aeron {
        let mut ctx = Context::new(&self.dir);
        ctx.driver_timeout = Duration::from_millis(2000);
        ctx.keepalive_interval = Duration::from_millis(20);
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).unwrap()
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.runner.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn not_connected_without_subscribers() {
    let driver = Driver::start("offer-not-connected");
    let aeron = driver.connect();
    let shared = aeron.add_publication("aeron:ipc", 21).unwrap();
    let mut exclusive = aeron.add_exclusive_publication("aeron:ipc", 22).unwrap();

    assert!(!shared.is_connected());
    assert_eq!(shared.offer(b"m").unwrap(), OfferResult::NotConnected);
    assert_eq!(exclusive.offer(b"m").unwrap(), OfferResult::NotConnected);
    assert!(matches!(
        exclusive.try_claim(8).unwrap(),
        TryClaim::NotClaimed(OfferResult::NotConnected)
    ));
    assert_eq!(OfferResult::NotConnected.as_raw(), -1);
}

#[test]
fn back_pressured_when_subscriber_does_not_consume() {
    let driver = Driver::start("offer-back-pressured");
    let aeron = driver.connect();
    let subscription = aeron.add_subscription("aeron:ipc", 23).unwrap();
    let publication = aeron.add_publication("aeron:ipc", 23).unwrap();
    wait_for(|| subscription.image_count() == 1 && publication.position_limit() > 0);

    // 992-byte payloads frame to 1024 bytes and fill the term exactly, so no term rotation
    // happens before the IPC window (a full term by default) is exhausted.
    let message = [7u8; 992];
    let result = loop {
        match publication.offer(&message).unwrap() {
            OfferResult::Position(_) => {}
            other => break other,
        }
    };
    assert_eq!(result, OfferResult::BackPressured);
    assert_eq!(result.as_raw(), -2);
    assert_eq!(publication.position(), Some(TERM_LENGTH));
    assert_eq!(publication.position_limit(), TERM_LENGTH);

    // Consuming releases the back pressure.
    while subscription.poll(|_, _| {}, 100) > 0 {}
    wait_for(|| publication.offer(&message).unwrap().is_success());
}

#[test]
fn admin_action_on_term_rotation() {
    let driver = Driver::start("offer-admin-action");
    let aeron = driver.connect();
    let subscription = aeron.add_subscription("aeron:ipc", 24).unwrap();
    let mut publication = aeron.add_exclusive_publication("aeron:ipc", 24).unwrap();
    wait_for(|| subscription.image_count() == 1 && publication.position_limit() > 0);

    // 1000-byte messages frame to 1056 bytes, which does not divide the term length, so the
    // message crossing the term end pads the term and reports ADMIN_ACTION.
    let message = [9u8; 1000];
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "no ADMIN_ACTION seen");
        match publication.offer(&message).unwrap() {
            OfferResult::Position(p) => assert!(p <= TERM_LENGTH, "{p}"),
            OfferResult::BackPressured => {
                subscription.poll(|_, _| {}, 100);
            }
            OfferResult::AdminAction => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(publication.position(), TERM_LENGTH);
    assert_eq!(OfferResult::AdminAction.as_raw(), -3);
    // Once the subscriber catches up, the retry lands in the next term.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < deadline, "retry never succeeded");
        subscription.poll(|_, _| {}, 100);
        match publication.offer(&message).unwrap() {
            OfferResult::Position(p) => {
                assert_eq!(p, TERM_LENGTH + 1056);
                break;
            }
            OfferResult::BackPressured => std::thread::sleep(Duration::from_millis(1)),
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn closed_after_publication_or_client_close() {
    let driver = Driver::start("offer-closed");
    let mut aeron = driver.connect();
    let subscription = aeron.add_subscription("aeron:ipc", 25).unwrap();
    let mut exclusive = aeron.add_exclusive_publication("aeron:ipc", 25).unwrap();
    let shared = aeron.add_publication("aeron:ipc", 26).unwrap();
    wait_for(|| subscription.image_count() == 1 && exclusive.position_limit() > 0);
    assert!(exclusive.offer(b"open").unwrap().is_success());

    exclusive.close();
    assert!(exclusive.is_closed());
    assert_eq!(exclusive.offer(b"m").unwrap(), OfferResult::Closed);
    assert_eq!(exclusive.append_padding(8).unwrap(), OfferResult::Closed);
    assert!(matches!(
        exclusive.try_claim(8).unwrap(),
        TryClaim::NotClaimed(OfferResult::Closed)
    ));
    assert_eq!(OfferResult::Closed.as_raw(), -4);

    // Closing the client closes every publication it owns.
    aeron.close();
    assert_eq!(shared.offer(b"m").unwrap(), OfferResult::Closed);
}

#[test]
fn max_position_exceeded_at_end_of_stream() {
    let driver = Driver::start("offer-max-position");
    let aeron = driver.connect();
    // Start in the last term the 32-bit term count allows, 64 bytes before its end.
    let channel = format!(
        "aeron:ipc?init-term-id=0|term-id={}|term-offset={}|term-length={TERM_LENGTH}",
        i32::MAX,
        TERM_LENGTH - 64
    );
    let subscription = aeron.add_subscription("aeron:ipc", 27).unwrap();
    let mut publication = aeron.add_exclusive_publication(&channel, 27).unwrap();
    wait_for(|| {
        subscription.image_count() == 1 && publication.position_limit() > publication.position()
    });
    let max_position = TERM_LENGTH << 31;
    assert_eq!(publication.position(), max_position - 64);

    let result = publication.offer(&[1u8; 100]).unwrap();
    assert_eq!(result, OfferResult::MaxPositionExceeded);
    assert_eq!(result.as_raw(), -5);
    assert!(matches!(
        publication.try_claim(100).unwrap(),
        TryClaim::NotClaimed(OfferResult::MaxPositionExceeded)
    ));
}
