//! Multi-destination subscriptions (`control-mode=manual` with receive destinations) and
//! local socket address counters: one image fed by one destination, then another, as archive
//! live merge needs.

mod common;

use std::cell::RefCell;
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, ExclusivePublication, FragmentAssembler, Header, OfferResult};
use aeron_driver::DriverConductor;

const STREAM: i32 = 1101;
const SESSION: i32 = 4242;

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn offer(publication: &mut ExclusivePublication, message: &[u8]) {
    wait_for(|| {
        matches!(
            publication.offer(message).unwrap(),
            OfferResult::Position(_)
        )
    });
}

#[test]
fn image_continues_across_receive_destinations() {
    let config = common::config("mds", &[]);
    let dir = config.aeron_dir.clone();
    let mut runner = AgentRunner::start(
        DriverConductor::new(config).unwrap(),
        YieldingIdleStrategy,
        Box::new(|e| eprintln!("driver: {e}")),
    )
    .unwrap();
    let mut ctx = Context::new(&dir);
    ctx.idle_sleep = Duration::from_millis(1);
    let aeron = Aeron::connect(ctx).unwrap();

    let subscription = aeron
        .add_subscription("aeron:udp?control-mode=manual", STREAM)
        .unwrap();
    assert!(subscription.local_socket_addresses().is_empty());

    // Destination A on a wildcard port, resolved through the local socket address counter.
    aeron
        .add_receive_destination(&subscription, "aeron:udp?endpoint=127.0.0.1:0")
        .unwrap();
    wait_for(|| subscription.resolved_endpoint().is_some());
    let a = subscription.resolved_endpoint().unwrap();
    assert!(a.starts_with("127.0.0.1:") && !a.ends_with(":0"), "{a}");

    // A destination on a non-MDS subscription is refused.
    let plain = aeron
        .add_subscription("aeron:udp?endpoint=127.0.0.1:0", STREAM + 1)
        .unwrap();
    assert!(aeron
        .add_receive_destination(&plain, "aeron:udp?endpoint=127.0.0.1:0")
        .is_err());

    let received = RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| received.borrow_mut().push(b.to_vec()));
    let mut poll_until = |count: usize| {
        wait_for(|| {
            subscription.poll(|b, h| assembler.on_fragment(b, h), 10);
            received.borrow().len() >= count
        })
    };

    let mut first = aeron
        .add_exclusive_publication(
            &format!("aeron:udp?endpoint={a}|session-id={SESSION}|init-term-id=7|term-id=7|term-offset=0|term-length=64k"),
            STREAM,
        )
        .unwrap();
    wait_for(|| first.is_connected());
    for i in 0..10u8 {
        offer(&mut first, &[i; 100]);
    }
    poll_until(10);
    let position = first.position();
    let image_correlation_id = subscription.images()[0].correlation_id();

    // Switch: add destination B and continue the same stream there, then drop A.
    aeron
        .add_receive_destination(&subscription, "aeron:udp?endpoint=127.0.0.1:0")
        .unwrap();
    wait_for(|| subscription.local_socket_addresses().len() == 2);
    let b = subscription
        .local_socket_addresses()
        .into_iter()
        .find(|x| *x != a)
        .unwrap();
    let term_offset = position & (64 * 1024 - 1);
    let term_id = 7 + (position >> 16) as i32;
    let mut second = aeron
        .add_exclusive_publication(
            &format!("aeron:udp?endpoint={b}|session-id={SESSION}|init-term-id=7|term-id={term_id}|term-offset={term_offset}|term-length=64k"),
            STREAM,
        )
        .unwrap();
    wait_for(|| second.is_connected());
    aeron
        .remove_receive_destination(&subscription, "aeron:udp?endpoint=127.0.0.1:0")
        .unwrap();
    drop(first);
    for i in 10..20u8 {
        offer(&mut second, &[i; 100]);
    }
    poll_until(20);
    drop(assembler);

    let received = received.into_inner();
    assert_eq!(
        received,
        (0..20u8).map(|i| vec![i; 100]).collect::<Vec<_>>()
    );
    let images = subscription.images();
    assert_eq!(images.len(), 1, "one image across both destinations");
    assert_eq!(images[0].correlation_id(), image_correlation_id);

    drop(second);
    drop(subscription);
    drop(plain);
    drop(aeron);
    runner.close();
    let _ = std::fs::remove_dir_all(&dir);
}
