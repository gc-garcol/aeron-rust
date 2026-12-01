//! UDP publications and subscriptions end to end through the Rust driver
//! (Req 10.1-10.4, 10.6, 13.5).

mod common;

use std::cell::RefCell;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, OfferResult, Subscription};
use aeron_driver::config::prop;
use aeron_driver::wire;
use aeron_driver::DriverConductor;
use aeron_protocol::frame::{rttm, setup, Frame, FrameCodec};

struct Driver {
    runner: AgentRunner,
    dir: std::path::PathBuf,
}

impl Driver {
    fn start(name: &str, extra: &[(&str, &str)]) -> Self {
        let config = common::config(name, extra);
        let dir = config.aeron_dir.clone();
        let runner = AgentRunner::start(
            DriverConductor::new(config).unwrap(),
            YieldingIdleStrategy,
            Box::new(|e| eprintln!("driver: {e}")),
        )
        .unwrap();
        Self { runner, dir }
    }

    fn ctx(&self) -> Context {
        let mut ctx = Context::new(&self.dir);
        ctx.driver_timeout = Duration::from_millis(5000);
        ctx.keepalive_interval = Duration::from_millis(20);
        ctx.idle_sleep = Duration::from_millis(1);
        ctx
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.runner.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn message(i: usize) -> Vec<u8> {
    // Sizes cycle through empty, small, MTU-sized and fragmented messages.
    let len = [0, 7, 100, 1376, 1377, 3000, 5000][i % 7];
    (0..len).map(|j| (i + j) as u8).collect()
}

/// Publishes `count` messages and checks they arrive complete and in order.
fn round_trip(
    publish: &mut dyn FnMut(&[u8]) -> OfferResult,
    subscription: &Subscription,
    count: usize,
) {
    let received = RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| received.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut next = 0;
    while received.borrow().len() < count {
        assert!(
            Instant::now() < deadline,
            "received {} of {count}",
            received.borrow().len()
        );
        if next < count {
            match publish(&message(next)) {
                OfferResult::Position(_) => next += 1,
                OfferResult::BackPressured
                | OfferResult::AdminAction
                | OfferResult::NotConnected => {}
                other => panic!("{other:?}"),
            }
        }
        if subscription.poll(|b, h| assembler.on_fragment(b, h), 64) == 0 && next == count {
            std::thread::yield_now();
        }
    }
    drop(assembler);
    let received = received.into_inner();
    for (i, m) in received.iter().enumerate() {
        assert_eq!(m, &message(i), "message {i}");
    }
}

#[test]
fn unicast_round_trip_and_end_of_stream() {
    let driver = Driver::start("udp-unicast", &[]);
    let unavailable = Arc::new(AtomicUsize::new(0));
    let mut ctx = driver.ctx();
    let u = unavailable.clone();
    ctx.unavailable_image_handler = Some(Arc::new(move |_| {
        u.fetch_add(1, Ordering::SeqCst);
    }));
    let aeron = Aeron::connect(ctx).unwrap();
    let channel = format!(
        "aeron:udp?endpoint=127.0.0.1:{}|term-length=64k",
        free_port()
    );
    let subscription = aeron.add_subscription(&channel, 1001).unwrap();
    assert_ne!(subscription.channel_status_id(), -1);
    let mut publication = aeron.add_exclusive_publication(&channel, 1001).unwrap();
    wait_for(|| subscription.image_count() == 1 && publication.is_connected());
    let image = subscription.images()[0].clone();
    assert_eq!(image.session_id(), publication.session_id());
    assert!(
        image.source_identity().starts_with("127.0.0.1:"),
        "{}",
        image.source_identity()
    );

    let mut publish = |m: &[u8]| publication.offer(m).unwrap();
    // A few terms worth of data exercises rotation and buffer cleaning.
    round_trip(&mut publish, &subscription, 2_000);

    // Closing the publication sends end of stream; the image goes away once consumed.
    publication.close();
    let deadline = Instant::now() + Duration::from_secs(10);
    while unavailable.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "image not unavailable");
        subscription.poll(|_, _| {}, 64);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(image.is_end_of_stream());
}

#[test]
fn multicast_round_trip_on_loopback() {
    let driver = Driver::start("udp-multicast", &[]);
    let aeron = Aeron::connect(driver.ctx()).unwrap();
    let channel = format!(
        "aeron:udp?endpoint=239.255.91.1:{}|interface=127.0.0.1|ttl=0|term-length=64k",
        free_port()
    );
    let subscription = aeron.add_subscription(&channel, 2002).unwrap();
    let mut publication = aeron.add_exclusive_publication(&channel, 2002).unwrap();
    wait_for(|| subscription.image_count() == 1 && publication.is_connected());
    round_trip(&mut |m| publication.offer(m).unwrap(), &subscription, 500);
}

#[test]
fn dynamic_mdc_round_trip_to_two_subscriptions() {
    let driver = Driver::start("udp-mdc", &[]);
    let aeron = Aeron::connect(driver.ctx()).unwrap();
    let control = format!("127.0.0.1:{}", free_port());
    let pub_channel = format!("aeron:udp?control={control}|control-mode=dynamic|term-length=64k");
    let mut publication = aeron.add_exclusive_publication(&pub_channel, 3003).unwrap();
    let subs: Vec<Subscription> = (0..2)
        .map(|_| {
            let channel = format!(
                "aeron:udp?endpoint=127.0.0.1:{}|control={control}",
                free_port()
            );
            aeron.add_subscription(&channel, 3003).unwrap()
        })
        .collect();
    wait_for(|| subs.iter().all(|s| s.image_count() == 1) && publication.is_connected());
    for i in 0..50u8 {
        while !publication.offer(&[i; 64]).unwrap().is_success() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    for sub in &subs {
        let mut got = Vec::new();
        wait_for(|| {
            sub.poll(|b, _| got.push(b[0]), 64);
            got.len() == 50
        });
        assert_eq!(got, (0..50u8).collect::<Vec<_>>());
    }
}

#[test]
fn image_liveness_timeout_and_rttm_reply() {
    let driver = Driver::start("udp-liveness", &[(prop::IMAGE_LIVENESS_TIMEOUT, "300ms")]);
    let unavailable = Arc::new(AtomicUsize::new(0));
    let mut ctx = driver.ctx();
    let u = unavailable.clone();
    ctx.unavailable_image_handler = Some(Arc::new(move |_| {
        u.fetch_add(1, Ordering::SeqCst);
    }));
    let aeron = Aeron::connect(ctx).unwrap();
    let endpoint: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    let subscription = aeron
        .add_subscription(&format!("aeron:udp?endpoint={endpoint}"), 4004)
        .unwrap();

    // A raw sender: SETUP creates the image (Req 10.2), then it goes silent.
    let raw = UdpSocket::bind("127.0.0.1:0").unwrap();
    raw.set_read_timeout(Some(Duration::from_millis(20)))
        .unwrap();
    let mut s = [0u8; setup::HEADER_LENGTH];
    wire::write_setup(&mut s, 0, 77, 4004, 5, 5, 64 * 1024, 1408, 0);
    let deadline = Instant::now() + Duration::from_secs(5);
    while subscription.image_count() == 0 {
        assert!(Instant::now() < deadline, "no image");
        raw.send_to(&s, endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }

    // The receiver answers RTT measurement requests (Req 13.5) and sends status messages.
    let mut r = [0u8; rttm::HEADER_LENGTH];
    wire::write_rttm(&mut r, rttm::REPLY_FLAG, 77, 4004, 4242, 0, 0);
    raw.send_to(&r, endpoint).unwrap();
    let mut saw_reply = false;
    let mut saw_sm = false;
    let mut buf = [0u8; 2048];
    let deadline = Instant::now() + Duration::from_secs(2);
    while !(saw_reply && saw_sm) && Instant::now() < deadline {
        if let Ok((n, _)) = raw.recv_from(&mut buf) {
            match FrameCodec::decode(&buf[..n]).unwrap().0 {
                Frame::Rttm(m) => {
                    assert_eq!(m.echo_timestamp, 4242);
                    saw_reply = true;
                }
                Frame::StatusMessage(m) => {
                    assert_eq!(
                        (m.session_id, m.stream_id, m.consumption_term_id),
                        (77, 4004, 5)
                    );
                    saw_sm = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_reply && saw_sm);

    // No more packets: the image times out and becomes unavailable (Req 10.6).
    wait_for(|| unavailable.load(Ordering::SeqCst) == 1);
    assert_eq!(subscription.image_count(), 0);
}

#[test]
fn cubic_congestion_control_round_trip_and_invalid_cc() {
    let driver = Driver::start("udp-cubic", &[]);
    let aeron = Aeron::connect(driver.ctx()).unwrap();
    let port = free_port();
    let sub_channel = format!("aeron:udp?endpoint=127.0.0.1:{port}|cc=cubic");
    let pub_channel = format!("aeron:udp?endpoint=127.0.0.1:{port}|term-length=64k");
    let subscription = aeron.add_subscription(&sub_channel, 5005).unwrap();
    let mut publication = aeron.add_exclusive_publication(&pub_channel, 5005).unwrap();
    wait_for(|| subscription.image_count() == 1 && publication.is_connected());
    round_trip(&mut |m| publication.offer(m).unwrap(), &subscription, 300);
    assert!(matches!(
        aeron.add_subscription("aeron:udp?endpoint=127.0.0.1:1|cc=bbr", 1),
        Err(aeron_client::AeronError::Registration { .. })
    ));
}
