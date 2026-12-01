//! Network fault simulation: loss, reordering and duplication of sent datagrams through a
//! test send filter; subscriptions must receive every message in order (Req 13.6, 28.3).

mod common;

use std::cell::RefCell;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, OfferResult};
use aeron_driver::config::prop;
use aeron_driver::sender::SendFilter;
use aeron_driver::DriverConductor;

/// Seeded loss / duplication / reordering of datagrams.
#[derive(Debug)]
struct FaultyNetwork {
    state: Mutex<u64>,
    loss: f64,
    duplicate: f64,
    reorder: f64,
    held: Mutex<Option<(Vec<u8>, SocketAddr)>>,
    dropped: AtomicU64,
    duplicated: AtomicU64,
    reordered: AtomicU64,
}

impl FaultyNetwork {
    fn new(seed: u64, loss: f64, duplicate: f64, reorder: f64) -> Self {
        Self {
            state: Mutex::new(seed | 1),
            loss,
            duplicate,
            reorder,
            held: Mutex::new(None),
            dropped: AtomicU64::new(0),
            duplicated: AtomicU64::new(0),
            reordered: AtomicU64::new(0),
        }
    }

    fn random(&self) -> f64 {
        let mut s = self.state.lock().unwrap();
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        (*s >> 11) as f64 / (1u64 << 53) as f64
    }
}

impl SendFilter for FaultyNetwork {
    fn on_send(&self, buffer: &[u8], to: SocketAddr, send: &mut dyn FnMut(&[u8], SocketAddr)) {
        let r = self.random();
        if r < self.loss {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let mut held = self.held.lock().unwrap();
        if r < self.loss + self.reorder && held.is_none() {
            // Hold this datagram back and release it after the next one.
            *held = Some((buffer.to_vec(), to));
            self.reordered.fetch_add(1, Ordering::Relaxed);
            return;
        }
        send(buffer, to);
        if r < self.loss + self.reorder + self.duplicate {
            send(buffer, to);
            self.duplicated.fetch_add(1, Ordering::Relaxed);
        }
        if let Some((b, a)) = held.take() {
            send(&b, a);
        }
    }
}

fn message(i: usize) -> Vec<u8> {
    let len = [8, 64, 500, 1400, 3000][i % 5];
    (0..len).map(|j| (i * 7 + j) as u8).collect()
}

fn run(name: &str, network: Arc<FaultyNetwork>, channel_extra: &str, count: usize) {
    let config = common::config(name, &[(prop::NAK_UNICAST_DELAY, "1ms")]);
    let dir = config.aeron_dir.clone();
    let mut conductor = DriverConductor::new(config).unwrap();
    conductor.set_send_filter(network.clone());
    let mut runner = AgentRunner::start(
        conductor,
        YieldingIdleStrategy,
        Box::new(|e| eprintln!("driver: {e}")),
    )
    .unwrap();
    let mut ctx = Context::new(&dir);
    ctx.idle_sleep = Duration::from_millis(1);
    ctx.driver_timeout = Duration::from_secs(5);
    let aeron = Aeron::connect(ctx).unwrap();
    let port = UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let channel = format!("aeron:udp?endpoint=127.0.0.1:{port}|term-length=64k{channel_extra}");
    let subscription = aeron.add_subscription(&channel, 77).unwrap();
    let mut publication = aeron.add_exclusive_publication(&channel, 77).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while subscription.image_count() == 0 || !publication.is_connected() {
        assert!(Instant::now() < deadline, "not connected");
        std::thread::sleep(Duration::from_millis(1));
    }

    let received = RefCell::new(Vec::with_capacity(count));
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| received.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut next = 0;
    while received.borrow().len() < count {
        assert!(
            Instant::now() < deadline,
            "received {} of {count}",
            received.borrow().len()
        );
        if next < count {
            match publication.offer(&message(next)).unwrap() {
                OfferResult::Position(_) => next += 1,
                OfferResult::BackPressured
                | OfferResult::AdminAction
                | OfferResult::NotConnected => {}
                other => panic!("{other:?}"),
            }
        }
        subscription.poll(|b, h| assembler.on_fragment(b, h), 64);
    }
    drop(assembler);
    for (i, m) in received.into_inner().iter().enumerate() {
        assert_eq!(m, &message(i), "message {i}");
    }
    assert!(network.dropped.load(Ordering::Relaxed) > 0);
    assert!(network.duplicated.load(Ordering::Relaxed) > 0);
    assert!(network.reordered.load(Ordering::Relaxed) > 0);
    drop((subscription, publication, aeron));
    runner.close();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn five_percent_loss_with_reordering_and_duplication_delivers_everything_in_order() {
    run(
        "fault-5pct",
        Arc::new(FaultyNetwork::new(0x5eed, 0.05, 0.05, 0.05)),
        "",
        20_000,
    );
}

#[test]
fn heavy_loss_still_delivers_in_order() {
    run(
        "fault-20pct",
        Arc::new(FaultyNetwork::new(0xbeef, 0.20, 0.02, 0.10)),
        "",
        3_000,
    );
}
