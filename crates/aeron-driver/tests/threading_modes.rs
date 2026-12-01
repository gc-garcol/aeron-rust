//! Media driver threading modes (Req 9.1).

mod common;

use std::net::UdpSocket;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context, ExclusivePublication, Subscription};
use aeron_driver::config::prop;
use aeron_driver::{MediaDriver, ThreadingMode};

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn launch(name: &str, mode: &str) -> MediaDriver {
    let config = common::config(name, &[(prop::THREADING_MODE, mode)]);
    MediaDriver::launch(config).unwrap()
}

/// Sends `count` messages and receives them in order, invoking `service` while waiting.
fn exchange(
    publication: &mut ExclusivePublication,
    subscription: &Subscription,
    count: u32,
    service: &dyn Fn(),
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut sent = 0u32;
    let mut received = Vec::new();
    while received.len() < count as usize {
        assert!(Instant::now() < deadline, "received {}", received.len());
        service();
        if sent < count && publication.offer(&sent.to_le_bytes()).unwrap().is_success() {
            sent += 1;
        }
        subscription.poll(
            |b, _| received.push(u32::from_le_bytes(b.try_into().unwrap())),
            32,
        );
    }
    assert_eq!(received, (0..count).collect::<Vec<_>>());
}

fn wait(cond: &mut dyn FnMut() -> bool, service: &dyn Fn()) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        service();
        std::thread::sleep(Duration::from_micros(200));
    }
}

fn check_ipc_and_udp(aeron: &Aeron, service: &dyn Fn()) {
    let udp = format!(
        "aeron:udp?endpoint=127.0.0.1:{}|term-length=64k",
        free_port()
    );
    for channel in ["aeron:ipc?term-length=64k", udp.as_str()] {
        let subscription = aeron.add_subscription(channel, 9).unwrap();
        let mut publication = aeron.add_exclusive_publication(channel, 9).unwrap();
        wait(
            &mut || subscription.image_count() == 1 && publication.is_connected(),
            service,
        );
        exchange(&mut publication, &subscription, 1_000, service);
    }
}

fn threaded(mode: &str, expected_threads: &[&str]) {
    let driver = launch(&format!("mode-{mode}"), mode);
    assert_eq!(driver.thread_names(), expected_threads);
    let mut ctx = Context::new(driver.aeron_dir());
    ctx.idle_sleep = Duration::from_millis(1);
    let aeron = Aeron::connect(ctx).unwrap();
    check_ipc_and_udp(&aeron, &|| {});
    let dir = driver.aeron_dir().to_path_buf();
    drop(aeron);
    drop(driver);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn dedicated_runs_three_threads() {
    threaded("DEDICATED", &["sender", "receiver", "driver-conductor"]);
}

#[test]
fn shared_network_runs_two_threads() {
    threaded("SHARED_NETWORK", &["[sender,receiver]", "driver-conductor"]);
}

#[test]
fn shared_runs_one_thread() {
    threaded("SHARED", &["driver-conductor"]);
}

#[test]
fn invoker_runs_inline_on_the_caller_thread() {
    let driver = launch("mode-invoker", "INVOKER");
    assert_eq!(driver.threading_mode(), ThreadingMode::Invoker);
    assert!(driver.thread_names().is_empty());
    let invoker = Arc::clone(driver.invoker().unwrap());
    let mut ctx = Context::new(driver.aeron_dir());
    ctx.use_conductor_agent_invoker = true;
    ctx.driver_agent_invoker = Some(Arc::new(move || {
        invoker.lock().unwrap().invoke().max(0) as usize
    }));
    let aeron = Aeron::connect(ctx).unwrap();
    let service = || {
        driver.invoke();
        aeron.conductor_invoke();
    };
    check_ipc_and_udp(&aeron, &service);
    let dir = driver.aeron_dir().to_path_buf();
    drop(aeron);
    drop(driver);
    let _ = std::fs::remove_dir_all(dir);
}
