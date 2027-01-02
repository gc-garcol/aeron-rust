//! Publisher and subscribers on one machine, each with a media driver and an address of its own.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, ExclusivePublication, Subscription};
use aeron_driver::MediaDriver;
use mdc_example::{
    launch_driver, publisher, subscriber, Destinations, PublisherConfig, SubscriberConfig, IDLE,
    STREAM_ID,
};

const MESSAGE_LENGTH: usize = 1000;
/// Far more than the receiver window of 128 KiB.
const MESSAGES: i64 = 2000;

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        let name = format!("mdc-{name}-{}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Linux answers on all of 127.0.0.0/8, so these are as good as several hosts.
fn host(i: usize) -> String {
    let last = if cfg!(target_os = "linux") { i + 2 } else { 1 };
    format!("127.0.0.{last}")
}

fn dynamic(flow_control: &str) -> PublisherConfig {
    PublisherConfig {
        destinations: Destinations::Dynamic {
            control: format!("{}:{}", host(0), ports::free_port()),
        },
        flow_control: flow_control.into(),
    }
}

/// Subscriber `i`, from 1 on, to a dynamic publication.
fn subscriber_of(config: &PublisherConfig, i: usize, group_tag: Option<i64>) -> SubscriberConfig {
    let Destinations::Dynamic { control } = &config.destinations else {
        panic!("not dynamic");
    };
    SubscriberConfig {
        endpoint: format!("{}:0", host(i)),
        control: Some(control.clone()),
        group_tag,
    }
}

/// Whether the condition became true in time.
fn wait(mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(IDLE);
    }
    true
}

/// Receives the numbers 1, 2, 3... in order. Fields drop in this order.
struct Receiver {
    last: i64,
    subscription: Subscription,
    _aeron: Aeron,
    _driver: MediaDriver,
}

impl Receiver {
    fn start(dir: &TestDir, i: usize, config: &SubscriberConfig) -> Self {
        let (driver, aeron) = launch_driver(&dir.0.join(format!("subscriber-{i}"))).unwrap();
        Self {
            last: 0,
            subscription: aeron
                .add_subscription(&config.channel(), STREAM_ID)
                .unwrap(),
            _aeron: aeron,
            _driver: driver,
        }
    }

    fn poll(&mut self) -> i64 {
        let last = &mut self.last;
        self.subscription.poll(
            |message, _| {
                *last += 1;
                assert_eq!(message.first_chunk(), Some(&last.to_le_bytes()));
            },
            10,
        );
        self.last
    }
}

/// Sends number `sent + 1`, if flow control allows.
fn send(publication: &mut ExclusivePublication, sent: &mut i64) -> bool {
    let mut message = [0; MESSAGE_LENGTH];
    message[..8].copy_from_slice(&(*sent + 1).to_le_bytes());
    let success = publication.offer(&message).unwrap().is_success();
    *sent += i64::from(success);
    success
}

#[test]
fn subscribers_add_themselves_and_later_ones_get_the_rest() {
    let dir = TestDir::new("dynamic");
    // Starts when two are connected.
    let config = dynamic("min,g:/2");
    let running = AtomicBool::new(true);
    let received: [Mutex<Vec<i64>>; 3] = Default::default();
    let subscribe = |i: usize| {
        let (_driver, aeron) = launch_driver(&dir.0.join(format!("subscriber-{i}"))).unwrap();
        let config = subscriber_of(&config, i + 1, None);
        subscriber::run(&aeron, &config, &running, |number| {
            received[i].lock().unwrap().push(number);
        })
        .unwrap();
    };
    let count = |i: usize| received[i].lock().unwrap().len();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let (_driver, aeron) = launch_driver(&dir.0.join("publisher")).unwrap();
            let interval = Duration::from_millis(5);
            publisher::run(&aeron, &config, interval, &running, |_| {}).unwrap();
        });
        scope.spawn(|| subscribe(0));
        std::thread::sleep(Duration::from_millis(500));
        let received_alone = count(0);
        scope.spawn(|| subscribe(1));
        let started = wait(|| count(0) >= 50 && count(1) >= 50);
        scope.spawn(|| subscribe(2));
        let joined = wait(|| count(2) >= 50);
        // Before the checks: a panic in here would wait for the threads for ever.
        running.store(false, Ordering::Relaxed);
        assert_eq!(received_alone, 0);
        assert!(started && joined);
    });
    for (i, numbers) in received.iter().enumerate() {
        let numbers = numbers.lock().unwrap();
        let first = numbers[0];
        assert_eq!(first == 1, i < 2, "subscriber {i} starts at {first}");
        let expected: Vec<i64> = (first..first + numbers.len() as i64).collect();
        assert_eq!(*numbers, expected, "subscriber {i}");
    }
}

#[test]
fn with_min_flow_control_the_slowest_subscriber_sets_the_pace() {
    let dir = TestDir::new("min");
    let config = dynamic("min,g:/3");
    let (_driver, aeron) = launch_driver(&dir.0.join("publisher")).unwrap();
    let mut publication = publisher::add_publication(&aeron, &config).unwrap();
    let mut receivers: Vec<_> = (1..=3)
        .map(|i| Receiver::start(&dir, i, &subscriber_of(&config, i, None)))
        .collect();
    assert!(wait(|| publication.is_connected()));

    // The last one does not read, so the publisher has to stop, however fast the others are.
    let mut sent = 0;
    let mut progress = Instant::now();
    while progress.elapsed() < Duration::from_millis(500) {
        if send(&mut publication, &mut sent) {
            progress = Instant::now();
        }
        receivers[0].poll();
        receivers[1].poll();
        assert!(sent < MESSAGES, "not held back");
    }
    // Now it does.
    let all = wait(|| {
        if sent < MESSAGES {
            send(&mut publication, &mut sent);
        }
        receivers.iter_mut().map(Receiver::poll).min() == Some(MESSAGES)
    });
    assert!(all, "{sent} sent");

    // System counter 0 is "Bytes sent": a copy for each subscriber, which multicast would not
    // need, and some room for headers, heartbeats and retransmits.
    let copies = aeron.counters_reader().counter_value(0).unwrap() as f64
        / (MESSAGES * MESSAGE_LENGTH as i64) as f64;
    assert!((3.0..4.0).contains(&copies), "{copies}");
}

#[test]
fn with_tagged_flow_control_an_untagged_subscriber_holds_nobody_back() {
    let dir = TestDir::new("tagged");
    let config = dynamic("tagged,g:101/1");
    let (_driver, aeron) = launch_driver(&dir.0.join("publisher")).unwrap();
    let mut publication = publisher::add_publication(&aeron, &config).unwrap();
    // Connected, but it never reads.
    let untagged = Receiver::start(&dir, 1, &subscriber_of(&config, 1, None));
    assert!(wait(|| untagged.subscription.is_connected()));
    // It is not in the group that the publisher waits for.
    assert!(!publication.is_connected());
    let mut tagged = Receiver::start(&dir, 2, &subscriber_of(&config, 2, Some(101)));
    assert!(wait(|| publication.is_connected()));

    let mut sent = 0;
    let all = wait(|| {
        if sent < MESSAGES {
            send(&mut publication, &mut sent);
        }
        tagged.poll() == MESSAGES
    });
    assert!(all, "{sent} sent");
}

#[test]
fn the_publisher_adds_and_removes_manual_destinations() {
    let dir = TestDir::new("manual");
    let endpoints: Vec<String> = (1..=2)
        .map(|i| format!("{}:{}", host(i), ports::free_port()))
        .collect();
    let mut receivers: Vec<_> = (1..=2)
        .map(|i| {
            let config = SubscriberConfig {
                endpoint: endpoints[i - 1].clone(),
                control: None,
                group_tag: None,
            };
            Receiver::start(&dir, i, &config)
        })
        .collect();
    let (_driver, aeron) = launch_driver(&dir.0.join("publisher")).unwrap();
    let config = PublisherConfig {
        destinations: Destinations::Manual(endpoints.clone()),
        flow_control: "min,g:/2".into(),
    };
    let mut publication = publisher::add_publication(&aeron, &config).unwrap();
    assert!(wait(|| publication.is_connected()));
    let mut sent = 0;
    assert!(wait(|| send(&mut publication, &mut sent)));
    assert!(wait(|| receivers.iter_mut().all(|r| r.poll() == 1)));

    let removed = format!("aeron:udp?endpoint={}", endpoints[1]);
    aeron
        .remove_destination(publication.registration_id(), &removed)
        .unwrap();
    assert!(wait(|| send(&mut publication, &mut sent)));
    assert!(wait(|| receivers[0].poll() == 2));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(receivers[1].poll(), 1);
}
