//! Phase 1 interop scenarios against upstream Aeron 1.53.0 (Req 4.7, 5.9, 8.8, 10.7, 13.6).
//!
//! Run with `cargo test -p aeron-interop --test phase1 -- --ignored --test-threads=1`.
//! Process logs are written to `target/interop-logs/<scenario>/`.

use std::cell::{Cell, RefCell};
use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context, FragmentAssembler, Header, OfferResult, Subscription};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_interop::payload;
use aeron_interop::process::scratch_dir;
use aeron_interop::{upstream, JavaMain, UpstreamProcess};

const TIMEOUT: Duration = Duration::from_secs(300);
const DRIVER_TO_DRIVER_MESSAGES: i64 = 1_000_000;
const CLIENT_MESSAGES: i64 = 100_000;
const LOSS_MESSAGES: i64 = 100_000;
const MESSAGE_LENGTH: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Upstream {
    Java,
    C,
}

impl Upstream {
    fn name(self) -> &'static str {
        match self {
            Upstream::Java => "java",
            Upstream::C => "c",
        }
    }

    fn driver(self, scenario: &str, dir: &Path, extra: &[(&str, String)]) -> UpstreamProcess {
        let name = format!("{}-driver", self.name());
        match self {
            Upstream::Java => UpstreamProcess::java_driver(scenario, &name, dir, extra),
            Upstream::C => UpstreamProcess::c_driver(scenario, &name, dir, extra),
        }
        .unwrap_or_else(|e| panic!("{name} failed to start: {e}"))
    }
}

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn unicast_channel() -> String {
    format!(
        "aeron:udp?endpoint=127.0.0.1:{}|term-length=4m",
        free_port()
    )
}

fn multicast_channel(group: u8) -> String {
    format!(
        "aeron:udp?endpoint=239.255.93.{group}:{}|interface=127.0.0.1|ttl=0|term-length=4m",
        free_port()
    )
}

/// An in-process Rust media driver.
fn rust_driver(scenario: &str, extra: &[(&str, &str)]) -> (MediaDriver, PathBuf) {
    let dir = scratch_dir(scenario, "rust");
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().unwrap())
        .set(prop::THREADING_MODE, "DEDICATED")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
        .set(prop::SENDER_IDLE_STRATEGY, "yield")
        .set(prop::RECEIVER_IDLE_STRATEGY, "yield")
        .set(prop::CONDUCTOR_IDLE_STRATEGY, "sleep-ms");
    for (k, v) in extra {
        props.set(*k, *v);
    }
    let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    (driver, dir)
}

fn rust_client(dir: &Path) -> Aeron {
    let mut ctx = Context::new(dir);
    ctx.idle_sleep = Duration::from_millis(1);
    ctx.driver_timeout = Duration::from_secs(10);
    Aeron::connect(ctx).unwrap()
}

/// Publishes `count` payload messages from a Rust exclusive publication.
fn rust_publish(aeron: &Aeron, channel: &str, stream_id: i32, count: i64) {
    let mut publication = aeron.add_exclusive_publication(channel, stream_id).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !publication.is_connected() {
        assert!(
            Instant::now() < deadline,
            "Rust publication not connected: {channel}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let deadline = Instant::now() + TIMEOUT;
    for i in 0..count {
        let message = payload::message(i, MESSAGE_LENGTH);
        loop {
            match publication.offer(&message).unwrap() {
                OfferResult::Position(_) => break,
                OfferResult::BackPressured | OfferResult::AdminAction => std::hint::spin_loop(),
                other => panic!("offer {i} failed: {other:?}"),
            }
            assert!(Instant::now() < deadline, "publishing timed out at {i}");
        }
    }
    // Leave time for the driver to send the tail before the publication closes.
    std::thread::sleep(Duration::from_millis(500));
}

/// Receives and verifies `count` payload messages on a Rust subscription.
fn rust_receive(subscription: &Subscription, count: i64) {
    let next = Cell::new(0i64);
    let failure = RefCell::new(None::<String>);
    let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
        if failure.borrow().is_none() {
            match payload::check(next.get(), b) {
                Ok(()) => next.set(next.get() + 1),
                Err(e) => *failure.borrow_mut() = Some(e),
            }
        }
    });
    let deadline = Instant::now() + TIMEOUT;
    while next.get() < count && failure.borrow().is_none() && Instant::now() < deadline {
        if subscription.poll(|b, h| assembler.on_fragment(b, h), 256) == 0 {
            std::hint::spin_loop();
        }
    }
    drop(assembler);
    if let Some(f) = failure.into_inner() {
        panic!("Rust subscriber: {f}");
    }
    assert_eq!(
        next.get(),
        count,
        "Rust subscriber received too few messages"
    );
}

fn wait_for_image(subscription: &Subscription) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while subscription.image_count() == 0 {
        assert!(Instant::now() < deadline, "no image");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn java_subscriber(
    scenario: &str,
    driver_dir: &Path,
    channel: &str,
    count: i64,
) -> UpstreamProcess {
    let process = UpstreamProcess::java(
        scenario,
        "java-subscriber",
        &JavaMain::helper("InteropSubscriber.java"),
        &[("aeron.dir", driver_dir.display().to_string())],
        &[
            channel.to_string(),
            "1001".into(),
            count.to_string(),
            TIMEOUT.as_secs().to_string(),
        ],
    )
    .unwrap();
    wait_for_line(&process, "READY");
    process
}

fn java_publisher(scenario: &str, driver_dir: &Path, channel: &str, count: i64) -> UpstreamProcess {
    UpstreamProcess::java(
        scenario,
        "java-publisher",
        &JavaMain::helper("InteropPublisher.java"),
        &[("aeron.dir", driver_dir.display().to_string())],
        &[
            channel.to_string(),
            "1001".into(),
            count.to_string(),
            MESSAGE_LENGTH.to_string(),
        ],
    )
    .unwrap()
}

fn wait_for_line(process: &UpstreamProcess, line: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !process.log().lines().any(|l| l.starts_with(line)) {
        assert!(
            Instant::now() < deadline,
            "{} did not print {line}:\n{}",
            process.name(),
            process.log()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

// ---------------------------------------------------------------------------------------------
// Rust client against upstream drivers (Req 8.8)
// ---------------------------------------------------------------------------------------------

fn rust_client_on_upstream_driver(kind: Upstream) {
    let scenario = format!("rust-client-{}-driver", kind.name());
    let dir = scratch_dir(&scenario, "upstream");
    let _driver = kind.driver(&scenario, &dir, &[]);
    let aeron = rust_client(&dir);
    for channel in ["aeron:ipc?term-length=4m".to_string(), unicast_channel()] {
        let subscription = aeron.add_subscription(&channel, 1001).unwrap();
        std::thread::scope(|s| {
            let publisher = s.spawn(|| {
                let aeron = rust_client(&dir);
                rust_publish(&aeron, &channel, 1001, CLIENT_MESSAGES);
            });
            wait_for_image(&subscription);
            rust_receive(&subscription, CLIENT_MESSAGES);
            publisher.join().unwrap();
        });
    }
}

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn rust_client_with_java_driver_over_ipc_and_udp() {
    rust_client_on_upstream_driver(Upstream::Java);
}

#[test]
#[ignore = "interop: requires the upstream C driver build"]
fn rust_client_with_c_driver_over_ipc_and_udp() {
    rust_client_on_upstream_driver(Upstream::C);
}

// ---------------------------------------------------------------------------------------------
// Rust driver against upstream drivers over UDP (Req 10.7)
// ---------------------------------------------------------------------------------------------

fn rust_driver_to_upstream(kind: Upstream, channel: &str, label: &str) {
    let scenario = format!("rust-to-{}-{label}", kind.name());
    let upstream_dir = scratch_dir(&scenario, "upstream");
    let _upstream_driver = kind.driver(&scenario, &upstream_dir, &[]);
    let (_rust_driver, rust_dir) = rust_driver(&scenario, &[]);
    let mut subscriber =
        java_subscriber(&scenario, &upstream_dir, channel, DRIVER_TO_DRIVER_MESSAGES);
    let aeron = rust_client(&rust_dir);
    rust_publish(&aeron, channel, 1001, DRIVER_TO_DRIVER_MESSAGES);
    subscriber.expect_success(TIMEOUT);
    assert!(
        subscriber
            .log()
            .contains(&format!("RECEIVED {DRIVER_TO_DRIVER_MESSAGES} OK")),
        "{}",
        subscriber.log()
    );
}

fn upstream_to_rust_driver(kind: Upstream, channel: &str, label: &str) {
    let scenario = format!("{}-to-rust-{label}", kind.name());
    let upstream_dir = scratch_dir(&scenario, "upstream");
    let _upstream_driver = kind.driver(&scenario, &upstream_dir, &[]);
    let (_rust_driver, rust_dir) = rust_driver(&scenario, &[]);
    let aeron = rust_client(&rust_dir);
    let subscription = aeron.add_subscription(channel, 1001).unwrap();
    let mut publisher =
        java_publisher(&scenario, &upstream_dir, channel, DRIVER_TO_DRIVER_MESSAGES);
    wait_for_image(&subscription);
    assert!(subscription.images()[0]
        .source_identity()
        .contains("127.0.0.1"));
    rust_receive(&subscription, DRIVER_TO_DRIVER_MESSAGES);
    publisher.expect_success(TIMEOUT);
}

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn rust_driver_to_java_driver_unicast_and_multicast() {
    rust_driver_to_upstream(Upstream::Java, &unicast_channel(), "unicast");
    rust_driver_to_upstream(Upstream::Java, &multicast_channel(1), "multicast");
}

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn java_driver_to_rust_driver_unicast_and_multicast() {
    upstream_to_rust_driver(Upstream::Java, &unicast_channel(), "unicast");
    upstream_to_rust_driver(Upstream::Java, &multicast_channel(3), "multicast");
}

#[test]
#[ignore = "interop: requires the upstream C driver build"]
fn rust_driver_to_c_driver_unicast_and_multicast() {
    rust_driver_to_upstream(Upstream::C, &unicast_channel(), "unicast");
    rust_driver_to_upstream(Upstream::C, &multicast_channel(5), "multicast");
}

#[test]
#[ignore = "interop: requires the upstream C driver build"]
fn c_driver_to_rust_driver_unicast_and_multicast() {
    upstream_to_rust_driver(Upstream::C, &unicast_channel(), "unicast");
    upstream_to_rust_driver(Upstream::C, &multicast_channel(7), "multicast");
}

// ---------------------------------------------------------------------------------------------
// AeronStat reading a Rust CnC file (Req 4.7)
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore = "interop: requires Java, the upstream jar and the C build"]
fn aeron_stat_reads_rust_cnc_file() {
    let scenario = "aeron-stat";
    let (_driver, dir) = rust_driver(scenario, &[]);
    let aeron = rust_client(&dir);
    let channel = unicast_channel();
    let _subscription = aeron.add_subscription(&channel, 1001).unwrap();
    let _publication = aeron.add_exclusive_publication(&channel, 1001).unwrap();
    std::thread::sleep(Duration::from_millis(500));

    let mut java = UpstreamProcess::java(
        scenario,
        "java-aeron-stat",
        &JavaMain::Class("io.aeron.samples.AeronStat".into()),
        &[("aeron.dir", dir.display().to_string())],
        &[],
    )
    .unwrap();
    wait_for_line_containing(&java, "Bytes sent");
    java.kill();
    let log = java.log();
    for expected in [
        "Bytes sent",
        "Errors",
        "client-heartbeat",
        "pub-pos",
        "snd-pos",
        "sub-pos",
        "rcv-hwm",
    ] {
        assert!(
            log.contains(expected),
            "Java AeronStat missing {expected}:\n{log}"
        );
    }

    let binary = upstream::c_binary("AeronStat").unwrap();
    let mut cmd = std::process::Command::new(binary);
    cmd.arg("-d").arg(&dir).args(["-w", "false"]);
    let mut c = UpstreamProcess::spawn(scenario, "c-aeron-stat", cmd).unwrap();
    c.expect_success(Duration::from_secs(30));
    let log = c.log();
    for expected in ["Bytes sent", "pub-pos", "sub-pos"] {
        assert!(
            log.contains(expected),
            "C AeronStat missing {expected}:\n{log}"
        );
    }
}

fn wait_for_line_containing(process: &UpstreamProcess, text: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !process.log().contains(text) {
        assert!(
            Instant::now() < deadline,
            "{} did not print {text}:\n{}",
            process.name(),
            process.log()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(300));
}

// ---------------------------------------------------------------------------------------------
// 5% packet loss (Req 13.6)
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn java_sender_with_five_percent_loss_to_rust_receiver() {
    let scenario = "loss-java-to-rust";
    let upstream_dir = scratch_dir(scenario, "upstream");
    let _java = Upstream::Java.driver(
        scenario,
        &upstream_dir,
        &[
            (
                "aeron.SendChannelEndpoint.supplier",
                "io.aeron.driver.ext.DebugSendChannelEndpointSupplier".to_string(),
            ),
            ("aeron.debug.send.data.loss.rate", "0.05".to_string()),
            ("aeron.debug.send.data.loss.seed", "7".to_string()),
        ],
    );
    let (_rust_driver, rust_dir) = rust_driver(scenario, &[(prop::NAK_UNICAST_DELAY, "1ms")]);
    let aeron = rust_client(&rust_dir);
    let channel = unicast_channel();
    let subscription = aeron.add_subscription(&channel, 1001).unwrap();
    let mut publisher = java_publisher(scenario, &upstream_dir, &channel, LOSS_MESSAGES);
    wait_for_image(&subscription);
    rust_receive(&subscription, LOSS_MESSAGES);
    publisher.expect_success(TIMEOUT);
    let naks = aeron
        .counters_reader()
        .counter_value(aeron_driver::system_counters::NAK_MESSAGES_SENT.id)
        .unwrap();
    assert!(naks > 0, "no NAKs sent despite loss");
}

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn rust_sender_to_java_receiver_with_five_percent_loss() {
    let scenario = "loss-rust-to-java";
    let upstream_dir = scratch_dir(scenario, "upstream");
    let _java = Upstream::Java.driver(
        scenario,
        &upstream_dir,
        &[
            (
                "aeron.ReceiveChannelEndpoint.supplier",
                "io.aeron.driver.ext.DebugReceiveChannelEndpointSupplier".to_string(),
            ),
            ("aeron.debug.receive.data.loss.rate", "0.05".to_string()),
            ("aeron.debug.receive.data.loss.seed", "11".to_string()),
        ],
    );
    let (_rust_driver, rust_dir) = rust_driver(scenario, &[]);
    let channel = unicast_channel();
    let mut subscriber = java_subscriber(scenario, &upstream_dir, &channel, LOSS_MESSAGES);
    let aeron = rust_client(&rust_dir);
    rust_publish(&aeron, &channel, 1001, LOSS_MESSAGES);
    subscriber.expect_success(TIMEOUT);
    let retransmits = aeron
        .counters_reader()
        .counter_value(aeron_driver::system_counters::RETRANSMITS_SENT.id)
        .unwrap();
    assert!(retransmits > 0, "no retransmits despite loss");
}

// ---------------------------------------------------------------------------------------------
// Frame fixtures captured from upstream (Req 5.9)
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore = "interop: requires Java and the upstream jar"]
fn frame_fixtures_match_upstream_capture() {
    let jar = upstream::java_jar().unwrap();
    let fixtures = upstream::workspace_root().join("interop/fixtures/frames");
    let out = scratch_dir("fixtures", "capture");
    std::fs::create_dir_all(&out).unwrap();
    let mut cmd = std::process::Command::new("java");
    cmd.args(aeron_interop::process::JVM_OPTS)
        .arg("-cp")
        .arg(&jar)
        .arg(fixtures.join("FrameFixtureGenerator.java"))
        .arg(&out);
    let mut process = UpstreamProcess::spawn("fixtures", "frame-fixture-generator", cmd).unwrap();
    process.expect_success(Duration::from_secs(120));
    let mut compared = 0;
    for entry in std::fs::read_dir(&fixtures).unwrap() {
        let path = entry.unwrap().path();
        if path
            .extension()
            .is_some_and(|e| e == "bin" || e == "expected")
        {
            let name = path.file_name().unwrap();
            let captured = std::fs::read(out.join(name))
                .unwrap_or_else(|_| panic!("upstream did not produce {name:?}"));
            assert_eq!(
                captured,
                std::fs::read(&path).unwrap(),
                "fixture {name:?} differs from upstream"
            );
            compared += 1;
        }
    }
    assert!(compared >= 20, "compared {compared} fixtures");
    let _ = std::fs::remove_dir_all(out);
}
