//! Phase 2 interop scenarios against upstream Aeron 1.53.0 (Req 18.7, 20.6):
//! - the Java `ArchiveTool verify` accepts an archive directory written by the Rust Archive;
//! - the Rust Archive_Client records, lists, replays and purges on the Java Archive;
//! - the Java Archive_Client does the same on the Rust Archive.
//!
//! Run with `cargo test -p aeron-interop --test phase2 -- --ignored --test-threads=1`.
//! Process logs are written to `target/interop-logs/<scenario>/`.

use std::cell::RefCell;
use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use aeron_archive::{Archive, ArchiveContext};
use aeron_archive_client::{
    AeronArchive, ArchiveClientContext, ArchiveClientError, RecordingSignal, ReplayParams,
    SourceLocation, REPLAY_ALL_AND_STOP,
};
use aeron_client::{Aeron, Context, FragmentAssembler, Header, OfferResult};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_interop::payload;
use aeron_interop::process::{scratch_dir, wait_for_cnc};
use aeron_interop::{JavaMain, UpstreamProcess};

const TIMEOUT: Duration = Duration::from_secs(120);
const MESSAGES: i64 = 2_000;
const STREAM: i32 = 1001;

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Message length cycling across the MTU (the Java helper uses the same formula).
fn length(i: i64) -> usize {
    8 + ((i * 97) % 3000) as usize
}

fn rust_driver(scenario: &str) -> (MediaDriver, PathBuf) {
    let dir = scratch_dir(scenario, "rust");
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().unwrap())
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
        .set(prop::TERM_BUFFER_LENGTH, "64k")
        .set(prop::IPC_TERM_BUFFER_LENGTH, "64k");
    let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    (driver, dir)
}

fn rust_client(dir: &Path) -> Aeron {
    let mut ctx = Context::new(dir);
    ctx.idle_sleep = Duration::from_millis(1);
    ctx.driver_timeout = Duration::from_secs(10);
    Aeron::connect(ctx).unwrap()
}

fn rust_archive(
    scenario: &str,
    aeron_dir: &Path,
    control_channel: Option<String>,
) -> (Archive, PathBuf) {
    let archive_dir = scratch_dir(scenario, "rust-archive");
    let mut ctx = ArchiveContext::new(&archive_dir, aeron_dir);
    ctx.segment_file_length = 256 * 1024;
    ctx.control_channel = control_channel;
    (Archive::launch(ctx).unwrap(), archive_dir)
}

/// Connects, retrying while the archive starts up.
fn connect_archive<'a>(aeron: &'a Aeron, control_channel: &str) -> AeronArchive<'a> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let ctx = ArchiveClientContext {
            control_request_channel: control_channel.to_string(),
            control_response_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        match AeronArchive::connect(aeron, ctx) {
            Ok(archive) => return archive,
            Err(ArchiveClientError::Timeout(e)) if Instant::now() < deadline => {
                eprintln!("archive not ready yet: {e}");
            }
            Err(e) => panic!("archive connect failed: {e}"),
        }
    }
}

fn publish(aeron: &Aeron, channel: &str, stream_id: i32, count: i64) -> i64 {
    let mut publication = aeron.add_exclusive_publication(channel, stream_id).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while !publication.is_connected() {
        assert!(
            Instant::now() < deadline,
            "publication not connected: {channel}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    for i in 0..count {
        let message = payload::message(i, length(i));
        loop {
            match publication.offer(&message).unwrap() {
                OfferResult::Position(_) => break,
                OfferResult::BackPressured | OfferResult::AdminAction => std::thread::yield_now(),
                other => panic!("offer {i} failed: {other:?}"),
            }
            assert!(Instant::now() < deadline, "publishing timed out at {i}");
        }
    }
    publication.position()
}

/// Record, list, replay and purge through a Rust Archive_Client (Req 20.6).
fn record_list_replay_purge(aeron: &Aeron, archive: &mut AeronArchive<'_>) {
    let record_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    archive
        .start_recording(&record_channel, STREAM, SourceLocation::Remote, true)
        .unwrap();
    let stop_position = publish(aeron, &record_channel, STREAM, MESSAGES);
    let stopped = archive
        .wait_for_signal(|s| s.signal == RecordingSignal::Stop)
        .unwrap();
    let recording_id = stopped.recording_id;
    assert_eq!(stopped.position, stop_position);

    let mut listed = Vec::new();
    archive
        .list_recording(recording_id, |d| {
            listed.push((d.recording_id, d.stream_id, d.stop_position))
        })
        .unwrap();
    assert_eq!(listed, vec![(recording_id, STREAM, stop_position)]);
    assert_eq!(
        archive.get_stop_position(recording_id).unwrap(),
        stop_position
    );

    let replay_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    let subscription = archive
        .replay(
            recording_id,
            &replay_channel,
            STREAM + 1,
            ReplayParams {
                position: 0,
                length: REPLAY_ALL_AND_STOP,
                ..Default::default()
            },
        )
        .unwrap();
    let received = RefCell::new(0i64);
    let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
        let mut n = received.borrow_mut();
        payload::check(*n, b).unwrap();
        assert_eq!(b.len(), length(*n));
        *n += 1;
    });
    let deadline = Instant::now() + TIMEOUT;
    while *received.borrow() < MESSAGES {
        assert!(Instant::now() < deadline, "replayed {}", received.borrow());
        if subscription.poll(|b, h| assembler.on_fragment(b, h), 100) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    drop(assembler);
    drop(subscription);

    archive.purge_recording(recording_id).unwrap();
    assert_eq!(archive.list_recording(recording_id, |_| {}).unwrap(), 0);
}

#[test]
#[ignore = "interop: runs the upstream Java ArchiveTool"]
fn java_archive_tool_verifies_rust_archive() {
    let scenario = "phase2-archive-tool";
    let (mut driver, aeron_dir) = rust_driver(scenario);
    let (mut archive_process, archive_dir) = rust_archive(scenario, &aeron_dir, None);
    {
        let aeron = rust_client(&aeron_dir);
        let mut archive = connect_archive(&aeron, "aeron:ipc?term-length=64k");
        // One recording spanning several 256 KiB segments and one short one.
        for (stream, count) in [(STREAM, 3_000), (STREAM + 2, 10)] {
            let channel = format!("aeron:ipc?alias=verify{stream}|term-length=64k");
            archive
                .start_recording(&channel, stream, SourceLocation::Local, true)
                .unwrap();
            let stop = publish(&aeron, &channel, stream, count);
            let stopped = archive
                .wait_for_signal(|s| s.signal == RecordingSignal::Stop)
                .unwrap();
            assert_eq!(stopped.position, stop);
        }
        archive.close();
    }
    archive_process.close();
    driver.close();
    assert!(archive_dir.join("archive-mark.dat").is_file());

    let mut tool = UpstreamProcess::java(
        scenario,
        "archive-tool-verify",
        &JavaMain::Class("io.aeron.archive.ArchiveTool".into()),
        &[],
        &[
            archive_dir.display().to_string(),
            "verify".into(),
            "-a".into(),
        ],
    )
    .unwrap();
    tool.expect_success(TIMEOUT);
    let log = tool.log();
    assert!(log.contains("(recordingId=0) OK"), "{log}");
    assert!(log.contains("(recordingId=1) OK"), "{log}");
    assert!(!log.contains("ERR"), "{log}");

    let mut describe = UpstreamProcess::java(
        scenario,
        "archive-tool-describe",
        &JavaMain::Class("io.aeron.archive.ArchiveTool".into()),
        &[],
        &[archive_dir.display().to_string(), "describe".into()],
    )
    .unwrap();
    describe.expect_success(TIMEOUT);
    let log = describe.log();
    assert!(log.contains("recordingId=1|"), "{log}");
    assert!(log.contains(&format!("streamId={STREAM}|")), "{log}");
}

#[test]
#[ignore = "interop: runs the upstream Java Archive"]
fn rust_archive_client_with_java_archive() {
    let scenario = "phase2-rust-client-java-archive";
    let java_dir = scratch_dir(scenario, "java");
    let java_archive_dir = scratch_dir(scenario, "java-archive");
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    let mut java = UpstreamProcess::java(
        scenario,
        "java-archiving-media-driver",
        &JavaMain::Class("io.aeron.archive.ArchivingMediaDriver".into()),
        &[
            ("aeron.dir", java_dir.display().to_string()),
            ("aeron.dir.delete.on.start", "true".into()),
            ("aeron.dir.delete.on.shutdown", "true".into()),
            ("aeron.threading.mode", "SHARED".into()),
            ("aeron.term.buffer.sparse.file", "true".into()),
            ("aeron.archive.dir", java_archive_dir.display().to_string()),
            ("aeron.archive.dir.delete.on.start", "true".into()),
            ("aeron.archive.control.channel", control_channel.clone()),
            (
                "aeron.archive.replication.channel",
                "aeron:udp?endpoint=localhost:0".into(),
            ),
            ("aeron.archive.recording.events.enabled", "false".into()),
            ("aeron.archive.segment.file.length", "256k".into()),
            ("aeron.archive.id", "77".into()),
        ],
        &[],
    )
    .unwrap();
    wait_for_cnc(&java_dir, TIMEOUT).unwrap();

    let (mut driver, aeron_dir) = rust_driver(scenario);
    {
        let aeron = rust_client(&aeron_dir);
        let mut archive = connect_archive(&aeron, &control_channel);
        assert_eq!(archive.archive_id(), 77);
        record_list_replay_purge(&aeron, &mut archive);
        archive.close();
    }
    driver.close();
    java.stop(Duration::from_secs(10));
}

#[test]
#[ignore = "interop: runs the upstream Java Archive_Client"]
fn java_archive_client_with_rust_archive() {
    let scenario = "phase2-java-client-rust-archive";
    let (mut driver, aeron_dir) = rust_driver(scenario);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    let (mut archive, _archive_dir) =
        rust_archive(scenario, &aeron_dir, Some(control_channel.clone()));

    let java_dir = scratch_dir(scenario, "java-client");
    let mut client = UpstreamProcess::java(
        scenario,
        "java-archive-client",
        &JavaMain::helper("InteropArchiveClient.java"),
        &[],
        &[
            java_dir.display().to_string(),
            control_channel,
            format!("aeron:udp?endpoint=localhost:{}", free_port()),
            format!("aeron:udp?endpoint=localhost:{}", free_port()),
            STREAM.to_string(),
            MESSAGES.to_string(),
            "90".into(),
        ],
    )
    .unwrap();
    client.expect_success(TIMEOUT);
    let log = client.log();
    for step in [
        "CONNECTED",
        "RECORDED",
        "LISTED",
        "REPLAYED",
        "PURGED",
        "ARCHIVE CLIENT OK",
    ] {
        assert!(log.contains(step), "missing {step}:\n{log}");
    }
    archive.close();
    driver.close();
}

#[test]
#[ignore = "interop: part of the Phase 2 interop suite"]
fn rust_archive_client_with_rust_archive_over_udp() {
    // The same flow against the Rust Archive, as a baseline for the two scenarios above.
    let scenario = "phase2-rust-client-rust-archive";
    let (mut driver, aeron_dir) = rust_driver(scenario);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    let (mut archive_process, _dir) =
        rust_archive(scenario, &aeron_dir, Some(control_channel.clone()));
    {
        let aeron = rust_client(&aeron_dir);
        let mut archive = connect_archive(&aeron, &control_channel);
        record_list_replay_purge(&aeron, &mut archive);
        archive.close();
    }
    archive_process.close();
    driver.close();
}
