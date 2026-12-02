//! Rust Archive with the Rust Archive_Client: record, list, replay, purge, and connect
//! timeout (Req 20.3, 20.4).

mod common;

use std::time::{Duration, Instant};

use aeron_archive_client::{
    error_code, AeronArchive, ArchiveClientContext, ArchiveClientError, RecordingSignal,
    ReplayParams, SourceLocation, NULL_POSITION, REPLAY_ALL_AND_STOP,
};
use aeron_client::{FragmentAssembler, Header, OfferResult, Subscription};
use common::Env;

const CHANNEL: &str = "aeron:ipc?alias=flow";
const STREAM: i32 = 1001;

fn message(i: usize) -> Vec<u8> {
    format!("message-{i}-{}", "x".repeat(i % 50)).into_bytes()
}

fn receive(subscription: &Subscription, count: usize) -> Vec<Vec<u8>> {
    let out = std::cell::RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| out.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(10);
    while out.borrow().len() < count {
        assert!(Instant::now() < deadline, "received {}", out.borrow().len());
        if subscription.poll(|b, h| assembler.on_fragment(b, h), 10) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    drop(assembler);
    out.into_inner()
}

#[test]
fn record_list_replay_and_purge() {
    let env = Env::new("flow");
    let _archive = env.archive();
    let aeron = env.client();
    let mut archive = AeronArchive::connect(&aeron, ArchiveClientContext::default()).unwrap();

    // Record two streams.
    let mut recordings = Vec::new();
    for (stream, count) in [(STREAM, 100usize), (STREAM + 1, 10)] {
        archive
            .start_recording(CHANNEL, stream, SourceLocation::Local, true)
            .unwrap();
        let mut publication = aeron
            .add_exclusive_publication(&format!("{CHANNEL}|term-length=64k"), stream)
            .unwrap();
        let started = archive
            .wait_for_signal(|s| s.signal == RecordingSignal::Start)
            .unwrap();
        for i in 0..count {
            let m = message(i);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !matches!(publication.offer(&m).unwrap(), OfferResult::Position(_)) {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let stop_position = publication.position();
        drop(publication);
        let stopped = archive
            .wait_for_signal(|s| {
                s.recording_id == started.recording_id && s.signal == RecordingSignal::Stop
            })
            .unwrap();
        assert_eq!(stopped.position, stop_position);
        recordings.push((started.recording_id, stop_position, count));
    }
    let (r0, stop0, count0) = recordings[0];
    let (r1, _, _) = recordings[1];

    // List.
    let mut listed = Vec::new();
    let n = archive
        .list_recordings(0, 10, |d| {
            listed.push((d.recording_id, d.stream_id, d.stop_position))
        })
        .unwrap();
    assert_eq!(n, 2);
    assert_eq!(listed[0], (r0, STREAM, stop0));
    assert_eq!(listed[1].0, r1);
    let mut by_uri = Vec::new();
    archive
        .list_recordings_for_uri(0, 10, "alias=flow", STREAM + 1, |d| {
            by_uri.push(d.recording_id)
        })
        .unwrap();
    assert_eq!(by_uri, vec![r1]);
    assert_eq!(archive.list_recording(99, |_| {}).unwrap(), 0);
    assert_eq!(archive.get_stop_position(r0).unwrap(), stop0);
    assert_eq!(archive.get_start_position(r0).unwrap(), 0);
    assert_eq!(archive.get_recording_position(r0).unwrap(), NULL_POSITION);
    assert_eq!(archive.get_max_recorded_position(r0).unwrap(), stop0);
    let mut session_id = 0;
    archive
        .list_recording(r0, |d| session_id = d.session_id)
        .unwrap();
    assert_eq!(
        archive
            .find_last_matching_recording(0, "alias=flow", STREAM, session_id)
            .unwrap(),
        r0
    );

    // Replay the whole of recording 0.
    let subscription = archive
        .replay(
            r0,
            "aeron:ipc",
            2001,
            ReplayParams {
                length: REPLAY_ALL_AND_STOP,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        receive(&subscription, count0),
        (0..count0).map(message).collect::<Vec<_>>()
    );
    drop(subscription);

    // Truncate, purge, and observe the effects.
    archive.truncate_recording(r0, 0).unwrap();
    assert_eq!(archive.get_stop_position(r0).unwrap(), 0);
    archive.purge_recording(r1).unwrap();
    archive
        .wait_for_signal(|s| s.recording_id == r1 && s.signal == RecordingSignal::Delete)
        .unwrap();
    let mut remaining = Vec::new();
    archive
        .list_recordings(0, 10, |d| remaining.push(d.recording_id))
        .unwrap();
    assert_eq!(remaining, vec![r0]);
    match archive.start_replay(r1, "aeron:ipc", 2002, ReplayParams::default()) {
        Err(ArchiveClientError::Response { code, .. }) => {
            assert_eq!(code, error_code::UNKNOWN_RECORDING)
        }
        other => panic!("{other:?}"),
    }
    archive.close();
}

#[test]
fn connect_times_out_without_an_archive() {
    let env = Env::new("timeout");
    let aeron = env.client();
    let ctx = ArchiveClientContext {
        message_timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let started = Instant::now();
    match AeronArchive::connect(&aeron, ctx) {
        Err(ArchiveClientError::Timeout(_)) => {}
        other => panic!("{other:?}"),
    }
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

#[test]
fn request_times_out_when_the_archive_stops_answering() {
    let env = Env::new("request-timeout");
    let mut archive_process = env.archive();
    let aeron = env.client();
    let ctx = ArchiveClientContext {
        message_timeout: Duration::from_millis(500),
        ..Default::default()
    };
    let mut archive = AeronArchive::connect(&aeron, ctx).unwrap();
    archive_process.close();
    let started = Instant::now();
    assert!(archive.list_recordings(0, 10, |_| {}).is_err());
    assert!(started.elapsed() < Duration::from_secs(5));
}
