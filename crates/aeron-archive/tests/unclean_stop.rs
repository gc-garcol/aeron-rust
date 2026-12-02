//! Archive start after an unclean shutdown: recordings left without a stop position are
//! repaired before any control request is served (archive-unclean-stop-recovery, Req 1, 3).

mod common;

use std::time::{Duration, Instant};

use aeron_archive::segment::list_segments;
use aeron_archive::{Archive, Catalog};
use aeron_client::{Aeron, ExclusivePublication, FragmentAssembler, Header, Subscription};
use aeron_sbe::archive::{
    BooleanType, ControlResponseCode, ListRecordingRequest, Message, RecordingDescriptor,
    RecordingSignal, ReplayRequest, SourceLocation, StartRecordingRequest2, StopPositionRequest,
};
use common::{force_unstopped, wait, Env, RawClient};

const STREAM: i32 = 700;
const REPLAY_STREAM: i32 = 51;
const CHANNEL: &str = "aeron:ipc?alias=unclean";
const NULL_POSITION: i64 = -1;

/// Message `i`: up to ~3 KiB, so some messages are fragmented.
fn message(i: usize) -> Vec<u8> {
    let length = 1 + (i * 397) % 3000;
    (0..length).map(|j| (i + j) as u8).collect()
}

fn publish(publication: &mut ExclusivePublication, range: std::ops::Range<usize>) -> i64 {
    for i in range {
        let m = message(i);
        wait(|| publication.offer(&m).unwrap().is_success());
    }
    publication.position()
}

fn connect(aeron: &Aeron, response_stream_id: i32) -> RawClient {
    let mut client = RawClient::open(aeron, response_stream_id);
    client.connect();
    client
}

/// Records messages `0..count` on a new recording, stopped cleanly; returns its id and stop.
fn record(aeron: &Aeron, client: &mut RawClient, count: usize) -> (i64, i64) {
    let r = client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id: STREAM,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: CHANNEL.into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
    let mut publication = aeron
        .add_exclusive_publication(&format!("{CHANNEL}|term-length=64k"), STREAM)
        .unwrap();
    let recording_id = client.any_signal(RecordingSignal::Start).recording_id;
    let stop = publish(&mut publication, 0..count);
    drop(publication);
    assert_eq!(
        client.signal(recording_id, RecordingSignal::Stop).position,
        stop
    );
    (recording_id, stop)
}

fn list(client: &mut RawClient, recording_id: i64) -> RecordingDescriptor {
    let correlation_id = client.request(|s, c| {
        Message::ListRecordingRequest(ListRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id,
        })
    });
    match client.expect(
        |m| matches!(m, Message::RecordingDescriptor(d) if d.correlation_id == correlation_id),
    ) {
        Message::RecordingDescriptor(d) => d,
        _ => unreachable!(),
    }
}

fn stop_position(client: &mut RawClient, recording_id: i64) -> i64 {
    let r = client.call(|s, c| {
        Message::StopPositionRequest(StopPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id,
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
    r.relevant_id
}

/// Replays the whole recording and returns `count` reassembled messages, then checks that
/// nothing follows.
fn replay_all(
    aeron: &Aeron,
    client: &mut RawClient,
    recording_id: i64,
    count: usize,
) -> Vec<Vec<u8>> {
    let subscription = aeron.add_subscription("aeron:ipc", REPLAY_STREAM).unwrap();
    let r = client.call(|s, c| {
        Message::ReplayRequest(ReplayRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id,
            position: NULL_POSITION,
            length: i64::MAX,
            replay_stream_id: REPLAY_STREAM,
            file_io_max_length: -1,
            replay_token: -1,
            replay_channel: "aeron:ipc".into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
    let messages = receive(&subscription, count);
    assert_quiet(&subscription, 200);
    messages
}

fn receive(subscription: &Subscription, count: usize) -> Vec<Vec<u8>> {
    let out = std::cell::RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| out.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(10);
    while out.borrow().len() < count {
        subscription.poll(|b, h| assembler.on_fragment(b, h), 10);
        assert!(
            Instant::now() < deadline,
            "received {} of {count} messages",
            out.borrow().len()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(assembler);
    out.into_inner()
}

fn assert_quiet(subscription: &Subscription, ms: u64) {
    let deadline = Instant::now() + Duration::from_millis(ms);
    while Instant::now() < deadline {
        let n = subscription.poll(
            |b, _| panic!("unexpected fragment of {} bytes", b.len()),
            10,
        );
        assert_eq!(n, 0);
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn catalog_stop_position(env: &Env, recording_id: i64) -> i64 {
    let catalog = Catalog::open(
        &env.archive_dir,
        aeron_archive::catalog::DEFAULT_CAPACITY,
        None,
        0,
    )
    .unwrap();
    catalog.descriptor(recording_id).unwrap().stop_position
}

#[test]
fn unstopped_recording_is_repaired_at_start() {
    let env = Env::new("unclean-repair");
    let aeron = env.client();
    let count = 250;
    let (recording_id, clean_stop) = {
        let _archive = env.archive();
        let mut client = connect(&aeron, 20);
        record(&aeron, &mut client, count)
    };
    assert!(clean_stop > 256 * 1024, "spans segments");
    force_unstopped(&env.archive_dir, &[recording_id]);
    assert_eq!(catalog_stop_position(&env, recording_id), NULL_POSITION);

    let _archive = env.archive();
    let mut client = connect(&aeron, 21);
    let descriptor = list(&mut client, recording_id);
    assert_eq!(descriptor.stop_position, clean_stop);
    assert!(descriptor.stop_timestamp > 0, "{descriptor:?}");
    assert_eq!(stop_position(&mut client, recording_id), clean_stop);
    let expected: Vec<Vec<u8>> = (0..count).map(message).collect();
    assert_eq!(
        replay_all(&aeron, &mut client, recording_id, count),
        expected
    );
}

#[test]
fn launch_fails_when_a_segment_cannot_be_read() {
    let env = Env::new("unclean-unreadable");
    let aeron = env.client();
    let (recording_id, _) = {
        let _archive = env.archive();
        let mut client = connect(&aeron, 20);
        record(&aeron, &mut client, 10)
    };
    force_unstopped(&env.archive_dir, &[recording_id]);
    let (_, path) = list_segments(&env.archive_dir, recording_id)
        .unwrap()
        .pop()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();

    let err = match Archive::launch(env.archive_context()) {
        Ok(_) => panic!("archive started with an unreadable segment file"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains(&format!("recording {recording_id}")), "{err}");
    assert!(err.contains(&path.display().to_string()), "{err}");
}
