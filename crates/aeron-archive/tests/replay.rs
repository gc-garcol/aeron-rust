//! Replay: full and partial replay of stopped recordings, live-following replay, bounded
//! replay with a limit counter and stop replay (Req 19.1, 19.2, 19.3, 19.5).

mod common;

use std::time::{Duration, Instant};

use aeron_agrona::AtomicCounter;
use aeron_client::{Aeron, ExclusivePublication, FragmentAssembler, Header, Subscription};
use aeron_sbe::archive::{
    BooleanType, BoundedReplayRequest, ControlResponse, ControlResponseCode, Message,
    RecordingSignal, ReplayRequest, SourceLocation, StartRecordingRequest2, StopRecordingRequest,
    StopReplayRequest,
};
use common::{wait, Env, RawClient};

const REPLAY_STREAM: i32 = 50;
const FOLLOW: i64 = -1;
const NULL_POSITION: i64 = -1;

fn start_recording(client: &mut RawClient, channel: &str, stream_id: i32, auto_stop: bool) {
    let response = client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id,
            source_location: SourceLocation::Local,
            auto_stop: if auto_stop {
                BooleanType::True
            } else {
                BooleanType::False
            },
            channel: channel.into(),
        })
    });
    assert_eq!(response.code, ControlResponseCode::Ok, "{response:?}");
}

/// Message `i`: length varies from 0 to ~3 KiB so some messages are fragmented.
fn message(i: usize) -> Vec<u8> {
    let length = (i * 397) % 3000;
    (0..length).map(|j| (i + j) as u8).collect()
}

/// Publishes messages `range` and returns the position after each one.
fn publish(publication: &mut ExclusivePublication, range: std::ops::Range<usize>) -> Vec<i64> {
    range
        .map(|i| {
            let m = message(i);
            let mut position = 0;
            wait(|| match publication.offer(&m).unwrap() {
                aeron_client::OfferResult::Position(p) => {
                    position = p;
                    true
                }
                _ => false,
            });
            position
        })
        .collect()
}

fn replay(
    client: &mut RawClient,
    recording_id: i64,
    position: i64,
    length: i64,
) -> ControlResponse {
    client.call(|s, c| {
        Message::ReplayRequest(ReplayRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id,
            position,
            length,
            replay_stream_id: REPLAY_STREAM,
            file_io_max_length: -1,
            replay_token: -1,
            replay_channel: "aeron:ipc".into(),
        })
    })
}

/// Polls `subscription` until `count` reassembled messages arrived.
fn receive(subscription: &Subscription, count: usize) -> Vec<Vec<u8>> {
    let out = std::cell::RefCell::new(Vec::new());
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| out.borrow_mut().push(b.to_vec()));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        subscription.poll(|b, h| assembler.on_fragment(b, h), 10);
        let received = out.borrow().len();
        if received >= count {
            drop(assembler);
            return out.into_inner();
        }
        assert!(
            Instant::now() < deadline,
            "received {received} of {count} messages"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Asserts no further message arrives within `ms`.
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

fn replay_subscription(aeron: &Aeron) -> Subscription {
    aeron.add_subscription("aeron:ipc", REPLAY_STREAM).unwrap()
}

#[test]
fn replays_stopped_recording_fully_and_from_a_position() {
    let env = Env::new("replay-stopped");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    // ~300 KiB over 64 KiB terms and 256 KiB segments: crosses terms and segments.
    let channel = "aeron:ipc?alias=replay-src";
    start_recording(&mut client, channel, 100, true);
    let mut publication = aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), 100)
        .unwrap();
    let started = client.any_signal(RecordingSignal::Start);
    let recording_id = started.recording_id;
    let count = 200;
    let positions = publish(&mut publication, 0..count);
    drop(publication);
    let stopped = client.signal(recording_id, RecordingSignal::Stop);
    assert_eq!(stopped.position, positions[count - 1]);
    assert!(stopped.position > 256 * 1024);

    let expected: Vec<Vec<u8>> = (0..count).map(message).collect();

    // Whole recording (Req 19.1); the image session id is the low 32 bits.
    let subscription = replay_subscription(&aeron);
    let ok = replay(&mut client, recording_id, NULL_POSITION, i64::MAX);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let replay_session_id = ok.relevant_id;
    assert_eq!(receive(&subscription, count), expected);
    let image = subscription
        .image_by_session_id(replay_session_id as i32)
        .expect("replay image session id is the low 32 bits of the replay session id");
    wait(|| image.position() == stopped.position);
    assert_quiet(&subscription, 100);
    drop(subscription);

    // From the position after message 49 for the length of 100 messages.
    let subscription = replay_subscription(&aeron);
    let from = positions[49];
    let length = positions[149] - from;
    let ok = replay(&mut client, recording_id, from, length);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    assert_eq!(receive(&subscription, 100), expected[50..150].to_vec());
    assert_quiet(&subscription, 100);
}

#[test]
fn follows_live_recording_and_stops_replay() {
    let env = Env::new("replay-live");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    let channel = "aeron:ipc?alias=replay-live";
    start_recording(&mut client, channel, 101, false);
    let mut publication = aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), 101)
        .unwrap();
    let recording_id = client.any_signal(RecordingSignal::Start).recording_id;
    publish(&mut publication, 0..20);

    // Follow the active recording (Req 19.2).
    let subscription = replay_subscription(&aeron);
    let ok = replay(&mut client, recording_id, NULL_POSITION, FOLLOW);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let replay_session_id = ok.relevant_id;
    let first = receive(&subscription, 20);
    assert_eq!(first, (0..20).map(message).collect::<Vec<_>>());
    publish(&mut publication, 20..60);
    let second = receive(&subscription, 40);
    assert_eq!(second, (20..60).map(message).collect::<Vec<_>>());

    // StopReplay closes the replay publication (Req 19.5).
    let ok = client.call(|s, c| {
        Message::StopReplayRequest(StopReplayRequest {
            control_session_id: s,
            correlation_id: c,
            replay_session_id,
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok);
    wait(|| subscription.image_count() == 0);
    publish(&mut publication, 60..70);
    assert_quiet(&subscription, 100);

    let ok = client.call(|s, c| {
        Message::StopRecordingRequest(StopRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            stream_id: 101,
            channel: channel.into(),
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok);
}

#[test]
fn bounded_replay_never_passes_the_limit_counter() {
    let env = Env::new("replay-bounded");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    let channel = "aeron:ipc?alias=replay-bounded";
    start_recording(&mut client, channel, 102, true);
    let mut publication = aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), 102)
        .unwrap();
    let recording_id = client.any_signal(RecordingSignal::Start).recording_id;
    let positions = publish(&mut publication, 0..50);
    drop(publication);
    client.signal(recording_id, RecordingSignal::Stop);

    let (_, counter_id) = aeron.add_counter(1001, &[], "replay limit").unwrap();
    let limit = AtomicCounter::new(aeron.counters_reader().values_buffer(), counter_id).unwrap();
    limit.set_ordered(positions[9]);

    // Req 19.3: the replay stops at the counter and continues when it moves.
    let subscription = replay_subscription(&aeron);
    let ok = client.call(|s, c| {
        Message::BoundedReplayRequest(BoundedReplayRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id,
            position: NULL_POSITION,
            length: FOLLOW,
            limit_counter_id: counter_id,
            replay_stream_id: REPLAY_STREAM,
            file_io_max_length: -1,
            replay_token: -1,
            replay_channel: "aeron:ipc".into(),
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    assert_eq!(
        receive(&subscription, 10),
        (0..10).map(message).collect::<Vec<_>>()
    );
    assert_quiet(&subscription, 200);
    let image = subscription
        .image_by_session_id(ok.relevant_id as i32)
        .unwrap();
    assert_eq!(image.position(), positions[9]);

    limit.set_ordered(positions[29]);
    assert_eq!(
        receive(&subscription, 20),
        (10..30).map(message).collect::<Vec<_>>()
    );
    assert_quiet(&subscription, 200);
    assert_eq!(image.position(), positions[29]);
}
