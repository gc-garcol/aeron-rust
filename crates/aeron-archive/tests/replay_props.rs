//! Replay round trip (Property 15, Req 19.6).

mod common;

use std::cell::RefCell;
use std::time::{Duration, Instant};

use aeron_client::{Header, OfferResult, Subscription};
use aeron_sbe::archive::{
    BooleanType, ControlResponseCode, Message, RecordingSignal, ReplayRequest, SourceLocation,
    StartRecordingRequest2,
};
use common::{wait, Env, RawClient};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};

/// A fragment as seen by a subscriber, without the session id (replay rewrites it).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fragment {
    payload: Vec<u8>,
    flags: u8,
    term_id: i32,
    term_offset: i32,
    reserved_value: i64,
}

fn fragment(payload: &[u8], header: &Header<'_>) -> Fragment {
    Fragment {
        payload: payload.to_vec(),
        flags: header.flags(),
        term_id: header.term_id(),
        term_offset: header.term_offset(),
        reserved_value: header.reserved_value(),
    }
}

/// Polls raw fragments from `subscription` until its image reaches `position`.
fn fragments_until(subscription: &Subscription, position: i64) -> Vec<Fragment> {
    let out = RefCell::new(Vec::new());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        subscription.poll(|b, h| out.borrow_mut().push(fragment(b, h)), 100);
        let images = subscription.images();
        if images.first().is_some_and(|i| i.position() >= position) {
            subscription.poll(|b, h| out.borrow_mut().push(fragment(b, h)), 100);
            return out.into_inner();
        }
        assert!(Instant::now() < deadline, "image did not reach {position}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn replay_round_trip() {
    // Feature: aeron-rust-port, Property 15: For all stopped Recordings, replaying the entire Recording produces a fragment sequence equal to the recorded fragment sequence.
    let env = Env::new("replay-props");
    let _archive = env.archive();
    let aeron = env.client();
    let client = RefCell::new(RawClient::open(&aeron, 20));
    client.borrow_mut().connect();
    let case = RefCell::new(0i32);

    let mut runner = TestRunner::new(Config {
        cases: 100,
        max_shrink_iters: 32,
        failure_persistence: None,
        ..Config::default()
    });
    let strategy = prop::collection::vec(0usize..4000, 1..40);
    runner
        .run(&strategy, |lengths| {
            let mut client = client.borrow_mut();
            let n = {
                let mut c = case.borrow_mut();
                *c += 1;
                *c
            };
            let stream_id = 1000 + n;
            let channel = format!("aeron:ipc?alias=prop{n}");
            let response = client.call(|s, c| {
                Message::StartRecordingRequest2(StartRecordingRequest2 {
                    control_session_id: s,
                    correlation_id: c,
                    stream_id,
                    source_location: SourceLocation::Local,
                    auto_stop: BooleanType::True,
                    channel: channel.clone(),
                })
            });
            prop_assert_eq!(response.code, ControlResponseCode::Ok);

            // A live subscriber sees the recorded fragment sequence.
            let live = aeron.add_subscription("aeron:ipc", stream_id).unwrap();
            let mut publication = aeron
                .add_exclusive_publication(&format!("{channel}|term-length=64k"), stream_id)
                .unwrap();
            let recording_id = client.any_signal(RecordingSignal::Start).recording_id;
            let mut recorded = Vec::new();
            for (i, length) in lengths.iter().enumerate() {
                let message: Vec<u8> = (0..*length).map(|j| (i * 31 + j) as u8).collect();
                wait(|| {
                    // Keep the live subscriber moving so the publication is not back pressured.
                    live.poll(|b, h| recorded.push(fragment(b, h)), 100);
                    matches!(
                        publication.offer(&message).unwrap(),
                        OfferResult::Position(_)
                    )
                });
            }
            let stop_position = publication.position();
            recorded.extend(fragments_until(&live, stop_position));
            drop(publication);
            let stopped = client.signal(recording_id, RecordingSignal::Stop);
            prop_assert_eq!(stopped.position, stop_position);

            let replay_stream_id = 5000 + n;
            let replayed_sub = aeron
                .add_subscription("aeron:ipc", replay_stream_id)
                .unwrap();
            let ok = client.call(|s, c| {
                Message::ReplayRequest(ReplayRequest {
                    control_session_id: s,
                    correlation_id: c,
                    recording_id,
                    position: -1,
                    length: i64::MAX,
                    replay_stream_id,
                    file_io_max_length: -1,
                    replay_token: -1,
                    replay_channel: "aeron:ipc".into(),
                })
            });
            prop_assert_eq!(ok.code, ControlResponseCode::Ok);
            let replayed = fragments_until(&replayed_sub, stop_position);
            if replayed != recorded {
                return Err(TestCaseError::fail(format!(
                    "replayed {} fragments, recorded {}",
                    replayed.len(),
                    recorded.len()
                )));
            }
            Ok(())
        })
        .unwrap();
}
