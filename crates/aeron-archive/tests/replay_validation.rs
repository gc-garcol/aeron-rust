//! Replay request validation: out-of-range and non-frame-aligned start positions, unknown
//! recordings and empty replays return ERROR (Req 19.4).

mod common;

use aeron_sbe::archive::{
    BooleanType, ControlResponse, ControlResponseCode, Message, RecordingSignal, ReplayRequest,
    SourceLocation, StartRecordingRequest2,
};
use common::{wait, Env, RawClient};

/// `ArchiveException.INVALID_POSITION`.
const INVALID_POSITION: i64 = 16;
/// `ArchiveException.UNKNOWN_RECORDING`.
const UNKNOWN_RECORDING: i64 = 5;
const REPLAY_ALL_AND_STOP: i64 = -2;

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
            replay_stream_id: 60,
            file_io_max_length: -1,
            replay_token: -1,
            replay_channel: "aeron:ipc".into(),
        })
    })
}

#[test]
fn invalid_replay_requests_return_error() {
    let env = Env::new("replay-validation");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    // A recording that starts at 64 KiB (second term) and holds 10 frames of 64 bytes.
    let channel = "aeron:ipc?alias=validation";
    let response = client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id: 110,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: channel.into(),
        })
    });
    assert_eq!(response.code, ControlResponseCode::Ok);
    let mut publication = aeron
        .add_exclusive_publication(
            &format!("{channel}|term-length=64k|init-term-id=0|term-id=1|term-offset=0"),
            110,
        )
        .unwrap();
    let started = client.any_signal(RecordingSignal::Start);
    let start = 64 * 1024;
    assert_eq!(started.position, start);
    for i in 0..10u8 {
        wait(|| publication.offer(&[i; 32]).unwrap().is_success());
    }
    drop(publication);
    let stop = client
        .signal(started.recording_id, RecordingSignal::Stop)
        .position;
    assert_eq!(stop, start + 640);
    let id = started.recording_id;

    let cases = [
        // (position, length, expected relevant id, reason)
        (start + 33, 64, 0, "not frame aligned"),
        (start + 1, 64, 0, "not frame aligned"),
        (
            start - 64,
            64,
            INVALID_POSITION,
            "before the start position",
        ),
        (0, 64, INVALID_POSITION, "before the start position"),
        (stop, 64, INVALID_POSITION, "at the stop position"),
        (stop + 64, 64, INVALID_POSITION, "after the stop position"),
    ];
    for (position, length, relevant_id, reason) in cases {
        let r = replay(&mut client, id, position, length);
        assert_eq!(r.code, ControlResponseCode::Error, "{reason}: {r:?}");
        assert_eq!(r.relevant_id, relevant_id, "{reason}: {r:?}");
        assert!(!r.error_message.is_empty(), "{reason}");
    }

    let r = replay(&mut client, 99, -1, 64);
    assert_eq!(
        (r.code, r.relevant_id),
        (ControlResponseCode::Error, UNKNOWN_RECORDING)
    );

    // A frame-aligned position inside the recording that is not a frame start.
    // The archive checks the frame header before answering, so the reply is the error.
    let r = replay(&mut client, id, start + 32, 64);
    assert_eq!(
        (r.code, r.relevant_id),
        (ControlResponseCode::Error, INVALID_POSITION),
        "{r:?}"
    );

    // Valid requests still succeed after the rejections.
    let ok = replay(&mut client, id, start + 64, REPLAY_ALL_AND_STOP);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
}
