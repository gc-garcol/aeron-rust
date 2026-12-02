//! List, positions, truncate, purge and segment operations (Req 18.3, 18.4, 20.4).

mod common;

use aeron_archive::segment::{list_segments, segment_file_name};
use aeron_sbe::archive::{
    AttachSegmentsRequest, BooleanType, ControlResponseCode, DeleteDetachedSegmentsRequest,
    DetachSegmentsRequest, ListRecordingRequest, ListRecordingsForUriRequest,
    ListRecordingsRequest, Message, PurgeRecordingRequest, PurgeSegmentsRequest,
    RecordingDescriptor, RecordingSignal, SourceLocation, StartPositionRequest,
    StartRecordingRequest2, StopPositionRequest, TruncateRecordingRequest,
};
use common::{wait, Env, RawClient};

/// Records `messages` 32-byte messages (64-byte frames) on `stream_id` and returns the stop
/// position once the recording stopped.
fn record(
    aeron: &aeron_client::Aeron,
    client: &mut RawClient,
    stream_id: i32,
    messages: usize,
) -> (i64, i64) {
    let channel = format!("aeron:ipc?alias=ops{stream_id}");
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
    assert_eq!(response.code, ControlResponseCode::Ok, "{response:?}");
    let mut publication = aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), stream_id)
        .unwrap();
    let started = client.any_signal(RecordingSignal::Start);
    for i in 0..messages {
        let message = [i as u8; 32];
        wait(|| publication.offer(&message).unwrap().is_success());
    }
    let position = publication.position();
    drop(publication);
    let stopped = client.signal(started.recording_id, RecordingSignal::Stop);
    assert_eq!(stopped.position, position);
    (started.recording_id, position)
}

fn list(
    client: &mut RawClient,
    build: impl FnOnce(i64, i64) -> Message,
    expected: usize,
) -> Vec<RecordingDescriptor> {
    let correlation_id = client.request(build);
    let mut out = Vec::new();
    while out.len() < expected {
        match client.expect(
            |m| matches!(m, Message::RecordingDescriptor(d) if d.correlation_id == correlation_id),
        ) {
            Message::RecordingDescriptor(d) => out.push(d),
            _ => unreachable!(),
        }
    }
    out
}

fn list_unknown(
    client: &mut RawClient,
    build: impl FnOnce(i64, i64) -> Message,
) -> aeron_sbe::archive::ControlResponse {
    let correlation_id = client.request(build);
    client.response(correlation_id)
}

#[test]
fn list_positions_truncate_purge_and_segments() {
    let env = Env::new("catalog-ops");
    let _archive = env.archive();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    let (r0, stop0) = record(&aeron, &mut client, 101, 100);
    let (r1, _) = record(&aeron, &mut client, 102, 50);
    // 10,000 frames of 64 bytes span three 256 KiB segments.
    let (r2, stop2) = record(&aeron, &mut client, 103, 10_000);
    assert_eq!((r0, r1, r2), (0, 1, 2));
    std::thread::sleep(std::time::Duration::from_millis(500));

    // Listings in ascending recording id order (Req 18.3).
    let all = list(
        &mut client,
        |s, c| {
            Message::ListRecordingsRequest(ListRecordingsRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id: 0,
                record_count: 10,
            })
        },
        3,
    );
    assert_eq!(
        all.iter().map(|d| d.recording_id).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(all[0].stop_position, stop0);
    assert_eq!(all[0].stripped_channel, "aeron:ipc?alias=ops101");
    let one = list(
        &mut client,
        |s, c| {
            Message::ListRecordingsRequest(ListRecordingsRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id: 1,
                record_count: 1,
            })
        },
        1,
    );
    assert_eq!(one[0].recording_id, 1);
    let by_uri = list(
        &mut client,
        |s, c| {
            Message::ListRecordingsForUriRequest(ListRecordingsForUriRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id: 0,
                record_count: 10,
                stream_id: 103,
                channel: "ops10".into(),
            })
        },
        1,
    );
    assert_eq!(by_uri[0].recording_id, 2);
    let single = list(
        &mut client,
        |s, c| {
            Message::ListRecordingRequest(ListRecordingRequest {
                control_session_id: s,
                correlation_id: c,
                recording_id: 1,
            })
        },
        1,
    );
    assert_eq!(single[0].stream_id, 102);
    let unknown = list_unknown(&mut client, |s, c| {
        Message::ListRecordingRequest(ListRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 99,
        })
    });
    assert_eq!(
        (unknown.code, unknown.relevant_id),
        (ControlResponseCode::RecordingUnknown, 99)
    );
    let none = list_unknown(&mut client, |s, c| {
        Message::ListRecordingsForUriRequest(ListRecordingsForUriRequest {
            control_session_id: s,
            correlation_id: c,
            from_recording_id: 0,
            record_count: 10,
            stream_id: 999,
            channel: String::new(),
        })
    });
    assert_eq!(none.code, ControlResponseCode::RecordingUnknown);

    // Positions.
    let stop = client.call(|s, c| {
        Message::StopPositionRequest(StopPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
        })
    });
    assert_eq!(stop.relevant_id, stop2);
    let start = client.call(|s, c| {
        Message::StartPositionRequest(StartPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
        })
    });
    assert_eq!(start.relevant_id, 0);

    // Truncate recording 0 to 64 * 40 (Req 20.4); misaligned or out-of-range positions fail.
    let bad = client.call(|s, c| {
        Message::TruncateRecordingRequest(TruncateRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
            position: 33,
        })
    });
    assert_eq!(bad.code, ControlResponseCode::Error);
    let bad = client.call(|s, c| {
        Message::TruncateRecordingRequest(TruncateRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
            position: stop0 + 64,
        })
    });
    assert_eq!(bad.code, ControlResponseCode::Error);
    let ok = client.call(|s, c| {
        Message::TruncateRecordingRequest(TruncateRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
            position: 64 * 40,
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let stop = client.call(|s, c| {
        Message::StopPositionRequest(StopPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
        })
    });
    assert_eq!(stop.relevant_id, 64 * 40);
    let segment = std::fs::read(env.archive_dir.join(segment_file_name(0, 0))).unwrap();
    assert_ne!(segment[64 * 39], 0);
    assert!(segment[64 * 40..64 * 100].iter().all(|b| *b == 0));

    // Purge recording 1: segments deleted, state DELETED, gone from listings (Req 18.4).
    let purge = client.call(|s, c| {
        Message::PurgeRecordingRequest(PurgeRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 1,
        })
    });
    assert_eq!(purge.code, ControlResponseCode::Ok);
    client.signal(1, RecordingSignal::Delete);
    assert!(list_segments(&env.archive_dir, 1).unwrap().is_empty());
    let all = list(
        &mut client,
        |s, c| {
            Message::ListRecordingsRequest(ListRecordingsRequest {
                control_session_id: s,
                correlation_id: c,
                from_recording_id: 0,
                record_count: 10,
            })
        },
        2,
    );
    assert_eq!(
        all.iter().map(|d| d.recording_id).collect::<Vec<_>>(),
        vec![0, 2]
    );
    let raw = std::fs::read(env.archive_dir.join("archive.catalog")).unwrap();
    let frame1 = 32 + i32::from_le_bytes(raw[32..36].try_into().unwrap()) as usize + 32;
    assert_eq!(
        i32::from_le_bytes(raw[frame1 + 4..frame1 + 8].try_into().unwrap()),
        2,
        "DELETED state"
    );

    // Segments of recording 2: detach, attach, purge (create/delete segments).
    let segment_length = 256 * 1024;
    assert_eq!(list_segments(&env.archive_dir, 2).unwrap().len(), 3);
    let bad = client.call(|s, c| {
        Message::DetachSegmentsRequest(DetachSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
            new_start_position: 1000,
        })
    });
    assert_eq!(bad.code, ControlResponseCode::Error);
    let ok = client.call(|s, c| {
        Message::DetachSegmentsRequest(DetachSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
            new_start_position: 2 * segment_length,
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let attached = client.call(|s, c| {
        Message::AttachSegmentsRequest(AttachSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
        })
    });
    assert_eq!(attached.relevant_id, 2);
    let start = client.call(|s, c| {
        Message::StartPositionRequest(StartPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
        })
    });
    assert_eq!(start.relevant_id, 0);
    let purged = client.call(|s, c| {
        Message::PurgeSegmentsRequest(PurgeSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
            new_start_position: segment_length,
        })
    });
    assert_eq!(
        (purged.code, purged.relevant_id),
        (ControlResponseCode::Ok, 1)
    );
    assert_eq!(list_segments(&env.archive_dir, 2).unwrap().len(), 2);
    let ok = client.call(|s, c| {
        Message::DetachSegmentsRequest(DetachSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
            new_start_position: 2 * segment_length,
        })
    });
    assert_eq!(ok.code, ControlResponseCode::Ok);
    let deleted = client.call(|s, c| {
        Message::DeleteDetachedSegmentsRequest(DeleteDetachedSegmentsRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 2,
        })
    });
    assert_eq!(deleted.relevant_id, 1);
    assert_eq!(
        list_segments(&env.archive_dir, 2)
            .unwrap()
            .iter()
            .map(|(b, _)| *b)
            .collect::<Vec<_>>(),
        vec![2 * segment_length]
    );
}
