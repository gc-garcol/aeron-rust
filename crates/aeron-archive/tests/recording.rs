//! Recording: start/stop, segment files, position counter, signals, extend, duplicates,
//! auto-stop and fsync (Req 17.1-17.7).

mod common;

use aeron_archive::segment::segment_file_name;
use aeron_protocol::counter_types::ARCHIVE_RECORDING_POSITION_TYPE_ID;
use aeron_sbe::archive::{
    BooleanType, ControlResponseCode, ExtendRecordingRequest2, ListRecordingSubscriptionsRequest,
    Message, RecordingPositionRequest, RecordingSignal, SourceLocation, StartRecordingRequest2,
    StopRecordingRequest,
};
use common::{wait, Env, RawClient};

const CHANNEL: &str = "aeron:ipc?alias=rec";

fn start(
    client: &mut RawClient,
    stream_id: i32,
    auto_stop: bool,
) -> aeron_sbe::archive::ControlResponse {
    client.call(|s, c| {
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
            channel: CHANNEL.into(),
        })
    })
}

fn publish(publication: &mut aeron_client::ExclusivePublication, count: usize, tag: u8) {
    for i in 0..count {
        let message = [tag, i as u8, 0, 0, 0, 0, 0, 0];
        common::wait(|| publication.offer(&message).unwrap().is_success());
    }
}

fn find_position_counter(aeron: &aeron_client::Aeron, recording_id: i64) -> Option<i32> {
    let mut found = None;
    aeron
        .counters_reader()
        .for_each(|id, type_id, key, _| {
            if type_id == ARCHIVE_RECORDING_POSITION_TYPE_ID
                && i64::from_le_bytes(key[0..8].try_into().unwrap()) == recording_id
            {
                found = Some(id);
            }
        })
        .unwrap();
    found
}

#[test]
fn record_stop_extend_and_duplicates() {
    let env = Env::new("recording");
    let mut ctx = env.archive_context();
    ctx.file_sync_level = 1;
    let archive = aeron_archive::Archive::launch(ctx).unwrap();
    let aeron = env.client();
    let mut client = RawClient::open(&aeron, 20);
    client.connect();

    let response = start(&mut client, 100, false);
    assert_eq!(response.code, ControlResponseCode::Ok, "{response:?}");
    let subscription_id = response.relevant_id;

    // A second start for the same stream is refused (Req 17.5).
    let duplicate = start(&mut client, 100, false);
    assert_eq!(duplicate.code, ControlResponseCode::Error);
    assert!(
        duplicate.error_message.contains("recording exists"),
        "{}",
        duplicate.error_message
    );

    let mut publication = aeron
        .add_exclusive_publication("aeron:ipc?alias=rec|term-length=64k", 100)
        .unwrap();
    let started = client.signal(0, RecordingSignal::Start);
    assert_eq!(
        (started.subscription_id, started.position),
        (subscription_id, 0)
    );

    publish(&mut publication, 100, 1);
    let expected = publication.position();
    let counter_id = {
        let mut id = None;
        wait(|| {
            id = find_position_counter(&aeron, 0);
            id.is_some()
        });
        id.unwrap()
    };
    let counters = aeron.counters_reader();
    wait(|| counters.counter_value(counter_id).unwrap() == expected);
    assert!(counters
        .counter_label(counter_id)
        .unwrap()
        .starts_with(&format!(
            "rec-pos: 0 {} 100 aeron:ipc?alias=rec - archiveId={}",
            publication.session_id(),
            archive.archive_id()
        )));
    let position = client.call(|s, c| {
        Message::RecordingPositionRequest(RecordingPositionRequest {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
        })
    });
    assert_eq!(position.relevant_id, expected);

    // Closing the publication ends the image: STOP with the stop position (Req 17.3).
    let session_id = publication.session_id();
    drop(publication);
    let stopped = client.signal(0, RecordingSignal::Stop);
    assert_eq!(stopped.position, expected);
    wait(|| find_position_counter(&aeron, 0).is_none());

    // Segment file `0-0.rec` holds the frames at their stream positions (Req 17.2).
    let segment = env.archive_dir.join(segment_file_name(0, 0));
    let bytes = std::fs::read(&segment).unwrap();
    assert_eq!(bytes.len(), 256 * 1024);
    assert_eq!(i32::from_le_bytes(bytes[0..4].try_into().unwrap()), 40);
    assert_eq!(
        i32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        session_id
    );
    assert_eq!(&bytes[32..34], &[1, 0]);
    assert_eq!(&bytes[64 * 99 + 32..64 * 99 + 34], &[1, 99]);

    // Extend the stopped recording from its stop position (Req 17.4).
    let term_id = 0x1000;
    let extension_channel = format!(
        "aeron:ipc?alias=rec|term-length=64k|init-term-id={term_id}|term-id={term_id}|term-offset={expected}|session-id={}",
        session_id + 1
    );
    let extend = client.call(|s, c| {
        Message::ExtendRecordingRequest2(ExtendRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
            stream_id: 100,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: CHANNEL.into(),
        })
    });
    // The original subscription still records the stream: the extension is refused until it stops.
    assert_eq!(extend.code, ControlResponseCode::Error, "{extend:?}");
    let stop = client.call(|s, c| {
        Message::StopRecordingRequest(StopRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            stream_id: 100,
            channel: CHANNEL.into(),
        })
    });
    assert_eq!(stop.code, ControlResponseCode::Ok);
    let unknown = client.call(|s, c| {
        Message::StopRecordingRequest(StopRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            stream_id: 100,
            channel: CHANNEL.into(),
        })
    });
    assert_eq!(unknown.code, ControlResponseCode::Error);

    let extend = client.call(|s, c| {
        Message::ExtendRecordingRequest2(ExtendRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            recording_id: 0,
            stream_id: 100,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: CHANNEL.into(),
        })
    });
    assert_eq!(extend.code, ControlResponseCode::Ok, "{extend:?}");
    // Recording 0 started at initial term id of the first publication; reuse it.
    // The catalog file holds recording 0's initial term id at body offset 56.
    let descriptor_initial_term_id = {
        let raw = std::fs::read(env.archive_dir.join("archive.catalog")).unwrap();
        i32::from_le_bytes(raw[64 + 56..64 + 60].try_into().unwrap())
    };
    let extension_channel = extension_channel.replace(
        &format!("init-term-id={term_id}|term-id={term_id}"),
        &format!(
            "init-term-id={descriptor_initial_term_id}|term-id={}",
            descriptor_initial_term_id + (expected >> 16) as i32
        ),
    );
    let mut publication = aeron
        .add_exclusive_publication(&extension_channel, 100)
        .unwrap();
    let extended = client.signal(0, RecordingSignal::Extend);
    assert_eq!(extended.position, expected);
    publish(&mut publication, 10, 2);
    let new_stop = publication.position();
    drop(publication);
    let stopped = client.signal(0, RecordingSignal::Stop);
    assert_eq!(stopped.position, new_stop);
    let bytes = std::fs::read(&segment).unwrap();
    assert_eq!(
        &bytes[expected as usize + 32..expected as usize + 34],
        &[2, 0]
    );

    // Auto-stop removed the extension's subscription.
    let listed = client.call(|s, c| {
        Message::ListRecordingSubscriptionsRequest(ListRecordingSubscriptionsRequest {
            control_session_id: s,
            correlation_id: c,
            pseudo_index: 0,
            subscription_count: 10,
            apply_stream_id: BooleanType::False,
            stream_id: 0,
            channel: String::new(),
        })
    });
    assert_eq!(listed.code, ControlResponseCode::SubscriptionUnknown);
}
