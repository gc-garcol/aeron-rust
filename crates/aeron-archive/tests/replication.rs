//! Replication between two archives on two drivers: new and existing destination
//! recordings, stop position, live merge, stop replication and errors (Req 21.1-21.4).

mod common;

use std::net::UdpSocket;
use std::path::Path;
use std::time::{Duration, Instant};

use aeron_archive::segment::{segment_file_base_position, segment_file_name};
use aeron_archive::{Archive, RecordingDescriptorEntry};
use aeron_client::{Aeron, ExclusivePublication, OfferResult};
use aeron_sbe::archive::{
    BooleanType, ControlResponseCode, Message, RecordingSignal, RecordingSignalEvent,
    ReplicateRequest2, SourceLocation, StartRecordingRequest2, StopRecordingRequest,
    StopReplicationRequest,
};
use common::{wait, Env, RawClient};

const SRC_STREAM: i32 = 3001;

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Source side: driver, archive with a UDP control channel, client.
struct Source {
    env: Env,
    archive: Archive,
    control_channel: String,
}

fn source(name: &str) -> Source {
    let env = Env::new(name);
    let mut ctx = env.archive_context();
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    ctx.control_channel = Some(control_channel.clone());
    let archive = Archive::launch(ctx).unwrap();
    Source {
        env,
        archive,
        control_channel,
    }
}

fn message(i: usize) -> Vec<u8> {
    let length = 16 + (i * 131) % 2000;
    (0..length).map(|j| (i * 7 + j) as u8).collect()
}

/// Publishes messages `range`; returns the position after each one.
fn publish_positions(
    publication: &mut ExclusivePublication,
    range: std::ops::Range<usize>,
) -> Vec<i64> {
    range
        .map(|i| {
            let m = message(i);
            wait(|| matches!(publication.offer(&m).unwrap(), OfferResult::Position(_)));
            publication.position()
        })
        .collect()
}

fn publish(publication: &mut ExclusivePublication, range: std::ops::Range<usize>) -> i64 {
    publish_positions(publication, range);
    publication.position()
}

/// Records `count` messages over IPC on the source; returns the recording id and the
/// position after each message.
fn record_stopped(aeron: &Aeron, client: &mut RawClient, count: usize) -> (i64, Vec<i64>) {
    let channel = "aeron:ipc?alias=repl-src";
    let r = client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id: SRC_STREAM,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: channel.into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
    let mut publication = aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), SRC_STREAM)
        .unwrap();
    let recording_id = client.any_signal(RecordingSignal::Start).recording_id;
    let positions = publish_positions(&mut publication, 0..count);
    drop(publication);
    assert_eq!(
        client.signal(recording_id, RecordingSignal::Stop).position,
        positions[count - 1]
    );
    (recording_id, positions)
}

fn replicate(
    client: &mut RawClient,
    src: &Source,
    src_recording_id: i64,
    dst_recording_id: i64,
    stop_position: i64,
    live_destination: &str,
) -> aeron_sbe::archive::ControlResponse {
    let control = src.control_channel.clone();
    client.call(|s, c| {
        Message::ReplicateRequest2(ReplicateRequest2 {
            control_session_id: s,
            correlation_id: c,
            src_recording_id,
            dst_recording_id,
            stop_position,
            channel_tag_id: -1,
            subscription_tag_id: -1,
            src_control_stream_id: 10,
            file_io_max_length: -1,
            replication_session_id: -1,
            src_control_channel: control,
            live_destination: live_destination.into(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        })
    })
}

/// Next signal for the replication `replication_id`.
fn signal_for(
    client: &mut RawClient,
    replication_id: i64,
    signal: RecordingSignal,
) -> RecordingSignalEvent {
    match client.expect(|m| {
        matches!(m, Message::RecordingSignalEvent(e) if e.correlation_id == replication_id && e.signal == signal)
    }) {
        Message::RecordingSignalEvent(e) => e,
        _ => unreachable!(),
    }
}

/// Recorded bytes of `recording_id` over `[from, to)` read from the segment files.
fn recorded_bytes(dir: &Path, d: &RecordingDescriptorEntry, from: i64, to: i64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut position = from;
    while position < to {
        let base = segment_file_base_position(
            d.start_position,
            position,
            d.term_buffer_length as usize,
            d.segment_file_length as usize,
        );
        let bytes = std::fs::read(dir.join(segment_file_name(d.recording_id, base))).unwrap();
        let start = (position - base) as usize;
        let end = ((to - base) as usize).min(bytes.len());
        out.extend_from_slice(&bytes[start..end]);
        position = base + end as i64;
    }
    out
}

fn descriptor(dir: &Path, recording_id: i64) -> RecordingDescriptorEntry {
    let catalog =
        aeron_archive::Catalog::open(dir, aeron_archive::catalog::DEFAULT_CAPACITY, None, 0)
            .unwrap();
    catalog.descriptor(recording_id).unwrap()
}

#[test]
fn replicates_stopped_recording_into_new_and_existing_recordings() {
    let src = source("repl-src");
    let src_aeron = src.env.client();
    let mut src_client = RawClient::open(&src_aeron, 20);
    src_client.connect();
    let (src_id, positions) = record_stopped(&src_aeron, &mut src_client, 300);
    let src_stop = positions[299];
    assert!(src_stop > 256 * 1024, "spans segments");

    let dst = Env::new("repl-dst");
    let dst_archive = dst.archive();
    let dst_aeron = dst.client();
    let mut client = RawClient::open(&dst_aeron, 20);
    client.connect();

    // Up to a stop position first (Req 21.3): a new destination recording.
    let half = positions[99];
    let ok = replicate(&mut client, &src, src_id, -1, half, "");
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let replication_id = ok.relevant_id;
    let replicate_signal = signal_for(&mut client, replication_id, RecordingSignal::Replicate);
    let dst_id = replicate_signal.recording_id;
    assert_eq!(replicate_signal.position, 0);
    signal_for(&mut client, replication_id, RecordingSignal::Extend);
    signal_for(&mut client, replication_id, RecordingSignal::ReplicateEnd);
    let stopped = signal_for(&mut client, replication_id, RecordingSignal::Stop);
    assert_eq!(stopped.recording_id, dst_id);
    assert_eq!(stopped.position, half);

    // Then the rest into the same destination recording (extend existing).
    let ok = replicate(&mut client, &src, src_id, dst_id, -1, "");
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let replication_id = ok.relevant_id;
    signal_for(&mut client, replication_id, RecordingSignal::Extend);
    let sync = signal_for(&mut client, replication_id, RecordingSignal::Sync);
    assert_eq!(sync.position, src_stop);
    signal_for(&mut client, replication_id, RecordingSignal::ReplicateEnd);
    let stopped = signal_for(&mut client, replication_id, RecordingSignal::Stop);
    assert_eq!(stopped.position, src_stop);

    // Byte equality over the whole range (Req 21.5).
    let s = descriptor(&src.env.archive_dir, src_id);
    let d = descriptor(&dst.archive_dir, dst_id);
    assert_eq!(
        (d.start_position, d.stop_position),
        (s.start_position, s.stop_position)
    );
    assert_eq!(d.stream_id, s.stream_id);
    assert_eq!(
        recorded_bytes(&dst.archive_dir, &d, d.start_position, d.stop_position),
        recorded_bytes(&src.env.archive_dir, &s, s.start_position, s.stop_position)
    );

    // Already in sync: SYNC straight away.
    let ok = replicate(&mut client, &src, src_id, dst_id, -1, "");
    assert_eq!(ok.code, ControlResponseCode::Ok);
    signal_for(&mut client, ok.relevant_id, RecordingSignal::Sync);
    signal_for(&mut client, ok.relevant_id, RecordingSignal::ReplicateEnd);

    drop(dst_archive);
    drop(src.archive);
}

#[test]
fn replication_errors_and_stop() {
    let src = source("repl-err-src");
    let src_aeron = src.env.client();
    let mut src_client = RawClient::open(&src_aeron, 20);
    src_client.connect();

    let dst = Env::new("repl-err-dst");
    let _dst_archive = dst.archive();
    let dst_aeron = dst.client();
    let mut client = RawClient::open(&dst_aeron, 20);
    client.connect();

    // Unknown destination recording: immediate error.
    let r = replicate(&mut client, &src, 0, 42, -1, "");
    assert_eq!((r.code, r.relevant_id), (ControlResponseCode::Error, 5));

    // Unknown source recording: error for the replication id, then REPLICATE_END.
    let ok = replicate(&mut client, &src, 77, -1, -1, "");
    assert_eq!(ok.code, ControlResponseCode::Ok);
    let error = client.response(ok.relevant_id);
    assert_eq!(
        (error.code, error.relevant_id),
        (ControlResponseCode::Error, 5),
        "{error:?}"
    );
    signal_for(&mut client, ok.relevant_id, RecordingSignal::ReplicateEnd);

    // Stop an active (live-following) replication of an active source recording.
    let channel = "aeron:ipc?alias=repl-live";
    let r = src_client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id: SRC_STREAM,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::False,
            channel: channel.into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok);
    let mut publication = src_aeron
        .add_exclusive_publication(&format!("{channel}|term-length=64k"), SRC_STREAM)
        .unwrap();
    let src_id = src_client.any_signal(RecordingSignal::Start).recording_id;
    publish(&mut publication, 0..20);
    let ok = replicate(&mut client, &src, src_id, -1, -1, "");
    assert_eq!(ok.code, ControlResponseCode::Ok);
    let replication_id = ok.relevant_id;
    let dst_id = signal_for(&mut client, replication_id, RecordingSignal::Replicate).recording_id;
    signal_for(&mut client, replication_id, RecordingSignal::Extend);
    let stop = client.call(|s, c| {
        Message::StopReplicationRequest(StopReplicationRequest {
            control_session_id: s,
            correlation_id: c,
            replication_id,
        })
    });
    assert_eq!(stop.code, ControlResponseCode::Ok);
    signal_for(&mut client, replication_id, RecordingSignal::ReplicateEnd);
    let stopped = signal_for(&mut client, replication_id, RecordingSignal::Stop);
    assert_eq!(stopped.recording_id, dst_id);
    let unknown = client.call(|s, c| {
        Message::StopReplicationRequest(StopReplicationRequest {
            control_session_id: s,
            correlation_id: c,
            replication_id,
        })
    });
    assert_eq!(
        (unknown.code, unknown.relevant_id),
        (ControlResponseCode::Error, 12)
    );
    let r = src_client.call(|s, c| {
        Message::StopRecordingRequest(StopRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            stream_id: SRC_STREAM,
            channel: channel.into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok);
}

#[test]
fn live_replication_merges_onto_the_live_stream() {
    let src = source("repl-live-src");
    let src_aeron = src.env.client();
    let mut src_client = RawClient::open(&src_aeron, 20);
    src_client.connect();

    // The live stream: a dynamic MDC publication recorded remotely by the source archive.
    let control = format!("localhost:{}", free_port());
    let src_endpoint = format!("localhost:{}", free_port());
    let record_channel = format!("aeron:udp?endpoint={src_endpoint}|control={control}");
    let r = src_client.call(|s, c| {
        Message::StartRecordingRequest2(StartRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            stream_id: SRC_STREAM,
            source_location: SourceLocation::Remote,
            auto_stop: BooleanType::False,
            channel: record_channel.clone(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
    let mut publication = src_aeron
        .add_exclusive_publication(
            &format!("aeron:udp?control={control}|control-mode=dynamic|term-length=64k"),
            SRC_STREAM,
        )
        .unwrap();
    let src_id = src_client.any_signal(RecordingSignal::Start).recording_id;
    let mut next = 0;
    let mut publish_some = |publication: &mut ExclusivePublication, n: usize| {
        let p = publish(publication, next..next + n);
        next += n;
        p
    };
    publish_some(&mut publication, 50);

    let dst = Env::new("repl-live-dst");
    let _dst_archive = dst.archive();
    let dst_aeron = dst.client();
    let mut client = RawClient::open(&dst_aeron, 20);
    client.connect();
    let live = format!(
        "aeron:udp?endpoint=localhost:{}|control={control}",
        free_port()
    );
    let ok = replicate(&mut client, &src, src_id, -1, -1, &live);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let replication_id = ok.relevant_id;
    let dst_id = signal_for(&mut client, replication_id, RecordingSignal::Replicate).recording_id;

    // Keep publishing while the replication catches up and merges (Req 21.2).
    let deadline = Instant::now() + Duration::from_secs(20);
    let merge = loop {
        publish_some(&mut publication, 1);
        if let Some(Message::RecordingSignalEvent(e)) = client.try_expect(|m| {
            matches!(m, Message::RecordingSignalEvent(e) if e.correlation_id == replication_id && e.signal == RecordingSignal::Merge)
        }) {
            break e;
        }
        assert!(Instant::now() < deadline, "no MERGE signal");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(merge.recording_id, dst_id);
    signal_for(&mut client, replication_id, RecordingSignal::ReplicateEnd);

    // After the merge the destination keeps recording from the live stream alone.
    let last = publish_some(&mut publication, 30);
    let src_reader = |aeron: &Aeron, client: &mut RawClient, id: i64| -> i64 {
        let _ = aeron;
        client
            .call(|s, c| {
                Message::RecordingPositionRequest(aeron_sbe::archive::RecordingPositionRequest {
                    control_session_id: s,
                    correlation_id: c,
                    recording_id: id,
                })
            })
            .relevant_id
    };
    wait(|| src_reader(&src_aeron, &mut src_client, src_id) == last);
    wait(|| src_reader(&dst_aeron, &mut client, dst_id) == last);

    let r = src_client.call(|s, c| {
        Message::StopRecordingRequest(StopRecordingRequest {
            control_session_id: s,
            correlation_id: c,
            stream_id: SRC_STREAM,
            channel: record_channel.clone(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok);
    drop(publication);
    let dst_stop = signal_for(&mut client, replication_id, RecordingSignal::Stop).position;
    assert_eq!(dst_stop, last);

    let s = descriptor(&src.env.archive_dir, src_id);
    let d = descriptor(&dst.archive_dir, dst_id);
    assert_eq!(
        recorded_bytes(&dst.archive_dir, &d, d.start_position, last),
        recorded_bytes(&src.env.archive_dir, &s, s.start_position, last)
    );
}
