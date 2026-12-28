//! Archive start after an unclean shutdown: recordings left without a stop position are
//! repaired before any control request is served, and can then be replayed, extended and
//! replicated into (archive-unclean-stop-recovery, Req 1-3).

mod common;

use std::net::UdpSocket;
use std::time::{Duration, Instant};

use aeron_archive::segment::list_segments;
use aeron_archive::{Archive, Catalog};
use aeron_client::{Aeron, ExclusivePublication, FragmentAssembler, Header, Subscription};
use aeron_protocol::frame::frame_type;
use aeron_sbe::archive::{
    BooleanType, ControlResponse, ControlResponseCode, ExtendRecordingRequest2,
    ListRecordingRequest, Message, RecordingDescriptor, RecordingSignal, RecordingSignalEvent,
    ReplayRequest, ReplicateRequest2, SourceLocation, StartRecordingRequest2, StopPositionRequest,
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

#[test]
fn repaired_recording_can_be_extended() {
    let env = Env::new("unclean-extend");
    let aeron = env.client();
    let count = 40;
    let (recording_id, clean_stop) = {
        let _archive = env.archive();
        let mut client = connect(&aeron, 20);
        record(&aeron, &mut client, count)
    };
    force_unstopped(&env.archive_dir, &[recording_id]);

    let _archive = env.archive();
    let mut client = connect(&aeron, 21);
    let descriptor = list(&mut client, recording_id);
    assert_eq!(descriptor.stop_position, clean_stop);
    let r = client.call(|s, c| {
        Message::ExtendRecordingRequest2(ExtendRecordingRequest2 {
            control_session_id: s,
            correlation_id: c,
            recording_id,
            stream_id: STREAM,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: CHANNEL.into(),
        })
    });
    assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");

    // Continue the stream from the recovered stop position.
    let initial_term_id = descriptor.initial_term_id;
    let channel = format!(
        "{CHANNEL}|term-length=64k|init-term-id={initial_term_id}|term-id={}|term-offset={}|session-id={}",
        initial_term_id + (clean_stop >> 16) as i32,
        clean_stop & 0xFFFF,
        descriptor.session_id + 1
    );
    let mut publication = aeron.add_exclusive_publication(&channel, STREAM).unwrap();
    assert_eq!(
        client
            .signal(recording_id, RecordingSignal::Extend)
            .position,
        clean_stop
    );
    let new_stop = publish(&mut publication, count..count + 30);
    drop(publication);
    assert_eq!(
        client.signal(recording_id, RecordingSignal::Stop).position,
        new_stop
    );

    let expected: Vec<Vec<u8>> = (0..count + 30).map(message).collect();
    assert_eq!(
        replay_all(&aeron, &mut client, recording_id, count + 30),
        expected
    );
}

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn replicate(
    client: &mut RawClient,
    src_control_channel: &str,
    src_recording_id: i64,
    dst_recording_id: i64,
    stop_position: i64,
) -> ControlResponse {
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
            src_control_channel: src_control_channel.into(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        })
    })
}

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

#[test]
fn repaired_recording_can_be_replicated_into() {
    // Source archive with a UDP control channel and a stopped recording.
    let src = Env::new("unclean-repl-src");
    let mut src_ctx = src.archive_context();
    let src_control = format!("aeron:udp?endpoint=localhost:{}", free_port());
    src_ctx.control_channel = Some(src_control.clone());
    let _src_archive = Archive::launch(src_ctx).unwrap();
    let src_aeron = src.client();
    let mut src_client = connect(&src_aeron, 20);
    let count = 60;
    let (src_id, src_stop) = record(&src_aeron, &mut src_client, count);

    // The destination replicates part of it, then is stopped uncleanly.
    let dst = Env::new("unclean-repl-dst");
    let dst_aeron = dst.client();
    let (dst_id, partial) = {
        let _archive = dst.archive();
        let mut client = connect(&dst_aeron, 20);
        let half = list(&mut src_client, src_id).start_position + src_stop / 2;
        let half = half - half % 32;
        let ok = replicate(&mut client, &src_control, src_id, -1, half);
        assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
        let id = signal_for(&mut client, ok.relevant_id, RecordingSignal::Replicate).recording_id;
        signal_for(&mut client, ok.relevant_id, RecordingSignal::ReplicateEnd);
        let stopped = signal_for(&mut client, ok.relevant_id, RecordingSignal::Stop);
        (id, stopped.position)
    };
    force_unstopped(&dst.archive_dir, &[dst_id]);

    let _archive = dst.archive();
    let mut client = connect(&dst_aeron, 21);
    assert_eq!(stop_position(&mut client, dst_id), partial);
    let ok = replicate(&mut client, &src_control, src_id, dst_id, -1);
    assert_eq!(ok.code, ControlResponseCode::Ok, "{ok:?}");
    let sync = signal_for(&mut client, ok.relevant_id, RecordingSignal::Sync);
    assert_eq!(sync.position, src_stop);
    signal_for(&mut client, ok.relevant_id, RecordingSignal::ReplicateEnd);
    assert_eq!(stop_position(&mut client, dst_id), src_stop);

    let expected: Vec<Vec<u8>> = (0..count).map(message).collect();
    assert_eq!(replay_all(&dst_aeron, &mut client, dst_id, count), expected);
}

#[test]
fn launch_fails_on_an_incomplete_last_fragment_and_keeps_it() {
    const PAGE: usize = 4096;
    let env = Env::new("unclean-torn");
    let aeron = env.client();
    let count = 20;
    let (recording_id, clean_stop) = {
        let _archive = env.archive();
        let mut client = connect(&aeron, 20);
        record(&aeron, &mut client, count)
    };
    force_unstopped(&env.archive_dir, &[recording_id]);

    // A fragment after the last complete frame: only its first page reached the disk.
    let (base, path) = list_segments(&env.archive_dir, recording_id)
        .unwrap()
        .pop()
        .unwrap();
    let offset = (clean_stop - base) as usize;
    let first_page_end = (offset / PAGE + 1) * PAGE;
    let length = first_page_end - offset + PAGE;
    let mut bytes = std::fs::read(&path).unwrap();
    assert!(offset + length <= bytes.len());
    bytes[offset..first_page_end].fill(0x5A);
    bytes[offset..offset + 4].copy_from_slice(&(length as i32).to_le_bytes());
    bytes[offset + 6..offset + 8].copy_from_slice(&frame_type::DATA.to_le_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let err = match Archive::launch(env.archive_context()) {
        Ok(_) => panic!("archive started with an incomplete last fragment"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains(&format!("recording {recording_id}")), "{err}");
    assert!(err.contains(&path.display().to_string()), "{err}");
    assert!(err.contains("ArchiveTool verify"), "{err}");
    // It may be data: neither the segment nor the catalog entry was touched.
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(catalog_stop_position(&env, recording_id), NULL_POSITION);
}
