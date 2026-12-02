//! Replication byte equality (Property 16, Req 21.5).

mod common;

use std::cell::RefCell;
use std::net::UdpSocket;
use std::path::Path;

use aeron_archive::segment::{segment_file_base_position, segment_file_name};
use aeron_archive::{Archive, Catalog, RecordingDescriptorEntry};
use aeron_client::OfferResult;
use aeron_sbe::archive::{
    BooleanType, ControlResponseCode, Message, RecordingSignal, ReplicateRequest2, SourceLocation,
    StartRecordingRequest2,
};
use common::{wait, Env, RawClient};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn descriptor(dir: &Path, recording_id: i64) -> RecordingDescriptorEntry {
    Catalog::open(dir, aeron_archive::catalog::DEFAULT_CAPACITY, None, 0)
        .unwrap()
        .descriptor(recording_id)
        .unwrap()
}

/// Recorded bytes over `[start, stop)` from the segment files.
fn recorded_bytes(dir: &Path, d: &RecordingDescriptorEntry) -> Vec<u8> {
    let mut out = Vec::new();
    let mut position = d.start_position;
    while position < d.stop_position {
        let base = segment_file_base_position(
            d.start_position,
            position,
            d.term_buffer_length as usize,
            d.segment_file_length as usize,
        );
        let bytes = std::fs::read(dir.join(segment_file_name(d.recording_id, base))).unwrap();
        let start = (position - base) as usize;
        let end = ((d.stop_position - base) as usize).min(bytes.len());
        out.extend_from_slice(&bytes[start..end]);
        position = base + end as i64;
    }
    out
}

#[test]
fn replication_byte_equality() {
    // Feature: aeron-rust-port, Property 16: For all stopped source Recordings, the destination Recording after replication completes has byte content equal to the source Recording over the same position range.
    let src_env = Env::new("repl-props-src");
    let mut src_ctx = src_env.archive_context();
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", free_port());
    src_ctx.control_channel = Some(control_channel.clone());
    let _src_archive = Archive::launch(src_ctx).unwrap();
    let src_aeron = src_env.client();
    let src_client = RefCell::new(RawClient::open(&src_aeron, 20));
    src_client.borrow_mut().connect();

    let dst_env = Env::new("repl-props-dst");
    let _dst_archive = dst_env.archive();
    let dst_aeron = dst_env.client();
    let dst_client = RefCell::new(RawClient::open(&dst_aeron, 20));
    dst_client.borrow_mut().connect();
    let case = RefCell::new(0i32);

    let mut runner = TestRunner::new(Config {
        cases: 100,
        max_shrink_iters: 16,
        failure_persistence: None,
        ..Config::default()
    });
    // Message lengths (fragmented above the MTU) and the publication's starting term offset
    // (frame aligned), so recordings start mid-term as well as at 0.
    let strategy = (
        prop::collection::vec(0usize..3000, 1..30),
        (0i32..64).prop_map(|frames| frames * 32),
    );
    runner
        .run(&strategy, |(lengths, term_offset)| {
            let mut src = src_client.borrow_mut();
            let mut dst = dst_client.borrow_mut();
            let n = {
                let mut c = case.borrow_mut();
                *c += 1;
                *c
            };
            let stream_id = 4000 + n;
            let channel = format!("aeron:ipc?alias=prop{n}");
            let r = src.call(|s, c| {
                Message::StartRecordingRequest2(StartRecordingRequest2 {
                    control_session_id: s,
                    correlation_id: c,
                    stream_id,
                    source_location: SourceLocation::Local,
                    auto_stop: BooleanType::True,
                    channel: channel.clone(),
                })
            });
            prop_assert_eq!(r.code, ControlResponseCode::Ok);
            let mut publication = src_aeron
                .add_exclusive_publication(
                    &format!(
                        "{channel}|term-length=64k|init-term-id=3|term-id=3|term-offset={term_offset}"
                    ),
                    stream_id,
                )
                .unwrap();
            let src_id = src.any_signal(RecordingSignal::Start).recording_id;
            for (i, length) in lengths.iter().enumerate() {
                let m: Vec<u8> = (0..*length).map(|j| (i * 13 + j) as u8).collect();
                wait(|| matches!(publication.offer(&m).unwrap(), OfferResult::Position(_)));
            }
            let stop = publication.position();
            drop(publication);
            prop_assert_eq!(src.signal(src_id, RecordingSignal::Stop).position, stop);

            let r = dst.call(|s, c| {
                Message::ReplicateRequest2(ReplicateRequest2 {
                    control_session_id: s,
                    correlation_id: c,
                    src_recording_id: src_id,
                    dst_recording_id: -1,
                    stop_position: -1,
                    channel_tag_id: -1,
                    subscription_tag_id: -1,
                    src_control_stream_id: 10,
                    file_io_max_length: -1,
                    replication_session_id: -1,
                    src_control_channel: control_channel.clone(),
                    live_destination: String::new(),
                    replication_channel: String::new(),
                    encoded_credentials: Vec::new(),
                    src_response_channel: String::new(),
                })
            });
            prop_assert_eq!(r.code, ControlResponseCode::Ok);
            let replication_id = r.relevant_id;
            let stopped = match dst.expect(|m| {
                matches!(m, Message::RecordingSignalEvent(e)
                    if e.correlation_id == replication_id && e.signal == RecordingSignal::Stop)
            }) {
                Message::RecordingSignalEvent(e) => e,
                _ => unreachable!(),
            };
            prop_assert_eq!(stopped.position, stop);

            let s = descriptor(&src_env.archive_dir, src_id);
            let d = descriptor(&dst_env.archive_dir, stopped.recording_id);
            prop_assert_eq!(
                (d.start_position, d.stop_position),
                (s.start_position, s.stop_position)
            );
            if recorded_bytes(&dst_env.archive_dir, &d) != recorded_bytes(&src_env.archive_dir, &s)
            {
                return Err(TestCaseError::fail("destination bytes differ from source"));
            }
            Ok(())
        })
        .unwrap();
}
