//! Byte-for-byte parity with messages encoded by the upstream Java codecs
//! (`interop/fixtures/sbe`, regenerate with `generate.sh`), Req 16.1, 16.2.

use std::path::PathBuf;

use aeron_sbe::{archive, cluster};

fn fixture(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../interop/fixtures/sbe")
        .join(format!("{name}.bin"));
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

const ARCHIVE_VERSION: i32 = (1 << 16) | (2 << 8) | 3;

fn check<M: PartialEq + std::fmt::Debug>(
    name: &str,
    message: &M,
    encode: impl Fn(&M) -> Vec<u8>,
    decode: impl Fn(&[u8]) -> M,
) {
    let bytes = fixture(name);
    assert_eq!(
        encode(message),
        bytes,
        "{name}: Rust encoding differs from Java"
    );
    assert_eq!(
        &decode(&bytes),
        message,
        "{name}: decoding the Java bytes differs"
    );
}

#[test]
fn archive_messages_match_upstream() {
    check(
        "control_response",
        &archive::ControlResponse {
            control_session_id: 7,
            correlation_id: 42,
            relevant_id: -1,
            code: archive::ControlResponseCode::Error,
            version: ARCHIVE_VERSION,
            error_message: "no such recording".into(),
        },
        |m| m.to_bytes().unwrap(),
        |b| archive::ControlResponse::decode(b).unwrap(),
    );
    check(
        "recording_descriptor",
        &archive::RecordingDescriptor {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            start_timestamp: 1_700_000_000_000,
            stop_timestamp: 1_700_000_001_000,
            start_position: 0,
            stop_position: 65536,
            initial_term_id: 5,
            segment_file_length: 128 * 1024 * 1024,
            term_buffer_length: 64 * 1024,
            mtu_length: 1408,
            session_id: -123,
            stream_id: 1001,
            stripped_channel: "aeron:udp?endpoint=localhost:40123".into(),
            original_channel: "aeron:udp?endpoint=localhost:40123|alias=x".into(),
            source_identity: "127.0.0.1:54321".into(),
        },
        |m| m.to_bytes().unwrap(),
        |b| archive::RecordingDescriptor::decode(b).unwrap(),
    );
    check(
        "auth_connect_request",
        &archive::AuthConnectRequest {
            correlation_id: 99,
            response_stream_id: 20,
            version: ARCHIVE_VERSION,
            response_channel: "aeron:ipc".into(),
            encoded_credentials: vec![1, 2, 3],
            client_info: "rust-interop".into(),
        },
        |m| m.to_bytes().unwrap(),
        |b| archive::AuthConnectRequest::decode(b).unwrap(),
    );
}

#[test]
fn cluster_messages_with_groups_match_upstream() {
    let member = |i: i64| cluster::ClusterMembersExtendedResponseActiveMembers {
        leadership_term_id: 10 + i,
        log_position: 1000 + i,
        time_of_last_append_ns: 2000 + i,
        member_id: i as i32,
        ingress_endpoint: format!("in{i}"),
        consensus_endpoint: format!("co{i}"),
        log_endpoint: format!("lo{i}"),
        catchup_endpoint: format!("ca{i}"),
        archive_endpoint: format!("ar{i}"),
    };
    check(
        "cluster_members_extended_response",
        &cluster::ClusterMembersExtendedResponse {
            correlation_id: 5,
            current_time_ns: 123_456_789,
            leader_member_id: 1,
            member_id: 2,
            active_members: vec![member(0), member(1)],
            passive_members: vec![],
        },
        |m| m.to_bytes().unwrap(),
        |b| cluster::ClusterMembersExtendedResponse::decode(b).unwrap(),
    );
    check(
        "session_event",
        &cluster::SessionEvent {
            cluster_session_id: 77,
            correlation_id: 88,
            leadership_term_id: 3,
            leader_member_id: 0,
            code: cluster::EventCode::Ok,
            version: 2,
            leader_heartbeat_timeout_ns: 10_000_000_000,
            detail: String::new(),
        },
        |m| m.to_bytes().unwrap(),
        |b| cluster::SessionEvent::decode(b).unwrap(),
    );
}
