//! Frame decode errors and upstream fixtures (Req 5.3, 5.4, 5.5, 5.9).

use std::collections::HashMap;
use std::path::PathBuf;

use aeron_protocol::frame::*;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../interop/fixtures/frames")
}

/// Loads `<name>.bin` and the key=value pairs of `<name>.expected`.
fn fixture(name: &str) -> (Vec<u8>, HashMap<String, String>) {
    let dir = fixtures_dir();
    let bytes = std::fs::read(dir.join(format!("{name}.bin"))).expect("fixture .bin");
    let text =
        std::fs::read_to_string(dir.join(format!("{name}.expected"))).expect("fixture .expected");
    let expected = text
        .lines()
        .filter(|l| !l.starts_with('#') && !l.is_empty())
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    (bytes, expected)
}

fn get<T: std::str::FromStr>(expected: &HashMap<String, String>, key: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    expected
        .get(key)
        .unwrap_or_else(|| panic!("missing key {key}"))
        .parse()
        .unwrap_or_else(|e| panic!("bad value for {key}: {e:?}"))
}

fn assert_common(frame: &Frame, expected: &HashMap<String, String>) {
    let (frame_length, version, flags) = frame.common_header();
    assert_eq!(frame_length, get::<i32>(expected, "frame_length"));
    assert_eq!(version as i16, get::<i16>(expected, "version"));
    assert_eq!(flags as i16, get::<i16>(expected, "flags"));
    assert_eq!(frame.frame_type() as i32, get::<i32>(expected, "type"));
}

/// Decodes a fixture, checks it re-encodes to identical bytes and returns the frame.
fn decode_fixture(name: &str) -> (Frame, HashMap<String, String>) {
    let (bytes, expected) = fixture(name);
    let (frame, consumed) = FrameCodec::decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(consumed, bytes.len(), "{name}: consumed length");
    assert_eq!(
        FrameCodec::to_bytes(&frame),
        bytes,
        "{name}: re-encoding differs from upstream bytes"
    );
    assert_common(&frame, &expected);
    (frame, expected)
}

#[test]
fn upstream_data_fixture() {
    let (frame, e) = decode_fixture("data");
    let Frame::Data { header, payload } = frame else {
        panic!("not DATA")
    };
    assert_eq!(header.term_offset, get::<i32>(&e, "term_offset"));
    assert_eq!(header.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(header.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(header.term_id, get::<i32>(&e, "term_id"));
    assert_eq!(header.reserved_value, get::<i64>(&e, "reserved_value"));
    assert_eq!(payload, e["payload"].as_bytes());
    assert_eq!(header.flags, data::BEGIN_AND_END_FLAGS);
}

#[test]
fn upstream_pad_fixture() {
    let (frame, e) = decode_fixture("pad");
    let Frame::Pad(header) = frame else {
        panic!("not PAD")
    };
    assert_eq!(header.term_offset, get::<i32>(&e, "term_offset"));
    assert_eq!(header.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(header.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(header.term_id, get::<i32>(&e, "term_id"));
}

#[test]
fn upstream_setup_fixture() {
    let (frame, e) = decode_fixture("setup");
    let Frame::Setup(h) = frame else {
        panic!("not SETUP")
    };
    assert_eq!(h.term_offset, get::<i32>(&e, "term_offset"));
    assert_eq!(h.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(h.initial_term_id, get::<i32>(&e, "initial_term_id"));
    assert_eq!(h.active_term_id, get::<i32>(&e, "active_term_id"));
    assert_eq!(h.term_length, get::<i32>(&e, "term_length"));
    assert_eq!(h.mtu, get::<i32>(&e, "mtu"));
    assert_eq!(h.ttl, get::<i32>(&e, "ttl"));
    assert_eq!(h.flags, setup::SEND_RESPONSE_SETUP_FLAG);
}

fn check_sm(h: &StatusMessage, e: &HashMap<String, String>) {
    assert_eq!(h.session_id, get::<i32>(e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(e, "stream_id"));
    assert_eq!(h.consumption_term_id, get::<i32>(e, "consumption_term_id"));
    assert_eq!(
        h.consumption_term_offset,
        get::<i32>(e, "consumption_term_offset")
    );
    assert_eq!(h.receiver_window, get::<i32>(e, "receiver_window"));
    assert_eq!(h.receiver_id, get::<i64>(e, "receiver_id"));
}

#[test]
fn upstream_status_message_fixtures() {
    let (frame, e) = decode_fixture("sm");
    let Frame::StatusMessage(h) = frame else {
        panic!("not SM")
    };
    check_sm(&h, &e);
    assert_eq!(h.group_tag(), None);
    assert_eq!(h.flags, status_message::SEND_SETUP_FLAG);

    let (frame, e) = decode_fixture("sm_gtag");
    let Frame::StatusMessage(h) = frame else {
        panic!("not SM")
    };
    check_sm(&h, &e);
    assert_eq!(h.group_tag(), Some(get::<i64>(&e, "group_tag")));
}

#[test]
fn upstream_nak_fixture() {
    let (frame, e) = decode_fixture("nak");
    let Frame::Nak(h) = frame else {
        panic!("not NAK")
    };
    assert_eq!(h.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(h.term_id, get::<i32>(&e, "term_id"));
    assert_eq!(h.term_offset, get::<i32>(&e, "term_offset"));
    assert_eq!(h.length, get::<i32>(&e, "length"));
}

#[test]
fn upstream_rttm_fixture() {
    let (frame, e) = decode_fixture("rttm");
    let Frame::Rttm(h) = frame else {
        panic!("not RTTM")
    };
    assert_eq!(h.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(h.echo_timestamp, get::<i64>(&e, "echo_timestamp"));
    assert_eq!(h.reception_delta, get::<i64>(&e, "reception_delta"));
    assert_eq!(h.receiver_id, get::<i64>(&e, "receiver_id"));
    assert_eq!(h.flags, rttm::REPLY_FLAG);
}

#[test]
fn upstream_error_fixture() {
    let (frame, e) = decode_fixture("err");
    let Frame::Error(h) = frame else {
        panic!("not ERR")
    };
    assert_eq!(h.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(h.receiver_id, get::<i64>(&e, "receiver_id"));
    assert_eq!(h.group_tag, get::<i64>(&e, "group_tag"));
    assert_eq!(h.error_code, get::<i32>(&e, "error_code"));
    assert_eq!(h.error_message, e["error_message"].as_bytes());
    assert_eq!(h.flags & error::HAS_GROUP_ID_FLAG, error::HAS_GROUP_ID_FLAG);
}

#[test]
fn upstream_response_setup_fixture() {
    let (frame, e) = decode_fixture("rsp_setup");
    let Frame::ResponseSetup(h) = frame else {
        panic!("not RSP_SETUP")
    };
    assert_eq!(h.session_id, get::<i32>(&e, "session_id"));
    assert_eq!(h.stream_id, get::<i32>(&e, "stream_id"));
    assert_eq!(h.response_session_id, get::<i32>(&e, "response_session_id"));
}

#[test]
fn upstream_resolution_fixture() {
    let (frame, e) = decode_fixture("res");
    let Frame::Resolution(h) = frame else {
        panic!("not RES")
    };
    assert_eq!(h.entries.len(), get::<usize>(&e, "entry_count"));
    let entry = &h.entries[0];
    assert_eq!(entry.res_type as i32, get::<i32>(&e, "entry0_res_type"));
    assert_eq!(entry.flags as i32, get::<i32>(&e, "entry0_flags"));
    assert_eq!(entry.udp_port as i32, get::<i32>(&e, "entry0_udp_port"));
    assert_eq!(entry.age_in_ms, get::<i32>(&e, "entry0_age_in_ms"));
    let address: Vec<String> = entry.address.iter().map(u8::to_string).collect();
    assert_eq!(address.join("."), e["entry0_address"]);
    assert_eq!(entry.name, e["entry0_name"].as_bytes());
}

#[test]
fn every_truncated_fixture_is_malformed() {
    for name in [
        "data",
        "setup",
        "sm",
        "sm_gtag",
        "nak",
        "rttm",
        "err",
        "rsp_setup",
        "res",
    ] {
        let (bytes, _) = fixture(name);
        for len in 0..bytes.len() {
            match FrameCodec::decode(&bytes[..len]) {
                Err(FrameError::Malformed(_)) => {}
                other => panic!("{name} truncated to {len}: expected Malformed, got {other:?}"),
            }
        }
    }
}

#[test]
fn short_datagram_is_malformed() {
    assert!(matches!(
        FrameCodec::decode(&[]),
        Err(FrameError::Malformed(_))
    ));
    assert!(matches!(
        FrameCodec::decode(&[0u8; 7]),
        Err(FrameError::Malformed(_))
    ));
    // A DATA common header without the rest of the data header.
    let mut bytes = vec![0u8; 16];
    bytes[0..4].copy_from_slice(&32i32.to_le_bytes());
    bytes[6] = frame_type::DATA as u8;
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));
}

#[test]
fn inconsistent_lengths_are_malformed() {
    let (mut bytes, _) = fixture("data");
    // frame_length beyond the datagram.
    bytes[0..4].copy_from_slice(&1000i32.to_le_bytes());
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));
    // Negative frame length.
    bytes[0..4].copy_from_slice(&(-1i32).to_le_bytes());
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));
    // Non-zero frame length shorter than the data header.
    bytes[0..4].copy_from_slice(&16i32.to_le_bytes());
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));

    // ERR message length past the frame.
    let (mut bytes, _) = fixture("err");
    bytes[error::ERROR_STRING_FIELD_OFFSET..error::HEADER_LENGTH]
        .copy_from_slice(&500i32.to_le_bytes());
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));

    // RES entry with an unknown resolution type.
    let (mut bytes, _) = fixture("res");
    bytes[MIN_HEADER_LENGTH] = 9;
    assert!(matches!(
        FrameCodec::decode(&bytes),
        Err(FrameError::Malformed(_))
    ));
}

#[test]
fn wrong_version_is_unsupported() {
    for name in ["data", "setup", "sm", "nak"] {
        let (mut bytes, _) = fixture(name);
        bytes[VERSION_FIELD_OFFSET] = 1;
        assert_eq!(
            FrameCodec::decode(&bytes),
            Err(FrameError::UnsupportedVersion(1))
        );
        bytes[VERSION_FIELD_OFFSET] = 0xFF;
        assert_eq!(
            FrameCodec::decode(&bytes),
            Err(FrameError::UnsupportedVersion(0xFF))
        );
    }
}

#[test]
fn unknown_frame_type_is_rejected() {
    let (mut bytes, _) = fixture("setup");
    for t in [
        0x0Cu16,
        0x7F,
        0x1234,
        frame_type::ATS_DATA,
        frame_type::ATS_SM,
        frame_type::ATS_SETUP,
        frame_type::EXT,
    ] {
        bytes[TYPE_FIELD_OFFSET..TYPE_FIELD_OFFSET + 2].copy_from_slice(&t.to_le_bytes());
        assert_eq!(FrameCodec::decode(&bytes), Err(FrameError::UnknownType(t)));
    }
}
