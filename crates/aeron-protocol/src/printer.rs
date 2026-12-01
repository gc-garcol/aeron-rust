//! Frame printer (Req 5.6): wire bytes and a human-readable description of every header field.

use std::fmt::Write as _;

use crate::frame::{data, error, resolution, rttm, setup, status_message, Frame, FrameCodec};

/// Formats frames as wire bytes or text.
#[derive(Debug, Default, Clone, Copy)]
pub struct FramePrinter;

impl FramePrinter {
    /// Wire-format bytes of `frame`.
    pub fn to_wire_bytes(frame: &Frame) -> Vec<u8> {
        FrameCodec::to_bytes(frame)
    }

    /// One-line description of `frame` listing every header field.
    pub fn to_text(frame: &Frame) -> String {
        let (frame_length, version, flags) = frame.common_header();
        let mut s = format!(
            "{} frame_length={} version={} flags={} type={:#06x}",
            frame.type_name(),
            frame_length,
            version,
            flags_text(frame, flags),
            frame.frame_type()
        );
        let w = &mut s;
        match frame {
            Frame::Data { header, payload } => {
                let _ = write!(
                    w,
                    " term_offset={} session_id={} stream_id={} term_id={} reserved_value={} payload_length={}",
                    header.term_offset,
                    header.session_id,
                    header.stream_id,
                    header.term_id,
                    header.reserved_value,
                    payload.len()
                );
            }
            Frame::Pad(header) => {
                let _ = write!(
                    w,
                    " term_offset={} session_id={} stream_id={} term_id={} reserved_value={}",
                    header.term_offset,
                    header.session_id,
                    header.stream_id,
                    header.term_id,
                    header.reserved_value
                );
            }
            Frame::Setup(h) => {
                let _ = write!(
                    w,
                    " term_offset={} session_id={} stream_id={} initial_term_id={} active_term_id={} term_length={} mtu={} ttl={}",
                    h.term_offset, h.session_id, h.stream_id, h.initial_term_id, h.active_term_id, h.term_length, h.mtu, h.ttl
                );
            }
            Frame::StatusMessage(h) => {
                let _ = write!(
                    w,
                    " session_id={} stream_id={} consumption_term_id={} consumption_term_offset={} receiver_window={} receiver_id={}",
                    h.session_id, h.stream_id, h.consumption_term_id, h.consumption_term_offset, h.receiver_window, h.receiver_id
                );
                match h.group_tag() {
                    Some(tag) => {
                        let _ = write!(w, " group_tag={tag}");
                    }
                    None if !h.application_specific_feedback.is_empty() => {
                        let _ = write!(w, " asf={}", hex(&h.application_specific_feedback));
                    }
                    None => {}
                }
            }
            Frame::Nak(h) => {
                let _ = write!(
                    w,
                    " session_id={} stream_id={} term_id={} term_offset={} length={}",
                    h.session_id, h.stream_id, h.term_id, h.term_offset, h.length
                );
            }
            Frame::Rttm(h) => {
                let _ = write!(
                    w,
                    " session_id={} stream_id={} echo_timestamp={} reception_delta={} receiver_id={}",
                    h.session_id, h.stream_id, h.echo_timestamp, h.reception_delta, h.receiver_id
                );
            }
            Frame::Error(h) => {
                let _ = write!(
                    w,
                    " session_id={} stream_id={} receiver_id={} group_tag={} error_code={} error_message=\"{}\"",
                    h.session_id,
                    h.stream_id,
                    h.receiver_id,
                    h.group_tag,
                    h.error_code,
                    String::from_utf8_lossy(&h.error_message).escape_debug()
                );
            }
            Frame::ResponseSetup(h) => {
                let _ = write!(
                    w,
                    " session_id={} stream_id={} response_session_id={}",
                    h.session_id, h.stream_id, h.response_session_id
                );
            }
            Frame::Resolution(h) => {
                let _ = write!(w, " entries={}", h.entries.len());
                for (i, e) in h.entries.iter().enumerate() {
                    let res_type = match e.res_type {
                        resolution::RES_TYPE_NAME_TO_IP4_MD => "IP4",
                        resolution::RES_TYPE_NAME_TO_IP6_MD => "IP6",
                        _ => "unknown",
                    };
                    let _ = write!(
                        w,
                        " [{i}] res_type={res_type} flags={:#04x}{} udp_port={} age_in_ms={} address={} name=\"{}\"",
                        e.flags,
                        if e.flags & resolution::SELF_FLAG != 0 { " (SELF)" } else { "" },
                        e.udp_port,
                        e.age_in_ms,
                        address_text(&e.address),
                        String::from_utf8_lossy(&e.name).escape_debug()
                    );
                }
            }
        }
        s
    }
}

fn flags_text(frame: &Frame, flags: u8) -> String {
    let names: &[(u8, &str)] = match frame {
        Frame::Data { .. } | Frame::Pad(_) => &[
            (data::BEGIN_FLAG, "BEGIN"),
            (data::END_FLAG, "END"),
            (data::EOS_FLAG, "EOS"),
        ],
        Frame::Setup(_) => &[
            (setup::SEND_RESPONSE_SETUP_FLAG, "SEND_RESPONSE_SETUP"),
            (setup::GROUP_FLAG, "GROUP"),
        ],
        Frame::StatusMessage(_) => &[
            (status_message::SEND_SETUP_FLAG, "SEND_SETUP"),
            (status_message::END_OF_STREAM_FLAG, "EOS"),
        ],
        Frame::Rttm(_) => &[(rttm::REPLY_FLAG, "REPLY")],
        Frame::Error(_) => &[(error::HAS_GROUP_ID_FLAG, "HAS_GROUP_ID")],
        _ => &[],
    };
    let set: Vec<&str> = names
        .iter()
        .filter(|(bit, _)| flags & bit != 0)
        .map(|(_, n)| *n)
        .collect();
    if set.is_empty() {
        format!("{flags:#04x}")
    } else {
        format!("{flags:#04x}({})", set.join("|"))
    }
}

fn address_text(address: &[u8]) -> String {
    match address.len() {
        4 => std::net::Ipv4Addr::new(address[0], address[1], address[2], address[3]).to_string(),
        16 => {
            let octets: [u8; 16] = address.try_into().expect("16 bytes");
            std::net::Ipv6Addr::from(octets).to_string()
        }
        _ => hex(address),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::*;

    #[test]
    fn data_frame_text_lists_all_fields() {
        let frame = Frame::Data {
            header: DataHeader {
                frame_length: 45,
                version: 0,
                flags: data::BEGIN_AND_END_FLAGS,
                term_offset: 1024,
                session_id: -5,
                stream_id: 1001,
                term_id: 7,
                reserved_value: 99,
            },
            payload: b"Hello, Aeron!".to_vec(),
        };
        assert_eq!(
            FramePrinter::to_text(&frame),
            "DATA frame_length=45 version=0 flags=0xc0(BEGIN|END) type=0x0001 term_offset=1024 session_id=-5 \
             stream_id=1001 term_id=7 reserved_value=99 payload_length=13"
        );
        assert_eq!(
            FramePrinter::to_wire_bytes(&frame),
            FrameCodec::to_bytes(&frame)
        );
    }

    #[test]
    fn control_frames_text() {
        let sm = Frame::StatusMessage(StatusMessage {
            frame_length: 44,
            version: 0,
            flags: status_message::SEND_SETUP_FLAG,
            session_id: 1,
            stream_id: 2,
            consumption_term_id: 3,
            consumption_term_offset: 4,
            receiver_window: 5,
            receiver_id: 6,
            application_specific_feedback: 99i64.to_le_bytes().to_vec(),
        });
        assert_eq!(
            FramePrinter::to_text(&sm),
            "SM frame_length=44 version=0 flags=0x80(SEND_SETUP) type=0x0003 session_id=1 stream_id=2 \
             consumption_term_id=3 consumption_term_offset=4 receiver_window=5 receiver_id=6 group_tag=99"
        );

        let res = Frame::Resolution(Resolution {
            frame_length: 32,
            version: 0,
            flags: 0,
            entries: vec![ResolutionEntry {
                res_type: resolution::RES_TYPE_NAME_TO_IP4_MD,
                flags: resolution::SELF_FLAG,
                udp_port: 40123,
                age_in_ms: 250,
                address: vec![10, 0, 0, 7],
                name: b"node-a".to_vec(),
            }],
        });
        assert_eq!(
            FramePrinter::to_text(&res),
            "RES frame_length=32 version=0 flags=0x00 type=0x0007 entries=1 [0] res_type=IP4 flags=0x80 (SELF) \
             udp_port=40123 age_in_ms=250 address=10.0.0.7 name=\"node-a\""
        );

        let err = Frame::Error(ErrorFrame {
            frame_length: 42,
            version: 0,
            flags: error::HAS_GROUP_ID_FLAG,
            session_id: 1,
            stream_id: 2,
            receiver_id: 3,
            group_tag: 4,
            error_code: 5,
            error_message: b"no".to_vec(),
        });
        assert!(FramePrinter::to_text(&err).ends_with("error_code=5 error_message=\"no\""));
        assert!(FramePrinter::to_text(&err).contains("flags=0x08(HAS_GROUP_ID)"));
    }
}
