//! Shared proptest generators for valid frames.
#![allow(dead_code)]

use aeron_protocol::frame::*;
use proptest::prelude::*;

fn bytes(max: usize) -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..=max)
}

fn data_header(frame_length: i32, flags: u8) -> impl Strategy<Value = DataHeader> {
    (
        any::<i32>(),
        any::<i32>(),
        any::<i32>(),
        any::<i32>(),
        any::<i64>(),
    )
        .prop_map(
            move |(term_offset, session_id, stream_id, term_id, reserved_value)| DataHeader {
                frame_length,
                version: CURRENT_VERSION,
                flags,
                term_offset,
                session_id,
                stream_id,
                term_id,
                reserved_value,
            },
        )
}

fn data_frame() -> impl Strategy<Value = Frame> {
    (bytes(512), any::<u8>(), any::<bool>()).prop_flat_map(|(payload, flags, heartbeat)| {
        let frame_length = if payload.is_empty() && heartbeat {
            0
        } else {
            (data::HEADER_LENGTH + payload.len()) as i32
        };
        data_header(frame_length, flags).prop_map(move |header| Frame::Data {
            header,
            payload: payload.clone(),
        })
    })
}

fn pad_frame() -> impl Strategy<Value = Frame> {
    (1i32..1024, any::<u8>()).prop_flat_map(|(blocks, flags)| {
        data_header(blocks * FRAME_ALIGNMENT as i32, flags).prop_map(Frame::Pad)
    })
}

fn setup_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), any::<[i32; 8]>()).prop_map(|(flags, f)| {
        Frame::Setup(SetupHeader {
            frame_length: setup::HEADER_LENGTH as i32,
            version: CURRENT_VERSION,
            flags,
            term_offset: f[0],
            session_id: f[1],
            stream_id: f[2],
            initial_term_id: f[3],
            active_term_id: f[4],
            term_length: f[5],
            mtu: f[6],
            ttl: f[7],
        })
    })
}

fn status_message_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), any::<[i32; 5]>(), any::<i64>(), bytes(16)).prop_map(
        |(flags, f, receiver_id, asf)| {
            Frame::StatusMessage(StatusMessage {
                frame_length: (status_message::HEADER_LENGTH + asf.len()) as i32,
                version: CURRENT_VERSION,
                flags,
                session_id: f[0],
                stream_id: f[1],
                consumption_term_id: f[2],
                consumption_term_offset: f[3],
                receiver_window: f[4],
                receiver_id,
                application_specific_feedback: asf,
            })
        },
    )
}

fn nak_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), any::<[i32; 5]>()).prop_map(|(flags, f)| {
        Frame::Nak(Nak {
            frame_length: nak::HEADER_LENGTH as i32,
            version: CURRENT_VERSION,
            flags,
            session_id: f[0],
            stream_id: f[1],
            term_id: f[2],
            term_offset: f[3],
            length: f[4],
        })
    })
}

fn rttm_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), any::<[i32; 2]>(), any::<[i64; 3]>()).prop_map(|(flags, f, l)| {
        Frame::Rttm(RttMeasurement {
            frame_length: rttm::HEADER_LENGTH as i32,
            version: CURRENT_VERSION,
            flags,
            session_id: f[0],
            stream_id: f[1],
            echo_timestamp: l[0],
            reception_delta: l[1],
            receiver_id: l[2],
        })
    })
}

fn error_frame() -> impl Strategy<Value = Frame> {
    (
        any::<u8>(),
        any::<[i32; 3]>(),
        any::<[i64; 2]>(),
        prop::collection::vec(0x20u8..0x7f, 0..=error::MAX_ERROR_MESSAGE_LENGTH),
    )
        .prop_map(|(flags, f, l, message)| {
            Frame::Error(ErrorFrame {
                frame_length: (error::HEADER_LENGTH + message.len()) as i32,
                version: CURRENT_VERSION,
                flags,
                session_id: f[0],
                stream_id: f[1],
                receiver_id: l[0],
                group_tag: l[1],
                error_code: f[2],
                error_message: message,
            })
        })
}

fn response_setup_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), any::<[i32; 3]>()).prop_map(|(flags, f)| {
        Frame::ResponseSetup(ResponseSetup {
            frame_length: response_setup::HEADER_LENGTH as i32,
            version: CURRENT_VERSION,
            flags,
            session_id: f[0],
            stream_id: f[1],
            response_session_id: f[2],
        })
    })
}

fn resolution_entry() -> impl Strategy<Value = ResolutionEntry> {
    (
        prop_oneof![
            Just(resolution::RES_TYPE_NAME_TO_IP4_MD),
            Just(resolution::RES_TYPE_NAME_TO_IP6_MD)
        ],
        any::<u8>(),
        any::<u16>(),
        any::<i32>(),
        any::<[u8; 16]>(),
        prop::collection::vec(0x21u8..0x7f, 0..64),
    )
        .prop_map(|(res_type, flags, udp_port, age_in_ms, address, name)| {
            let address_length = if res_type == resolution::RES_TYPE_NAME_TO_IP4_MD {
                resolution::ADDRESS_LENGTH_IP4
            } else {
                resolution::ADDRESS_LENGTH_IP6
            };
            ResolutionEntry {
                res_type,
                flags,
                udp_port,
                age_in_ms,
                address: address[..address_length].to_vec(),
                name,
            }
        })
}

fn resolution_frame() -> impl Strategy<Value = Frame> {
    (any::<u8>(), prop::collection::vec(resolution_entry(), 0..4)).prop_map(|(flags, entries)| {
        let frame_length = MIN_HEADER_LENGTH
            + entries
                .iter()
                .map(ResolutionEntry::encoded_length)
                .sum::<usize>();
        Frame::Resolution(Resolution {
            frame_length: frame_length as i32,
            version: CURRENT_VERSION,
            flags,
            entries,
        })
    })
}

/// Any valid frame of any supported type.
pub fn any_frame() -> impl Strategy<Value = Frame> {
    prop_oneof![
        data_frame(),
        pad_frame(),
        setup_frame(),
        status_message_frame(),
        nak_frame(),
        rttm_frame(),
        error_frame(),
        response_setup_frame(),
        resolution_frame(),
    ]
}

/// Valid frame byte sequences built field-by-field from raw random bytes: random contents
/// for every fixed field, with the common header (length, version, type) and length
/// prefixes set to consistent values.
pub fn any_frame_bytes() -> impl Strategy<Value = Vec<u8>> {
    let fixed = |frame_type: u16, header_length: usize| {
        prop::collection::vec(any::<u8>(), header_length).prop_map(move |mut b| {
            b[0..4].copy_from_slice(&(header_length as i32).to_le_bytes());
            b[4] = CURRENT_VERSION;
            b[6..8].copy_from_slice(&frame_type.to_le_bytes());
            b
        })
    };
    let data = (
        prop::collection::vec(any::<u8>(), data::HEADER_LENGTH),
        bytes(512),
    )
        .prop_map(|(mut b, payload)| {
            b[0..4].copy_from_slice(&((data::HEADER_LENGTH + payload.len()) as i32).to_le_bytes());
            b[4] = CURRENT_VERSION;
            b[6..8].copy_from_slice(&frame_type::DATA.to_le_bytes());
            b.extend_from_slice(&payload);
            b
        });
    let sm = (
        prop::collection::vec(any::<u8>(), status_message::HEADER_LENGTH),
        bytes(16),
    )
        .prop_map(|(mut b, asf)| {
            b[0..4].copy_from_slice(
                &((status_message::HEADER_LENGTH + asf.len()) as i32).to_le_bytes(),
            );
            b[4] = CURRENT_VERSION;
            b[6..8].copy_from_slice(&frame_type::SM.to_le_bytes());
            b.extend_from_slice(&asf);
            b
        });
    let err = (
        prop::collection::vec(any::<u8>(), error::HEADER_LENGTH),
        bytes(256),
    )
        .prop_map(|(mut b, msg)| {
            b[0..4].copy_from_slice(&((error::HEADER_LENGTH + msg.len()) as i32).to_le_bytes());
            b[4] = CURRENT_VERSION;
            b[6..8].copy_from_slice(&frame_type::ERR.to_le_bytes());
            b[error::ERROR_STRING_FIELD_OFFSET..error::HEADER_LENGTH]
                .copy_from_slice(&(msg.len() as i32).to_le_bytes());
            b.extend_from_slice(&msg);
            b
        });
    let pad = (
        prop::collection::vec(any::<u8>(), data::HEADER_LENGTH),
        1i32..1024,
    )
        .prop_map(|(mut b, blocks)| {
            b[0..4].copy_from_slice(&(blocks * FRAME_ALIGNMENT as i32).to_le_bytes());
            b[4] = CURRENT_VERSION;
            b[6..8].copy_from_slice(&frame_type::PAD.to_le_bytes());
            b
        });
    let res = resolution_frame().prop_map(|f| FrameCodec::to_bytes(&f));
    prop_oneof![
        data,
        pad,
        sm,
        err,
        res,
        fixed(frame_type::SETUP, setup::HEADER_LENGTH),
        fixed(frame_type::NAK, nak::HEADER_LENGTH),
        fixed(frame_type::RTTM, rttm::HEADER_LENGTH),
        fixed(frame_type::RSP_SETUP, response_setup::HEADER_LENGTH),
    ]
}
