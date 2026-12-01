//! Zero-copy readers and writers for the driver's hot-path frames (DATA, SETUP, SM, NAK,
//! RTTM). Offsets come from `aeron_protocol::frame`; all fields are little-endian.

use aeron_protocol::frame::{
    data, frame_type, nak, rttm, setup, status_message, CURRENT_VERSION, FLAGS_FIELD_OFFSET,
    FRAME_LENGTH_FIELD_OFFSET, MIN_HEADER_LENGTH, TYPE_FIELD_OFFSET, VERSION_FIELD_OFFSET,
};

#[inline]
pub fn get_i32(b: &[u8], offset: usize) -> i32 {
    i32::from_le_bytes(b[offset..offset + 4].try_into().expect("4 bytes"))
}

#[inline]
pub fn get_i64(b: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(b[offset..offset + 8].try_into().expect("8 bytes"))
}

#[inline]
pub fn put_i32(b: &mut [u8], offset: usize, v: i32) {
    b[offset..offset + 4].copy_from_slice(&v.to_le_bytes());
}

#[inline]
pub fn put_i64(b: &mut [u8], offset: usize, v: i64) {
    b[offset..offset + 8].copy_from_slice(&v.to_le_bytes());
}

/// Common header of a received frame, validated for version and minimum length.
#[derive(Debug, Clone, Copy)]
pub struct CommonHeader {
    pub frame_length: i32,
    pub flags: u8,
    pub frame_type: u16,
}

/// Reads the common header; `None` for short datagrams or unsupported versions.
#[inline]
pub fn common_header(b: &[u8]) -> Option<CommonHeader> {
    if b.len() < MIN_HEADER_LENGTH || b[VERSION_FIELD_OFFSET] != CURRENT_VERSION {
        return None;
    }
    Some(CommonHeader {
        frame_length: get_i32(b, FRAME_LENGTH_FIELD_OFFSET),
        flags: b[FLAGS_FIELD_OFFSET],
        frame_type: u16::from_le_bytes([b[TYPE_FIELD_OFFSET], b[TYPE_FIELD_OFFSET + 1]]),
    })
}

fn write_common(b: &mut [u8], frame_length: i32, flags: u8, ftype: u16) {
    put_i32(b, FRAME_LENGTH_FIELD_OFFSET, frame_length);
    b[VERSION_FIELD_OFFSET] = CURRENT_VERSION;
    b[FLAGS_FIELD_OFFSET] = flags;
    b[TYPE_FIELD_OFFSET..TYPE_FIELD_OFFSET + 2].copy_from_slice(&ftype.to_le_bytes());
}

/// View of a DATA/PAD header.
#[derive(Debug, Clone, Copy)]
pub struct DataView<'a>(pub &'a [u8]);

impl DataView<'_> {
    pub fn frame_length(&self) -> i32 {
        get_i32(self.0, FRAME_LENGTH_FIELD_OFFSET)
    }
    pub fn flags(&self) -> u8 {
        self.0[FLAGS_FIELD_OFFSET]
    }
    pub fn frame_type(&self) -> u16 {
        u16::from_le_bytes([self.0[TYPE_FIELD_OFFSET], self.0[TYPE_FIELD_OFFSET + 1]])
    }
    pub fn term_offset(&self) -> i32 {
        get_i32(self.0, data::TERM_OFFSET_FIELD_OFFSET)
    }
    pub fn session_id(&self) -> i32 {
        get_i32(self.0, data::SESSION_ID_FIELD_OFFSET)
    }
    pub fn stream_id(&self) -> i32 {
        get_i32(self.0, data::STREAM_ID_FIELD_OFFSET)
    }
    pub fn term_id(&self) -> i32 {
        get_i32(self.0, data::TERM_ID_FIELD_OFFSET)
    }
    /// `true` for a zero-length data frame (heartbeat).
    pub fn is_heartbeat(&self) -> bool {
        self.frame_length() == 0
    }
}

/// View of a SETUP frame.
#[derive(Debug, Clone, Copy)]
pub struct SetupView<'a>(pub &'a [u8]);

impl SetupView<'_> {
    pub fn flags(&self) -> u8 {
        self.0[FLAGS_FIELD_OFFSET]
    }
    pub fn term_offset(&self) -> i32 {
        get_i32(self.0, setup::TERM_OFFSET_FIELD_OFFSET)
    }
    pub fn session_id(&self) -> i32 {
        get_i32(self.0, setup::SESSION_ID_FIELD_OFFSET)
    }
    pub fn stream_id(&self) -> i32 {
        get_i32(self.0, setup::STREAM_ID_FIELD_OFFSET)
    }
    pub fn initial_term_id(&self) -> i32 {
        get_i32(self.0, setup::INITIAL_TERM_ID_FIELD_OFFSET)
    }
    pub fn active_term_id(&self) -> i32 {
        get_i32(self.0, setup::ACTIVE_TERM_ID_FIELD_OFFSET)
    }
    pub fn term_length(&self) -> i32 {
        get_i32(self.0, setup::TERM_LENGTH_FIELD_OFFSET)
    }
    pub fn mtu(&self) -> i32 {
        get_i32(self.0, setup::MTU_LENGTH_FIELD_OFFSET)
    }
    pub fn ttl(&self) -> i32 {
        get_i32(self.0, setup::TTL_FIELD_OFFSET)
    }
}

/// View of a status message.
#[derive(Debug, Clone, Copy)]
pub struct StatusMessageView<'a>(pub &'a [u8]);

impl StatusMessageView<'_> {
    pub fn frame_length(&self) -> i32 {
        get_i32(self.0, FRAME_LENGTH_FIELD_OFFSET)
    }
    pub fn flags(&self) -> u8 {
        self.0[FLAGS_FIELD_OFFSET]
    }
    pub fn session_id(&self) -> i32 {
        get_i32(self.0, status_message::SESSION_ID_FIELD_OFFSET)
    }
    pub fn stream_id(&self) -> i32 {
        get_i32(self.0, status_message::STREAM_ID_FIELD_OFFSET)
    }
    pub fn consumption_term_id(&self) -> i32 {
        get_i32(self.0, status_message::CONSUMPTION_TERM_ID_FIELD_OFFSET)
    }
    pub fn consumption_term_offset(&self) -> i32 {
        get_i32(self.0, status_message::CONSUMPTION_TERM_OFFSET_FIELD_OFFSET)
    }
    pub fn receiver_window(&self) -> i32 {
        get_i32(self.0, status_message::RECEIVER_WINDOW_FIELD_OFFSET)
    }
    pub fn receiver_id(&self) -> i64 {
        get_i64(self.0, status_message::RECEIVER_ID_FIELD_OFFSET)
    }
    /// Group tag carried as 8 bytes of application specific feedback, if present.
    pub fn group_tag(&self) -> Option<i64> {
        let len = (self.frame_length().max(0) as usize).min(self.0.len());
        if len == status_message::GROUP_TAG_FIELD_OFFSET + 8 {
            Some(get_i64(self.0, status_message::GROUP_TAG_FIELD_OFFSET))
        } else {
            None
        }
    }
    pub fn is_setup_requested(&self) -> bool {
        self.flags() & status_message::SEND_SETUP_FLAG != 0
    }
    pub fn is_end_of_stream(&self) -> bool {
        self.flags() & status_message::END_OF_STREAM_FLAG != 0
    }
}

/// View of a NAK.
#[derive(Debug, Clone, Copy)]
pub struct NakView<'a>(pub &'a [u8]);

impl NakView<'_> {
    pub fn session_id(&self) -> i32 {
        get_i32(self.0, nak::SESSION_ID_FIELD_OFFSET)
    }
    pub fn stream_id(&self) -> i32 {
        get_i32(self.0, nak::STREAM_ID_FIELD_OFFSET)
    }
    pub fn term_id(&self) -> i32 {
        get_i32(self.0, nak::TERM_ID_FIELD_OFFSET)
    }
    pub fn term_offset(&self) -> i32 {
        get_i32(self.0, nak::TERM_OFFSET_FIELD_OFFSET)
    }
    pub fn length(&self) -> i32 {
        get_i32(self.0, nak::LENGTH_FIELD_OFFSET)
    }
}

/// View of an RTT measurement.
#[derive(Debug, Clone, Copy)]
pub struct RttmView<'a>(pub &'a [u8]);

impl RttmView<'_> {
    pub fn flags(&self) -> u8 {
        self.0[FLAGS_FIELD_OFFSET]
    }
    pub fn session_id(&self) -> i32 {
        get_i32(self.0, rttm::SESSION_ID_FIELD_OFFSET)
    }
    pub fn stream_id(&self) -> i32 {
        get_i32(self.0, rttm::STREAM_ID_FIELD_OFFSET)
    }
    pub fn echo_timestamp(&self) -> i64 {
        get_i64(self.0, rttm::ECHO_TIMESTAMP_FIELD_OFFSET)
    }
    pub fn reception_delta(&self) -> i64 {
        get_i64(self.0, rttm::RECEPTION_DELTA_FIELD_OFFSET)
    }
    pub fn receiver_id(&self) -> i64 {
        get_i64(self.0, rttm::RECEIVER_ID_FIELD_OFFSET)
    }
    /// `true` when the peer asks for a reply.
    pub fn is_reply_requested(&self) -> bool {
        self.flags() & rttm::REPLY_FLAG != 0
    }
}

/// Minimum datagram length to interpret a frame of `ftype`.
pub fn min_length(ftype: u16) -> usize {
    match ftype {
        frame_type::DATA | frame_type::PAD => data::HEADER_LENGTH,
        frame_type::SETUP => setup::HEADER_LENGTH,
        frame_type::SM => status_message::HEADER_LENGTH,
        frame_type::NAK => nak::HEADER_LENGTH,
        frame_type::RTTM => rttm::HEADER_LENGTH,
        _ => MIN_HEADER_LENGTH,
    }
}

/// Writes a SETUP frame into `b` (40 bytes).
#[allow(clippy::too_many_arguments)]
pub fn write_setup(
    b: &mut [u8; setup::HEADER_LENGTH],
    term_offset: i32,
    session_id: i32,
    stream_id: i32,
    initial_term_id: i32,
    active_term_id: i32,
    term_length: i32,
    mtu: i32,
    ttl: i32,
) {
    write_common(b, setup::HEADER_LENGTH as i32, 0, frame_type::SETUP);
    put_i32(b, setup::TERM_OFFSET_FIELD_OFFSET, term_offset);
    put_i32(b, setup::SESSION_ID_FIELD_OFFSET, session_id);
    put_i32(b, setup::STREAM_ID_FIELD_OFFSET, stream_id);
    put_i32(b, setup::INITIAL_TERM_ID_FIELD_OFFSET, initial_term_id);
    put_i32(b, setup::ACTIVE_TERM_ID_FIELD_OFFSET, active_term_id);
    put_i32(b, setup::TERM_LENGTH_FIELD_OFFSET, term_length);
    put_i32(b, setup::MTU_LENGTH_FIELD_OFFSET, mtu);
    put_i32(b, setup::TTL_FIELD_OFFSET, ttl);
}

/// Writes a heartbeat (zero-length DATA frame) into `b`.
pub fn write_heartbeat(
    b: &mut [u8; data::HEADER_LENGTH],
    flags: u8,
    term_offset: i32,
    session_id: i32,
    stream_id: i32,
    term_id: i32,
) {
    write_common(b, 0, flags, frame_type::DATA);
    put_i32(b, data::TERM_OFFSET_FIELD_OFFSET, term_offset);
    put_i32(b, data::SESSION_ID_FIELD_OFFSET, session_id);
    put_i32(b, data::STREAM_ID_FIELD_OFFSET, stream_id);
    put_i32(b, data::TERM_ID_FIELD_OFFSET, term_id);
    put_i64(b, data::RESERVED_VALUE_OFFSET, 0);
}

/// Status message length including an optional group tag.
pub const SM_WITH_GROUP_TAG_LENGTH: usize = status_message::GROUP_TAG_FIELD_OFFSET + 8;

/// Writes a status message into `b` and returns its length.
#[allow(clippy::too_many_arguments)]
pub fn write_status_message(
    b: &mut [u8; SM_WITH_GROUP_TAG_LENGTH],
    flags: u8,
    session_id: i32,
    stream_id: i32,
    consumption_term_id: i32,
    consumption_term_offset: i32,
    receiver_window: i32,
    receiver_id: i64,
    group_tag: Option<i64>,
) -> usize {
    let length = if group_tag.is_some() {
        SM_WITH_GROUP_TAG_LENGTH
    } else {
        status_message::HEADER_LENGTH
    };
    write_common(b, length as i32, flags, frame_type::SM);
    put_i32(b, status_message::SESSION_ID_FIELD_OFFSET, session_id);
    put_i32(b, status_message::STREAM_ID_FIELD_OFFSET, stream_id);
    put_i32(
        b,
        status_message::CONSUMPTION_TERM_ID_FIELD_OFFSET,
        consumption_term_id,
    );
    put_i32(
        b,
        status_message::CONSUMPTION_TERM_OFFSET_FIELD_OFFSET,
        consumption_term_offset,
    );
    put_i32(
        b,
        status_message::RECEIVER_WINDOW_FIELD_OFFSET,
        receiver_window,
    );
    put_i64(b, status_message::RECEIVER_ID_FIELD_OFFSET, receiver_id);
    if let Some(tag) = group_tag {
        put_i64(b, status_message::GROUP_TAG_FIELD_OFFSET, tag);
    }
    length
}

/// Writes a NAK into `b`.
pub fn write_nak(
    b: &mut [u8; nak::HEADER_LENGTH],
    session_id: i32,
    stream_id: i32,
    term_id: i32,
    term_offset: i32,
    length: i32,
) {
    write_common(b, nak::HEADER_LENGTH as i32, 0, frame_type::NAK);
    put_i32(b, nak::SESSION_ID_FIELD_OFFSET, session_id);
    put_i32(b, nak::STREAM_ID_FIELD_OFFSET, stream_id);
    put_i32(b, nak::TERM_ID_FIELD_OFFSET, term_id);
    put_i32(b, nak::TERM_OFFSET_FIELD_OFFSET, term_offset);
    put_i32(b, nak::LENGTH_FIELD_OFFSET, length);
}

/// Writes an RTT measurement into `b`.
#[allow(clippy::too_many_arguments)]
pub fn write_rttm(
    b: &mut [u8; rttm::HEADER_LENGTH],
    flags: u8,
    session_id: i32,
    stream_id: i32,
    echo_timestamp: i64,
    reception_delta: i64,
    receiver_id: i64,
) {
    write_common(b, rttm::HEADER_LENGTH as i32, flags, frame_type::RTTM);
    put_i32(b, rttm::SESSION_ID_FIELD_OFFSET, session_id);
    put_i32(b, rttm::STREAM_ID_FIELD_OFFSET, stream_id);
    put_i64(b, rttm::ECHO_TIMESTAMP_FIELD_OFFSET, echo_timestamp);
    put_i64(b, rttm::RECEPTION_DELTA_FIELD_OFFSET, reception_delta);
    put_i64(b, rttm::RECEIVER_ID_FIELD_OFFSET, receiver_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeron_protocol::frame::{Frame, FrameCodec};

    #[test]
    fn written_frames_decode_with_the_codec() {
        let mut s = [0u8; setup::HEADER_LENGTH];
        write_setup(&mut s, 64, 7, 1001, 5, 6, 65536, 1408, 1);
        match FrameCodec::decode(&s).unwrap().0 {
            Frame::Setup(h) => {
                assert_eq!(
                    (
                        h.term_offset,
                        h.session_id,
                        h.stream_id,
                        h.initial_term_id,
                        h.active_term_id,
                        h.term_length,
                        h.mtu,
                        h.ttl
                    ),
                    (64, 7, 1001, 5, 6, 65536, 1408, 1)
                );
            }
            other => panic!("{other:?}"),
        }
        let mut sm = [0u8; SM_WITH_GROUP_TAG_LENGTH];
        let n = write_status_message(&mut sm, 0x80, 7, 1001, 6, 128, 4096, 99, Some(42));
        match FrameCodec::decode(&sm[..n]).unwrap().0 {
            Frame::StatusMessage(m) => {
                assert_eq!(m.group_tag(), Some(42));
                assert_eq!(m.receiver_window, 4096);
                assert_eq!(m.flags, 0x80);
            }
            other => panic!("{other:?}"),
        }
        let view = StatusMessageView(&sm[..n]);
        assert_eq!(view.group_tag(), Some(42));
        assert!(view.is_setup_requested());
        let mut k = [0u8; nak::HEADER_LENGTH];
        write_nak(&mut k, 7, 1001, 6, 256, 512);
        assert!(matches!(FrameCodec::decode(&k).unwrap().0, Frame::Nak(n) if n.length == 512));
        let mut r = [0u8; rttm::HEADER_LENGTH];
        write_rttm(&mut r, rttm::REPLY_FLAG, 7, 1001, 123, 4, 99);
        let rv = RttmView(&r);
        assert!(rv.is_reply_requested());
        assert_eq!(rv.echo_timestamp(), 123);
        let mut h = [0u8; data::HEADER_LENGTH];
        write_heartbeat(&mut h, data::BEGIN_AND_END_FLAGS, 96, 7, 1001, 6);
        let dv = DataView(&h);
        assert!(dv.is_heartbeat());
        assert_eq!(dv.term_offset(), 96);
        assert_eq!(common_header(&h).unwrap().frame_type, frame_type::DATA);
    }
}
