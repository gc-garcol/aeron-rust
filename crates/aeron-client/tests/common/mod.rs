//! Shared helpers: an in-memory log initialised the way the driver does it.
#![allow(dead_code)]

use aeron_agrona::AlignedBuffer;
use aeron_client::term_appender::default_frame_header;
use aeron_protocol::logbuffer::{
    LogBufferView, LogMetadata, LOG_META_DATA_LENGTH, PARTITION_COUNT,
};

pub const SESSION_ID: i32 = 0x1234;
pub const STREAM_ID: i32 = 1001;

/// Allocates and initialises a log with `term_length`, `mtu` and `initial_term_id`.
pub fn new_log(term_length: usize, mtu: i32, initial_term_id: i32) -> AlignedBuffer {
    let backing = AlignedBuffer::new(PARTITION_COUNT * term_length + LOG_META_DATA_LENGTH);
    let meta = LogMetadata::new(
        backing
            .buffer()
            .view(PARTITION_COUNT * term_length, LOG_META_DATA_LENGTH)
            .unwrap(),
    )
    .unwrap();
    meta.set_term_length(term_length as i32);
    meta.set_mtu_length(mtu);
    meta.set_initial_term_id(initial_term_id);
    meta.set_page_size(4096);
    meta.store_default_frame_header(&default_frame_header(SESSION_ID, STREAM_ID));
    meta.initialise_tail_with_term_id(0, initial_term_id);
    for i in 1..PARTITION_COUNT {
        meta.initialise_tail_with_term_id(i, initial_term_id + i as i32 - PARTITION_COUNT as i32);
    }
    meta.set_is_connected(true);
    backing
}

/// View over a log allocated by [`new_log`].
pub fn view(backing: &AlignedBuffer, term_length: usize) -> LogBufferView<'_> {
    LogBufferView::new(backing.buffer(), term_length).unwrap()
}
