//! Log buffer layout (Req 7.1, 7.2, 7.5), following `io.aeron.logbuffer.LogBufferDescriptor`
//! at 1.53.0.
//!
//! ```text
//! +----------------------------+
//! |           Term 0           |
//! +----------------------------+
//! |           Term 1           |
//! +----------------------------+
//! |           Term 2           |
//! +----------------------------+
//! |        Log Meta Data       |  (LOG_META_DATA_LENGTH bytes at the end of the file)
//! +----------------------------+
//! ```

use std::io;
use std::path::Path;

use aeron_agrona::{AtomicBuffer, BufferError, BufferResult, MappedBuffer};

use crate::frame::data;

/// Number of term partitions in a log.
pub const PARTITION_COUNT: usize = 3;
/// Section index of the log metadata.
pub const LOG_META_DATA_SECTION_INDEX: usize = PARTITION_COUNT;
/// Minimum term length (64 KiB).
pub const TERM_MIN_LENGTH: i32 = 64 * 1024;
/// Maximum term length (1 GiB).
pub const TERM_MAX_LENGTH: i32 = 1024 * 1024 * 1024;
/// Minimum file page size.
pub const PAGE_MIN_SIZE: i32 = 4 * 1024;
/// Maximum file page size.
pub const PAGE_MAX_SIZE: i32 = 1024 * 1024 * 1024;

/// Log type: concurrent publication.
pub const LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION: u8 = 0;
/// Log type: exclusive publication.
pub const LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION: u8 = 1;
/// Log type: publication image.
pub const LOG_BUFFER_TYPE_PUBLICATION_IMAGE: u8 = 2;

// Log metadata offsets (verified against the upstream jar).
pub const TERM_TAIL_COUNTERS_OFFSET: usize = 0;
pub const LOG_ACTIVE_TERM_COUNT_OFFSET: usize = 24;
pub const LOG_END_OF_STREAM_POSITION_OFFSET: usize = 128;
pub const LOG_IS_CONNECTED_OFFSET: usize = 136;
pub const LOG_ACTIVE_TRANSPORT_COUNT: usize = 140;
pub const LOG_CORRELATION_ID_OFFSET: usize = 256;
pub const LOG_INITIAL_TERM_ID_OFFSET: usize = 264;
pub const LOG_DEFAULT_FRAME_HEADER_LENGTH_OFFSET: usize = 268;
pub const LOG_MTU_LENGTH_OFFSET: usize = 272;
pub const LOG_TERM_LENGTH_OFFSET: usize = 276;
pub const LOG_PAGE_SIZE_OFFSET: usize = 280;
pub const LOG_PUBLICATION_WINDOW_LENGTH_OFFSET: usize = 284;
pub const LOG_RECEIVER_WINDOW_LENGTH_OFFSET: usize = 288;
pub const LOG_SOCKET_SNDBUF_LENGTH_OFFSET: usize = 292;
pub const LOG_OS_DEFAULT_SOCKET_SNDBUF_LENGTH_OFFSET: usize = 296;
pub const LOG_OS_MAX_SOCKET_SNDBUF_LENGTH_OFFSET: usize = 300;
pub const LOG_SOCKET_RCVBUF_LENGTH_OFFSET: usize = 304;
pub const LOG_OS_DEFAULT_SOCKET_RCVBUF_LENGTH_OFFSET: usize = 308;
pub const LOG_OS_MAX_SOCKET_RCVBUF_LENGTH_OFFSET: usize = 312;
pub const LOG_MAX_RESEND_OFFSET: usize = 316;
pub const LOG_DEFAULT_FRAME_HEADER_OFFSET: usize = 320;
pub const LOG_DEFAULT_FRAME_HEADER_MAX_LENGTH: usize = 128;
pub const LOG_ENTITY_TAG_OFFSET: usize = 448;
pub const LOG_RESPONSE_CORRELATION_ID_OFFSET: usize = 456;
pub const LOG_LINGER_TIMEOUT_NS_OFFSET: usize = 464;
pub const LOG_UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS_OFFSET: usize = 472;
pub const LOG_UNTETHERED_RESTING_TIMEOUT_NS_OFFSET: usize = 480;
pub const LOG_GROUP_OFFSET: usize = 488;
pub const LOG_IS_RESPONSE_OFFSET: usize = 489;
pub const LOG_REJOIN_OFFSET: usize = 490;
pub const LOG_RELIABLE_OFFSET: usize = 491;
pub const LOG_SPARSE_OFFSET: usize = 492;
pub const LOG_SIGNAL_EOS_OFFSET: usize = 493;
pub const LOG_SPIES_SIMULATE_CONNECTION_OFFSET: usize = 494;
pub const LOG_TETHER_OFFSET: usize = 495;
pub const LOG_IS_PUBLICATION_REVOKED_OFFSET: usize = 496;
pub const LOG_TYPE_OFFSET: usize = 497;
/// Note: 8-byte field at a non-8-aligned offset upstream; only accessed with plain ops.
pub const LOG_UNTETHERED_LINGER_TIMEOUT_NS_OFFSET: usize = 500;
/// Total length of the log metadata section.
pub const LOG_META_DATA_LENGTH: usize = 4096;

/// Errors from log buffer validation and mapping.
#[derive(Debug, thiserror::Error)]
pub enum LogBufferError {
    /// Term length is not a power of two in `[TERM_MIN_LENGTH, TERM_MAX_LENGTH]` (Req 7.2).
    #[error("term length {0} invalid: must be a power of 2 between {TERM_MIN_LENGTH} and {TERM_MAX_LENGTH}")]
    InvalidTermLength(i64),
    /// Page size is not a power of two in `[PAGE_MIN_SIZE, PAGE_MAX_SIZE]`.
    #[error(
        "page size {0} invalid: must be a power of 2 between {PAGE_MIN_SIZE} and {PAGE_MAX_SIZE}"
    )]
    InvalidPageSize(i64),
    /// Log file is shorter than the metadata section or its terms.
    #[error("log file length {length} invalid: {reason}")]
    InvalidLength { length: u64, reason: String },
    /// Buffer access failure.
    #[error(transparent)]
    Buffer(#[from] BufferError),
    /// File mapping failure.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Validates a term length (Req 7.2).
pub fn check_term_length(term_length: i64) -> Result<(), LogBufferError> {
    if term_length < TERM_MIN_LENGTH as i64
        || term_length > TERM_MAX_LENGTH as i64
        || !aeron_agrona::is_power_of_two(term_length)
    {
        return Err(LogBufferError::InvalidTermLength(term_length));
    }
    Ok(())
}

/// Validates a file page size.
pub fn check_page_size(page_size: i64) -> Result<(), LogBufferError> {
    if page_size < PAGE_MIN_SIZE as i64
        || page_size > PAGE_MAX_SIZE as i64
        || !aeron_agrona::is_power_of_two(page_size)
    {
        return Err(LogBufferError::InvalidPageSize(page_size));
    }
    Ok(())
}

/// Total log file length for `term_length` and `file_page_size`.
pub fn compute_log_length(term_length: i32, file_page_size: i32) -> u64 {
    let raw = PARTITION_COUNT as u64 * term_length as u64 + LOG_META_DATA_LENGTH as u64;
    let page = file_page_size as u64;
    (raw + page - 1) & !(page - 1)
}

/// Offset of the tail counter for a partition.
#[inline]
pub const fn term_tail_counter_offset(partition_index: usize) -> usize {
    TERM_TAIL_COUNTERS_OFFSET + partition_index * 8
}

/// Number of bits to shift a term count to multiply by `term_length`.
#[inline]
pub fn position_bits_to_shift(term_length: i32) -> u32 {
    term_length.trailing_zeros()
}

/// Partition index for a term id.
#[inline]
pub fn index_by_term(initial_term_id: i32, active_term_id: i32) -> usize {
    (active_term_id.wrapping_sub(initial_term_id) as u32 % PARTITION_COUNT as u32) as usize
}

/// Partition index for a term count.
#[inline]
pub fn index_by_term_count(term_count: i64) -> usize {
    (term_count.rem_euclid(PARTITION_COUNT as i64)) as usize
}

/// Partition index for a stream position.
#[inline]
pub fn index_by_position(position: i64, position_bits_to_shift: u32) -> usize {
    (((position as u64) >> position_bits_to_shift) % PARTITION_COUNT as u64) as usize
}

/// Stream position for `(active_term_id, term_offset)` (Req 7.5):
/// `(termId - initialTermId) * termLength + termOffset`.
#[inline]
pub fn compute_position(
    active_term_id: i32,
    term_offset: i32,
    position_bits_to_shift: u32,
    initial_term_id: i32,
) -> i64 {
    let term_count = active_term_id.wrapping_sub(initial_term_id) as i64;
    (term_count << position_bits_to_shift) + term_offset as i64
}

/// Position at which a term begins.
#[inline]
pub fn compute_term_begin_position(
    active_term_id: i32,
    position_bits_to_shift: u32,
    initial_term_id: i32,
) -> i64 {
    let term_count = active_term_id.wrapping_sub(initial_term_id) as i64;
    term_count << position_bits_to_shift
}

/// Term id containing `position`.
#[inline]
pub fn compute_term_id_from_position(
    position: i64,
    position_bits_to_shift: u32,
    initial_term_id: i32,
) -> i32 {
    (((position as u64) >> position_bits_to_shift) as i32).wrapping_add(initial_term_id)
}

/// Offset within its term of `position`.
#[inline]
pub fn compute_term_offset_from_position(position: i64, position_bits_to_shift: u32) -> i32 {
    let mask = (1i64 << position_bits_to_shift) - 1;
    (position & mask) as i32
}

/// Packs a term id and term offset into a raw tail value.
#[inline]
pub const fn pack_tail(term_id: i32, term_offset: i32) -> i64 {
    ((term_id as i64) << 32) | (term_offset as u32 as i64)
}

/// Term id of a raw tail value.
#[inline]
pub const fn term_id(raw_tail: i64) -> i32 {
    ((raw_tail as u64) >> 32) as i32
}

/// Term offset of a raw tail value, capped at `term_length`.
#[inline]
pub fn term_offset(raw_tail: i64, term_length: i64) -> i32 {
    let tail = raw_tail & 0xFFFF_FFFF;
    tail.min(term_length) as i32
}

/// Typed view over the log metadata section.
#[derive(Debug, Clone, Copy)]
pub struct LogMetadata<'a> {
    buffer: AtomicBuffer<'a>,
}

macro_rules! i32_field {
    ($get:ident, $set:ident, $offset:ident) => {
        #[doc = concat!("Reads `", stringify!($offset), "`.")]
        pub fn $get(&self) -> i32 {
            self.buffer.get_i32($offset).expect("metadata field")
        }

        #[doc = concat!("Writes `", stringify!($offset), "`.")]
        pub fn $set(&self, value: i32) {
            self.buffer.put_i32($offset, value).expect("metadata field")
        }
    };
}

macro_rules! i64_field {
    ($get:ident, $set:ident, $offset:ident) => {
        #[doc = concat!("Reads `", stringify!($offset), "`.")]
        pub fn $get(&self) -> i64 {
            self.buffer.get_i64($offset).expect("metadata field")
        }

        #[doc = concat!("Writes `", stringify!($offset), "`.")]
        pub fn $set(&self, value: i64) {
            self.buffer.put_i64($offset, value).expect("metadata field")
        }
    };
}

macro_rules! bool_field {
    ($get:ident, $set:ident, $offset:ident) => {
        #[doc = concat!("Reads `", stringify!($offset), "`.")]
        pub fn $get(&self) -> bool {
            self.buffer.get_u8($offset).expect("metadata field") == 1
        }

        #[doc = concat!("Writes `", stringify!($offset), "`.")]
        pub fn $set(&self, value: bool) {
            self.buffer
                .put_u8($offset, value as u8)
                .expect("metadata field")
        }
    };
}

impl<'a> LogMetadata<'a> {
    /// Wraps a metadata section; must be at least [`LOG_META_DATA_LENGTH`] bytes and 8-byte aligned.
    pub fn new(buffer: AtomicBuffer<'a>) -> BufferResult<Self> {
        buffer.view(0, LOG_META_DATA_LENGTH)?;
        if !(buffer.as_ptr() as usize).is_multiple_of(8) {
            return Err(BufferError::Misaligned {
                index: 0,
                alignment: 8,
            });
        }
        Ok(Self { buffer })
    }

    /// Underlying buffer.
    pub fn buffer(&self) -> AtomicBuffer<'a> {
        self.buffer
    }

    i32_field!(
        initial_term_id,
        set_initial_term_id,
        LOG_INITIAL_TERM_ID_OFFSET
    );
    i32_field!(mtu_length, set_mtu_length, LOG_MTU_LENGTH_OFFSET);
    i32_field!(term_length, set_term_length, LOG_TERM_LENGTH_OFFSET);
    i32_field!(page_size, set_page_size, LOG_PAGE_SIZE_OFFSET);
    i32_field!(
        publication_window_length,
        set_publication_window_length,
        LOG_PUBLICATION_WINDOW_LENGTH_OFFSET
    );
    i32_field!(
        receiver_window_length,
        set_receiver_window_length,
        LOG_RECEIVER_WINDOW_LENGTH_OFFSET
    );
    i32_field!(
        socket_sndbuf_length,
        set_socket_sndbuf_length,
        LOG_SOCKET_SNDBUF_LENGTH_OFFSET
    );
    i32_field!(
        os_default_socket_sndbuf_length,
        set_os_default_socket_sndbuf_length,
        LOG_OS_DEFAULT_SOCKET_SNDBUF_LENGTH_OFFSET
    );
    i32_field!(
        os_max_socket_sndbuf_length,
        set_os_max_socket_sndbuf_length,
        LOG_OS_MAX_SOCKET_SNDBUF_LENGTH_OFFSET
    );
    i32_field!(
        socket_rcvbuf_length,
        set_socket_rcvbuf_length,
        LOG_SOCKET_RCVBUF_LENGTH_OFFSET
    );
    i32_field!(
        os_default_socket_rcvbuf_length,
        set_os_default_socket_rcvbuf_length,
        LOG_OS_DEFAULT_SOCKET_RCVBUF_LENGTH_OFFSET
    );
    i32_field!(
        os_max_socket_rcvbuf_length,
        set_os_max_socket_rcvbuf_length,
        LOG_OS_MAX_SOCKET_RCVBUF_LENGTH_OFFSET
    );
    i32_field!(max_resend, set_max_resend, LOG_MAX_RESEND_OFFSET);
    i64_field!(
        correlation_id,
        set_correlation_id,
        LOG_CORRELATION_ID_OFFSET
    );
    i64_field!(entity_tag, set_entity_tag, LOG_ENTITY_TAG_OFFSET);
    i64_field!(
        response_correlation_id,
        set_response_correlation_id,
        LOG_RESPONSE_CORRELATION_ID_OFFSET
    );
    i64_field!(
        linger_timeout_ns,
        set_linger_timeout_ns,
        LOG_LINGER_TIMEOUT_NS_OFFSET
    );
    i64_field!(
        untethered_window_limit_timeout_ns,
        set_untethered_window_limit_timeout_ns,
        LOG_UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS_OFFSET
    );
    i64_field!(
        untethered_resting_timeout_ns,
        set_untethered_resting_timeout_ns,
        LOG_UNTETHERED_RESTING_TIMEOUT_NS_OFFSET
    );
    i64_field!(
        untethered_linger_timeout_ns,
        set_untethered_linger_timeout_ns,
        LOG_UNTETHERED_LINGER_TIMEOUT_NS_OFFSET
    );
    bool_field!(group, set_group, LOG_GROUP_OFFSET);
    bool_field!(is_response, set_is_response, LOG_IS_RESPONSE_OFFSET);
    bool_field!(rejoin, set_rejoin, LOG_REJOIN_OFFSET);
    bool_field!(reliable, set_reliable, LOG_RELIABLE_OFFSET);
    bool_field!(sparse, set_sparse, LOG_SPARSE_OFFSET);
    bool_field!(signal_eos, set_signal_eos, LOG_SIGNAL_EOS_OFFSET);
    bool_field!(
        spies_simulate_connection,
        set_spies_simulate_connection,
        LOG_SPIES_SIMULATE_CONNECTION_OFFSET
    );
    bool_field!(tether, set_tether, LOG_TETHER_OFFSET);

    /// Log type (`LOG_BUFFER_TYPE_*`).
    pub fn log_type(&self) -> u8 {
        self.buffer.get_u8(LOG_TYPE_OFFSET).expect("metadata field")
    }

    /// Sets the log type.
    pub fn set_log_type(&self, value: u8) {
        self.buffer
            .put_u8(LOG_TYPE_OFFSET, value)
            .expect("metadata field")
    }

    /// Volatile read of the publication-revoked flag.
    pub fn is_publication_revoked(&self) -> bool {
        self.buffer
            .get_u8(LOG_IS_PUBLICATION_REVOKED_OFFSET)
            .expect("metadata field")
            == 1
    }

    /// Sets the publication-revoked flag.
    pub fn set_is_publication_revoked(&self, value: bool) {
        std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
        self.buffer
            .put_u8(LOG_IS_PUBLICATION_REVOKED_OFFSET, value as u8)
            .expect("metadata field")
    }

    /// Volatile read of the end-of-stream position.
    pub fn end_of_stream_position(&self) -> i64 {
        self.buffer
            .get_i64_volatile(LOG_END_OF_STREAM_POSITION_OFFSET)
            .expect("metadata field")
    }

    /// Ordered write of the end-of-stream position.
    pub fn set_end_of_stream_position(&self, position: i64) {
        self.buffer
            .put_i64_ordered(LOG_END_OF_STREAM_POSITION_OFFSET, position)
            .expect("metadata field")
    }

    /// Volatile read of the connected flag.
    pub fn is_connected(&self) -> bool {
        self.buffer
            .get_i32_volatile(LOG_IS_CONNECTED_OFFSET)
            .expect("metadata field")
            == 1
    }

    /// Ordered write of the connected flag.
    pub fn set_is_connected(&self, connected: bool) {
        self.buffer
            .put_i32_ordered(LOG_IS_CONNECTED_OFFSET, connected as i32)
            .expect("metadata field")
    }

    /// Volatile read of the active transport count.
    pub fn active_transport_count(&self) -> i32 {
        self.buffer
            .get_i32_volatile(LOG_ACTIVE_TRANSPORT_COUNT)
            .expect("metadata field")
    }

    /// Ordered write of the active transport count.
    pub fn set_active_transport_count(&self, count: i32) {
        self.buffer
            .put_i32_ordered(LOG_ACTIVE_TRANSPORT_COUNT, count)
            .expect("metadata field")
    }

    /// Volatile read of the active term count.
    pub fn active_term_count(&self) -> i32 {
        self.buffer
            .get_i32_volatile(LOG_ACTIVE_TERM_COUNT_OFFSET)
            .expect("metadata field")
    }

    /// Ordered write of the active term count.
    pub fn set_active_term_count_ordered(&self, term_count: i32) {
        self.buffer
            .put_i32_ordered(LOG_ACTIVE_TERM_COUNT_OFFSET, term_count)
            .expect("metadata field")
    }

    /// CAS of the active term count.
    pub fn cas_active_term_count(&self, expected: i32, update: i32) -> bool {
        self.buffer
            .compare_and_set_i32(LOG_ACTIVE_TERM_COUNT_OFFSET, expected, update)
            .expect("metadata field")
    }

    /// Plain read of a partition's raw tail.
    pub fn raw_tail(&self, partition_index: usize) -> i64 {
        self.buffer
            .get_i64(term_tail_counter_offset(partition_index))
            .expect("tail counter")
    }

    /// Volatile read of a partition's raw tail.
    pub fn raw_tail_volatile(&self, partition_index: usize) -> i64 {
        self.buffer
            .get_i64_volatile(term_tail_counter_offset(partition_index))
            .expect("tail counter")
    }

    /// Volatile read of the active partition's raw tail.
    pub fn active_raw_tail_volatile(&self) -> i64 {
        self.raw_tail_volatile(index_by_term_count(self.active_term_count() as i64))
    }

    /// Plain write of a partition's raw tail.
    pub fn set_raw_tail(&self, partition_index: usize, raw_tail: i64) {
        self.buffer
            .put_i64(term_tail_counter_offset(partition_index), raw_tail)
            .expect("tail counter")
    }

    /// Ordered write of a partition's raw tail.
    pub fn set_raw_tail_ordered(&self, partition_index: usize, raw_tail: i64) {
        self.buffer
            .put_i64_ordered(term_tail_counter_offset(partition_index), raw_tail)
            .expect("tail counter")
    }

    /// CAS of a partition's raw tail.
    pub fn cas_raw_tail(&self, partition_index: usize, expected: i64, update: i64) -> bool {
        self.buffer
            .compare_and_set_i64(term_tail_counter_offset(partition_index), expected, update)
            .expect("tail counter")
    }

    /// Atomic get-and-add on a partition's raw tail (concurrent publication claim).
    pub fn get_and_add_raw_tail(&self, partition_index: usize, delta: i64) -> i64 {
        self.buffer
            .get_and_add_i64(term_tail_counter_offset(partition_index), delta)
            .expect("tail counter")
    }

    /// Initialises a partition tail with `term_id` and offset 0.
    pub fn initialise_tail_with_term_id(&self, partition_index: usize, term_id: i32) {
        self.set_raw_tail(partition_index, pack_tail(term_id, 0));
    }

    /// Rotates the log to the next term: prepares the next partition's tail and advances the
    /// active term count. Returns `true` if this caller advanced the term count.
    pub fn rotate_log(&self, current_term_count: i32, current_term_id: i32) -> bool {
        let next_term_id = current_term_id.wrapping_add(1);
        let next_term_count = current_term_count.wrapping_add(1);
        let next_index = index_by_term_count(next_term_count as i64);
        let expected_term_id = next_term_id.wrapping_sub(PARTITION_COUNT as i32);

        loop {
            let raw_tail = self.raw_tail_volatile(next_index);
            if expected_term_id != term_id(raw_tail) {
                break;
            }
            if self.cas_raw_tail(next_index, raw_tail, pack_tail(next_term_id, 0)) {
                break;
            }
        }
        self.cas_active_term_count(current_term_count, next_term_count)
    }

    /// Stores the default DATA frame header (exactly 32 bytes).
    pub fn store_default_frame_header(&self, header: &[u8; data::HEADER_LENGTH]) {
        self.buffer
            .put_i32(
                LOG_DEFAULT_FRAME_HEADER_LENGTH_OFFSET,
                data::HEADER_LENGTH as i32,
            )
            .expect("metadata field");
        self.buffer
            .put_bytes(LOG_DEFAULT_FRAME_HEADER_OFFSET, header)
            .expect("metadata field");
    }

    /// Copy of the default DATA frame header.
    pub fn default_frame_header(&self) -> [u8; data::HEADER_LENGTH] {
        let mut header = [0u8; data::HEADER_LENGTH];
        self.buffer
            .get_bytes(LOG_DEFAULT_FRAME_HEADER_OFFSET, &mut header)
            .expect("metadata field");
        header
    }

    /// Copies the default frame header into `term_buffer` at `term_offset`.
    pub fn apply_default_header(
        &self,
        term_buffer: &AtomicBuffer<'_>,
        term_offset: usize,
    ) -> BufferResult<()> {
        term_buffer.put_buffer(
            term_offset,
            &self.buffer,
            LOG_DEFAULT_FRAME_HEADER_OFFSET,
            data::HEADER_LENGTH,
        )
    }
}

/// Max message length for any term length (`FrameDescriptor.MAX_MESSAGE_LENGTH`, 16 MiB).
pub const MAX_MESSAGE_LENGTH: usize = 16 * 1024 * 1024;

/// Max message length for a term (`FrameDescriptor.computeMaxMessageLength`).
#[inline]
pub fn compute_max_message_length(term_length: usize) -> usize {
    (term_length >> 3).min(MAX_MESSAGE_LENGTH)
}

/// Total framed length of a message of `length` bytes split into `max_payload_size`
/// fragments (`LogBufferDescriptor.computeFragmentedFrameLength`).
#[inline]
pub fn compute_fragmented_frame_length(length: usize, max_payload_size: usize) -> usize {
    let num_max_payloads = length / max_payload_size;
    let remaining_payload = length % max_payload_size;
    let last_frame_length = if remaining_payload > 0 {
        aeron_agrona::align(
            remaining_payload + data::HEADER_LENGTH,
            crate::frame::FRAME_ALIGNMENT,
        )
    } else {
        0
    };
    num_max_payloads * (max_payload_size + data::HEADER_LENGTH) + last_frame_length
}

/// Frame accessors on a term buffer (`FrameDescriptor` static helpers).
pub mod frame_descriptor {
    use aeron_agrona::AtomicBuffer;

    use crate::frame::{frame_type, FLAGS_FIELD_OFFSET, TYPE_FIELD_OFFSET};

    /// Volatile (acquire) read of the frame length at `term_offset`.
    #[inline]
    pub fn frame_length_volatile(term: &AtomicBuffer<'_>, term_offset: usize) -> i32 {
        term.get_i32_volatile(term_offset)
            .expect("frame within term")
    }

    /// Ordered (release) write of the frame length at `term_offset`.
    #[inline]
    pub fn frame_length_ordered(term: &AtomicBuffer<'_>, term_offset: usize, frame_length: i32) {
        term.put_i32_ordered(term_offset, frame_length)
            .expect("frame within term")
    }

    /// Frame type at `term_offset`.
    #[inline]
    pub fn frame_type(term: &AtomicBuffer<'_>, term_offset: usize) -> u16 {
        term.get_u16(term_offset + TYPE_FIELD_OFFSET)
            .expect("frame within term")
    }

    /// Sets the frame type at `term_offset`.
    #[inline]
    pub fn set_frame_type(term: &AtomicBuffer<'_>, term_offset: usize, frame_type: u16) {
        term.put_u16(term_offset + TYPE_FIELD_OFFSET, frame_type)
            .expect("frame within term")
    }

    /// Frame flags at `term_offset`.
    #[inline]
    pub fn frame_flags(term: &AtomicBuffer<'_>, term_offset: usize) -> u8 {
        term.get_u8(term_offset + FLAGS_FIELD_OFFSET)
            .expect("frame within term")
    }

    /// Sets the frame flags at `term_offset`.
    #[inline]
    pub fn set_frame_flags(term: &AtomicBuffer<'_>, term_offset: usize, flags: u8) {
        term.put_u8(term_offset + FLAGS_FIELD_OFFSET, flags)
            .expect("frame within term")
    }

    /// `true` if the frame at `term_offset` is a padding frame.
    #[inline]
    pub fn is_padding_frame(term: &AtomicBuffer<'_>, term_offset: usize) -> bool {
        frame_type(term, term_offset) == frame_type::PAD
    }
}

/// Borrowed view of a complete log (three terms plus metadata) over any memory region, heap
/// or mapped. The metadata section is the last [`LOG_META_DATA_LENGTH`] bytes.
#[derive(Debug, Clone, Copy)]
pub struct LogBufferView<'a> {
    terms: [AtomicBuffer<'a>; PARTITION_COUNT],
    metadata: LogMetadata<'a>,
    term_length: usize,
}

impl<'a> LogBufferView<'a> {
    /// Splits `buffer` into terms of `term_length` and the trailing metadata section.
    pub fn new(buffer: AtomicBuffer<'a>, term_length: usize) -> Result<Self, LogBufferError> {
        check_term_length(term_length as i64)?;
        let length = buffer.capacity();
        if length < PARTITION_COUNT * term_length + LOG_META_DATA_LENGTH {
            return Err(LogBufferError::InvalidLength {
                length: length as u64,
                reason: format!("too short for 3 terms of {term_length} plus metadata"),
            });
        }
        Ok(Self {
            terms: [
                buffer.view(0, term_length)?,
                buffer.view(term_length, term_length)?,
                buffer.view(2 * term_length, term_length)?,
            ],
            metadata: LogMetadata::new(
                buffer.view(length - LOG_META_DATA_LENGTH, LOG_META_DATA_LENGTH)?,
            )?,
            term_length,
        })
    }

    /// Term length in bytes.
    pub fn term_length(&self) -> usize {
        self.term_length
    }

    /// Term partition `index` (0..3).
    #[inline]
    pub fn term(&self, index: usize) -> AtomicBuffer<'a> {
        self.terms[index]
    }

    /// All term partitions.
    pub fn terms(&self) -> [AtomicBuffer<'a>; PARTITION_COUNT] {
        self.terms
    }

    /// Log metadata.
    pub fn metadata(&self) -> LogMetadata<'a> {
        self.metadata
    }
}

/// Memory-mapped log buffer file: three term buffers plus metadata.
#[derive(Debug)]
pub struct LogBuffers {
    mapped: MappedBuffer,
    term_length: usize,
}

impl LogBuffers {
    /// Creates a new zeroed log file for `term_length` (validated) and maps it. Writes the
    /// term length and page size into the metadata.
    pub fn create(
        path: impl AsRef<Path>,
        term_length: i32,
        file_page_size: i32,
    ) -> Result<Self, LogBufferError> {
        check_term_length(term_length as i64)?;
        check_page_size(file_page_size as i64)?;
        let length = compute_log_length(term_length, file_page_size);
        let mapped = MappedBuffer::create(path, length as usize)?;
        let logs = Self {
            mapped,
            term_length: term_length as usize,
        };
        let metadata = logs.metadata();
        metadata.set_term_length(term_length);
        metadata.set_page_size(file_page_size);
        Ok(logs)
    }

    /// Maps an existing log file, validating its term length and page size.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LogBufferError> {
        let mapped = MappedBuffer::open(path)?;
        let length = mapped.capacity();
        if length < LOG_META_DATA_LENGTH {
            return Err(LogBufferError::InvalidLength {
                length: length as u64,
                reason: format!("less than min length of {LOG_META_DATA_LENGTH}"),
            });
        }
        let metadata = LogMetadata::new(
            mapped
                .buffer()
                .view(length - LOG_META_DATA_LENGTH, LOG_META_DATA_LENGTH)?,
        )?;
        let term_length = metadata.term_length();
        check_term_length(term_length as i64)?;
        check_page_size(metadata.page_size() as i64)?;
        if (term_length as usize) * PARTITION_COUNT + LOG_META_DATA_LENGTH > length {
            return Err(LogBufferError::InvalidLength {
                length: length as u64,
                reason: format!("too short for 3 terms of {term_length}"),
            });
        }
        Ok(Self {
            mapped,
            term_length: term_length as usize,
        })
    }

    /// Term length in bytes.
    pub fn term_length(&self) -> usize {
        self.term_length
    }

    /// View of term partition `index` (0..3).
    pub fn term_buffer(&self, index: usize) -> AtomicBuffer<'_> {
        assert!(
            index < PARTITION_COUNT,
            "partition index {index} out of range"
        );
        self.mapped
            .buffer()
            .view(index * self.term_length, self.term_length)
            .expect("term within mapping")
    }

    /// Views of all three term partitions.
    pub fn term_buffers(&self) -> [AtomicBuffer<'_>; PARTITION_COUNT] {
        [
            self.term_buffer(0),
            self.term_buffer(1),
            self.term_buffer(2),
        ]
    }

    /// Log metadata view.
    pub fn metadata(&self) -> LogMetadata<'_> {
        let length = self.mapped.capacity();
        LogMetadata::new(
            self.mapped
                .buffer()
                .view(length - LOG_META_DATA_LENGTH, LOG_META_DATA_LENGTH)
                .expect("metadata within mapping"),
        )
        .expect("metadata aligned")
    }

    /// Whole mapping.
    pub fn buffer(&self) -> AtomicBuffer<'_> {
        self.mapped.buffer()
    }

    /// Terms and metadata as a [`LogBufferView`].
    pub fn view(&self) -> LogBufferView<'_> {
        LogBufferView::new(self.mapped.buffer(), self.term_length).expect("validated log buffer")
    }

    /// View not tied to the borrow of `self`, for long-lived state that also owns the log.
    ///
    /// # Safety
    ///
    /// The caller must keep this `LogBuffers` alive (e.g. via an `Arc` stored next to the
    /// view) for as long as the returned view or anything derived from it is used.
    pub unsafe fn detached_view(&self) -> LogBufferView<'static> {
        // SAFETY: forwarded to the caller per this function's contract.
        let buffer = unsafe { self.mapped.detached_buffer() };
        LogBufferView::new(buffer, self.term_length).expect("validated log buffer")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn term_length_validation() {
        assert!(check_term_length(64 * 1024).is_ok());
        assert!(check_term_length(1 << 30).is_ok());
        for bad in [0, -65536, 32 * 1024, 64 * 1024 + 1, 3 << 20, 1 << 31] {
            assert!(
                matches!(
                    check_term_length(bad),
                    Err(LogBufferError::InvalidTermLength(_))
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn log_length_matches_upstream_formula() {
        assert_eq!(compute_log_length(64 * 1024, 4096), 3 * 65536 + 4096);
        assert_eq!(
            compute_log_length(64 * 1024, 2 * 1024 * 1024),
            2 * 1024 * 1024
        );
    }

    #[test]
    fn tail_packing() {
        let raw = pack_tail(-7, 4096);
        assert_eq!(term_id(raw), -7);
        assert_eq!(term_offset(raw, 65536), 4096);
        assert_eq!(term_offset(pack_tail(1, 70000), 65536), 65536);
    }

    #[test]
    fn create_open_and_rotate() {
        let path =
            std::env::temp_dir().join(format!("aeron-logbuffer-{}.logbuffer", std::process::id()));
        {
            let logs = LogBuffers::create(&path, 64 * 1024, 4096).unwrap();
            let meta = logs.metadata();
            meta.set_initial_term_id(10);
            // As upstream: partition 0 starts at the initial term, the others one cycle behind.
            meta.initialise_tail_with_term_id(0, 10);
            meta.initialise_tail_with_term_id(1, 10 + 1 - PARTITION_COUNT as i32);
            meta.initialise_tail_with_term_id(2, 10 + 2 - PARTITION_COUNT as i32);
            assert!(meta.rotate_log(0, 10));
            assert_eq!(meta.active_term_count(), 1);
            assert_eq!(term_id(meta.raw_tail_volatile(1)), 11);
            let mut header = [0u8; data::HEADER_LENGTH];
            header[6] = 1;
            meta.store_default_frame_header(&header);
            meta.apply_default_header(&logs.term_buffer(1), 64).unwrap();
            assert_eq!(logs.term_buffer(1).get_u8(70).unwrap(), 1);
        }
        let logs = LogBuffers::open(&path).unwrap();
        assert_eq!(logs.term_length(), 64 * 1024);
        assert_eq!(logs.metadata().initial_term_id(), 10);
        assert_eq!(logs.metadata().page_size(), 4096);
        drop(logs);
        std::fs::remove_file(&path).unwrap();
    }
}
