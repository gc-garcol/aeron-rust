//! `ExclusivePublication::offer_block`, used by replay: valid blocks are appended as-is and
//! malformed blocks are rejected without changing the position (Req 19.1).

mod common;

use aeron_client::{AppendError, FragmentAssembler, Header, OfferResult};
use aeron_protocol::frame::{data, frame_type};
use common::{wait, Env};

/// One unfragmented DATA frame of `payload` at `term_offset`.
fn frame(
    session_id: i32,
    stream_id: i32,
    term_id: i32,
    term_offset: usize,
    payload: &[u8],
) -> Vec<u8> {
    let frame_length = data::HEADER_LENGTH + payload.len();
    let aligned = frame_length.div_ceil(32) * 32;
    let mut f = vec![0u8; aligned];
    f[0..4].copy_from_slice(&(frame_length as i32).to_le_bytes());
    f[4] = 0;
    f[5] = data::BEGIN_AND_END_FLAGS;
    f[6..8].copy_from_slice(&frame_type::DATA.to_le_bytes());
    f[data::TERM_OFFSET_FIELD_OFFSET..data::TERM_OFFSET_FIELD_OFFSET + 4]
        .copy_from_slice(&(term_offset as i32).to_le_bytes());
    f[data::SESSION_ID_FIELD_OFFSET..data::SESSION_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&session_id.to_le_bytes());
    f[data::STREAM_ID_FIELD_OFFSET..data::STREAM_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&stream_id.to_le_bytes());
    f[data::TERM_ID_FIELD_OFFSET..data::TERM_ID_FIELD_OFFSET + 4]
        .copy_from_slice(&term_id.to_le_bytes());
    f[data::HEADER_LENGTH..frame_length].copy_from_slice(payload);
    f
}

#[test]
fn offer_block_appends_valid_blocks_and_rejects_malformed_ones() {
    let env = Env::new("offer-block");
    let aeron = env.client();
    let subscription = aeron.add_subscription("aeron:ipc", 7).unwrap();
    let mut publication = aeron
        .add_exclusive_publication("aeron:ipc?term-length=64k", 7)
        .unwrap();
    wait(|| publication.is_connected());
    let (session, stream, term_id) = (
        publication.session_id(),
        publication.stream_id(),
        publication.initial_term_id(),
    );

    let mut block = frame(session, stream, term_id, 0, b"first");
    block.extend(frame(session, stream, term_id, 64, b"second"));
    let result = publication.offer_block(&block).unwrap();
    assert_eq!(result, OfferResult::Position(block.len() as i64));

    let at = block.len();
    let rejected = [
        frame(session + 1, stream, term_id, at, b"x"),
        frame(session, stream + 1, term_id, at, b"x"),
        frame(session, stream, term_id + 1, at, b"x"),
        frame(session, stream, term_id, at + 32, b"x"),
        frame(session, stream, term_id, at, b"x")[..40].to_vec(),
    ];
    for bad in &rejected {
        assert!(matches!(
            publication.offer_block(bad),
            Err(AppendError::InvalidBlock(_))
        ));
    }
    let mut padding_first = frame(session, stream, term_id, at, b"x");
    padding_first[6..8].copy_from_slice(&frame_type::PAD.to_le_bytes());
    assert!(publication.offer_block(&padding_first).is_err());
    assert_eq!(publication.position(), block.len() as i64);

    let mut received = Vec::new();
    let mut assembler = FragmentAssembler::new(|b: &[u8], h: &Header<'_>| {
        received.push((b.to_vec(), h.session_id()))
    });
    wait(|| {
        subscription.poll(|b, h| assembler.on_fragment(b, h), 10);
        subscription.images()[0].position() == block.len() as i64
    });
    drop(assembler);
    assert_eq!(
        received,
        vec![(b"first".to_vec(), session), (b"second".to_vec(), session)]
    );
}
