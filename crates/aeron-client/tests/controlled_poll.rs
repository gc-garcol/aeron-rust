//! Controlled poll actions and orphan fragment handling (Req 15.3, 15.4, 15.7).

mod common;

use aeron_client::{
    AppendOutcome, ControlledPollAction, ExclusiveTermAppender, FragmentAssembler, Header, Image,
    LocalPosition,
};
use aeron_protocol::frame::data;
use aeron_protocol::logbuffer::TERM_MIN_LENGTH;

const TERM_LENGTH: usize = TERM_MIN_LENGTH as usize;
const MTU: i32 = 1408;

/// Appends `count` messages "m0", "m1", ... and returns the position after each.
fn publish(appender: &mut ExclusiveTermAppender<'_>, count: usize) -> Vec<i64> {
    (0..count)
        .map(|i| {
            match appender
                .append(&[format!("m{i}").as_bytes()], None)
                .unwrap()
            {
                AppendOutcome::Position(p) => p,
                other => panic!("{other:?}"),
            }
        })
        .collect()
}

#[test]
fn abort_keeps_position_and_redelivers() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 3);
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");

    let mut seen = Vec::new();
    let n = image.controlled_poll(
        |buf, _| {
            seen.push(buf.to_vec());
            if buf == b"m1" {
                ControlledPollAction::Abort
            } else {
                ControlledPollAction::Continue
            }
        },
        10,
    );
    // m0 consumed, m1 aborted: not counted and not consumed.
    assert_eq!(n, 1);
    assert_eq!(image.position(), positions[0]);
    assert_eq!(seen, vec![b"m0".to_vec(), b"m1".to_vec()]);

    // Aborting the first fragment leaves the position untouched.
    assert_eq!(
        image.controlled_poll(|_, _| ControlledPollAction::Abort, 10),
        0
    );
    assert_eq!(image.position(), positions[0]);

    // Redelivered on the next poll.
    let mut again = Vec::new();
    image.controlled_poll(
        |buf, _| {
            again.push(buf.to_vec());
            ControlledPollAction::Continue
        },
        10,
    );
    assert_eq!(again, vec![b"m1".to_vec(), b"m2".to_vec()]);
    assert_eq!(image.position(), positions[2]);
}

#[test]
fn break_consumes_current_and_stops() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 3);
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");

    let mut seen = Vec::new();
    let n = image.controlled_poll(
        |buf, _| {
            seen.push(buf.to_vec());
            ControlledPollAction::Break
        },
        10,
    );
    assert_eq!(n, 1);
    assert_eq!(seen, vec![b"m0".to_vec()]);
    assert_eq!(image.position(), positions[0]);
}

#[test]
fn commit_publishes_position_during_poll() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 3);
    let position = LocalPosition::new(0);
    let image = Image::new(log, &position, common::SESSION_ID, 1, 2, "t");

    let mut observed = Vec::new();
    let n = image.controlled_poll(
        |buf, header| {
            // Position as seen through the counter while still inside the poll.
            observed.push((
                buf.to_vec(),
                aeron_client::Position::get(&&position),
                header.position(),
            ));
            if buf == b"m0" {
                ControlledPollAction::Commit
            } else if buf == b"m2" {
                ControlledPollAction::Abort
            } else {
                ControlledPollAction::Continue
            }
        },
        10,
    );
    assert_eq!(n, 2);
    // After COMMIT on m0 the counter already reflects m0 when m1 is delivered.
    assert_eq!(observed[1], (b"m1".to_vec(), positions[0], positions[1]));
    // ABORT on m2 rewinds only to the last fragment, keeping m1 consumed.
    assert_eq!(image.position(), positions[1]);
}

#[test]
fn continue_consumes_up_to_fragment_limit() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 5);
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");
    assert_eq!(
        image.controlled_poll(|_, _| ControlledPollAction::Continue, 3),
        3
    );
    assert_eq!(image.position(), positions[2]);
    assert_eq!(
        image.controlled_poll(|_, _| ControlledPollAction::Continue, 3),
        2
    );
    assert_eq!(image.position(), positions[4]);
}

#[test]
fn bounded_poll_stops_at_limit_position() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 4);
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");
    let mut count = 0;
    assert_eq!(image.bounded_poll(|_, _| count += 1, positions[1], 10), 2);
    assert_eq!(image.position(), positions[1]);
    assert_eq!(image.bounded_poll(|_, _| {}, positions[1], 10), 0);
}

#[test]
fn block_poll_returns_whole_frames() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let positions = publish(&mut appender, 3);
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");
    let mut blocks = Vec::new();
    // Limit of 40 bytes only fits the first 32-byte-aligned frame (m0 = 34 bytes -> 64).
    assert_eq!(
        image.block_poll(|b, s, t| blocks.push((b.len(), s, t)), 40),
        0
    );
    let len = image.block_poll(|b, s, t| blocks.push((b.len(), s, t)), 1024) as i64;
    assert_eq!(len, positions[2]);
    assert_eq!(blocks, vec![(positions[2] as usize, common::SESSION_ID, 0)]);
    let mut raw = Vec::new();
    assert_eq!(image.raw_poll(|o, b, _, _| raw.push((o, b.len())), 1024), 0);
    publish(&mut appender, 1);
    assert_eq!(
        image.raw_poll(|o, b, _, _| raw.push((o, b.len())), 1024),
        64
    );
    assert_eq!(raw, vec![(positions[2] as u64, 64)]);
}

/// Writes fragments of a 3-fragment message for `session_id` into the log directly so they can
/// be fed to the assembler selectively.
#[test]
fn orphan_middle_fragment_is_discarded_and_session_reset() {
    let backing = common::new_log(TERM_LENGTH, MTU, 0);
    let log = common::view(&backing, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log);
    let max_payload = appender.max_payload_length();
    let big: Vec<u8> = (0..max_payload * 2 + 100).map(|i| i as u8).collect();
    appender.append(&[&big], None).unwrap();
    appender.append(&[b"after"], None).unwrap();
    let image = Image::new(log, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");

    // Collect the raw fragments (payload + header bytes).
    let mut fragments: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    image.poll(|b, h| fragments.push((b.to_vec(), h.bytes().to_vec())), 10);
    assert_eq!(fragments.len(), 4);
    assert_eq!(fragments[0].1[5], data::BEGIN_FLAG);
    assert_eq!(fragments[1].1[5], 0);
    assert_eq!(fragments[2].1[5], data::END_FLAG);

    let mut delivered = Vec::new();
    let mut assembler =
        FragmentAssembler::new(|b: &[u8], _: &Header<'_>| delivered.push(b.to_vec()));
    let feed = |assembler: &mut FragmentAssembler<_>, i: usize| {
        let (payload, header) = &fragments[i];
        assembler.on_fragment(payload, &Header::new(header, 0, 16));
    };

    // Middle and end fragments without a BEGIN are orphans: dropped, nothing delivered.
    feed(&mut assembler, 1);
    feed(&mut assembler, 2);
    // BEGIN followed by a gap (missing middle): the END no longer continues the message,
    // so it is discarded and the session state reset.
    feed(&mut assembler, 0);
    feed(&mut assembler, 2);
    // A subsequent orphan middle fragment after the reset is also ignored.
    feed(&mut assembler, 1);
    // Unfragmented messages still flow.
    feed(&mut assembler, 3);
    // A complete sequence reassembles correctly after the resets.
    feed(&mut assembler, 0);
    feed(&mut assembler, 1);
    feed(&mut assembler, 2);
    drop(assembler);

    assert_eq!(delivered, vec![b"after".to_vec(), big]);
}

#[test]
fn interleaved_sessions_reassemble_independently() {
    let backing_a = common::new_log(TERM_LENGTH, MTU, 0);
    let log_a = common::view(&backing_a, TERM_LENGTH);
    let mut appender = ExclusiveTermAppender::new(log_a);
    let msg_a = vec![0xAAu8; 3000];
    appender.append(&[&msg_a], None).unwrap();

    let image = Image::new(log_a, LocalPosition::new(0), common::SESSION_ID, 1, 2, "t");
    let mut fragments: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    image.poll(|b, h| fragments.push((b.to_vec(), h.bytes().to_vec())), 10);
    // Same fragments re-labelled as a second session.
    let other: Vec<(Vec<u8>, Vec<u8>)> = fragments
        .iter()
        .map(|(p, h)| {
            let mut h = h.clone();
            h[12..16].copy_from_slice(&99i32.to_le_bytes());
            (p.iter().map(|b| !b).collect(), h)
        })
        .collect();

    let mut delivered = Vec::new();
    let mut assembler = FragmentAssembler::new(|b: &[u8], h: &Header<'_>| {
        delivered.push((h.session_id(), b.to_vec()))
    });
    for i in 0..fragments.len() {
        assembler.on_fragment(&fragments[i].0, &Header::new(&fragments[i].1, 0, 16));
        assembler.on_fragment(&other[i].0, &Header::new(&other[i].1, 0, 16));
    }
    drop(assembler);
    assert_eq!(delivered.len(), 2);
    assert_eq!(delivered[0], (common::SESSION_ID, msg_a.clone()));
    assert_eq!(
        delivered[1],
        (99, msg_a.iter().map(|b| !b).collect::<Vec<u8>>())
    );
}
