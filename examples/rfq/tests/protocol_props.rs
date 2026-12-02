//! Codec round-trip and decoder robustness (task 2.4; Req 2.7-2.10, 18.1).

mod common;

use common::gen;
use proptest::prelude::*;
use rfq_example::protocol::*;

fn expected_length(m: &Message) -> usize {
    let block = MESSAGE_TYPES
        .iter()
        .find(|t| t.1 == m.template_id())
        .unwrap()
        .2 as usize;
    match m {
        Message::InstrumentsList(l) => 8 + block + 4 + l.values.len() * 17,
        _ => 8 + block,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    // Feature: rfq-example, Property 1: Codec round-trip
    #[test]
    fn prop_codec_round_trip(m in gen::message()) {
        let bytes = m.to_bytes().unwrap();
        prop_assert_eq!(bytes.len(), expected_length(&m));
        prop_assert_eq!(Message::decode(&bytes).unwrap(), m);
    }

    // Feature: rfq-example, Property 2: Decoder robustness
    #[test]
    fn prop_decoder_never_panics_on_arbitrary_bytes(b in proptest::collection::vec(any::<u8>(), 0..200)) {
        let _ = Message::decode(&b);
    }

    // Feature: rfq-example, Property 2: Decoder robustness
    #[test]
    fn prop_decoder_never_panics_on_mutated_messages(
        m in gen::message(),
        flips in proptest::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..6),
    ) {
        let mut bytes = m.to_bytes().unwrap();
        for (i, v) in flips {
            let at = i.index(bytes.len());
            bytes[at] = v;
        }
        let _ = Message::decode(&bytes);
    }

    // Feature: rfq-example, Property 2: Decoder robustness
    #[test]
    fn prop_every_proper_prefix_is_an_error(m in gen::message()) {
        let bytes = m.to_bytes().unwrap();
        for len in 0..bytes.len() {
            let r = Message::decode(&bytes[..len]);
            prop_assert!(matches!(r, Err(CodecError::Truncated { .. })), "prefix {} gave {:?}", len, r);
        }
    }

    // Feature: rfq-example, Property 2: Decoder robustness
    #[test]
    fn prop_wrong_schema_and_unknown_template_are_reported(
        m in gen::message(),
        schema in any::<u16>().prop_filter("not 101", |s| *s != SCHEMA_ID),
        template in any::<u16>().prop_filter("unknown", |t| !MESSAGE_TYPES.iter().any(|x| x.1 == *t)),
    ) {
        let bytes = m.to_bytes().unwrap();
        let mut wrong = bytes.clone();
        wrong[4..6].copy_from_slice(&schema.to_le_bytes());
        prop_assert_eq!(Message::decode(&wrong), Err(CodecError::WrongSchema(schema)));
        let mut unknown = bytes;
        unknown[2..4].copy_from_slice(&template.to_le_bytes());
        prop_assert_eq!(Message::decode(&unknown), Err(CodecError::UnknownTemplate(template)));
    }
}
