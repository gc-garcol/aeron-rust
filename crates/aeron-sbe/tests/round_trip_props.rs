//! SBE encode/decode round trip for every template of every schema (Req 16.2, 16.5).

use aeron_sbe::{archive, archive_mark, cluster, cluster_mark};
use proptest::prelude::*;

/// Deterministic value source seeded by proptest.
fn source(seed: u64) -> impl FnMut() -> u64 {
    let mut state = seed | 1;
    move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    }
}

macro_rules! round_trip {
    ($schema:ident, $seed:expr) => {{
        for &template_id in $schema::TEMPLATE_IDS {
            let mut next = source($seed ^ template_id as u64);
            let message = $schema::Message::arbitrary(template_id, &mut next).unwrap();
            let mut bytes = Vec::new();
            let written = message.encode(&mut bytes).unwrap();
            prop_assert_eq!(written, bytes.len());
            let decoded = $schema::Message::decode(&bytes).unwrap();
            prop_assert_eq!(&decoded, &message, "template {}", template_id);
            prop_assert_eq!(decoded.template_id(), template_id);
        }
    }};
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: aeron-rust-port, Property 13: For all valid SBE messages m of any template,
    // encoding m and then decoding produces a message equal to m.
    #[test]
    fn sbe_message_round_trip(seed in any::<u64>()) {
        round_trip!(archive, seed);
        round_trip!(archive_mark, seed);
        round_trip!(cluster, seed);
        round_trip!(cluster_mark, seed);
    }
}
