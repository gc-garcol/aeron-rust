use std::collections::BTreeMap;

use aeron_protocol::uri::{param, SPY_PREFIX};
use aeron_protocol::{ChannelUri, ChannelUriParser, ChannelUriPrinter, Media};
use proptest::prelude::*;

/// Keys: known parameter names or arbitrary printable text without `=` / `|`.
fn key() -> impl Strategy<Value = String> {
    prop_oneof![
        prop::sample::select(param::ALL).prop_map(str::to_string),
        "[a-zA-Z0-9._:/,-]{1,16}",
    ]
}

/// Values: any text without `|` (may be empty and may contain `=`, `:` or unicode).
fn value() -> impl Strategy<Value = String> {
    "[^|]{0,24}"
}

fn channel_uri() -> impl Strategy<Value = ChannelUri> {
    (
        any::<bool>(),
        prop_oneof![Just(Media::Udp), Just(Media::Ipc)],
        prop::collection::btree_map(key(), value(), 0..8),
    )
        .prop_map(
            |(spy, media, params): (bool, Media, BTreeMap<String, String>)| ChannelUri {
                prefix: spy.then(|| SPY_PREFIX.to_string()),
                media,
                params,
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    // Feature: aeron-rust-port, Property 7: For all valid ChannelUri values u, printing u and then parsing the result produces a ChannelUri equivalent to u.
    #[test]
    fn channel_uri_print_parse_round_trip(uri in channel_uri()) {
        let printed = ChannelUriPrinter::print(&uri);
        let parsed = ChannelUriParser::parse(&printed).unwrap();
        prop_assert_eq!(&parsed, &uri);
        // Printing is canonical: re-printing the parsed value gives the same string.
        prop_assert_eq!(ChannelUriPrinter::print(&parsed), printed);
    }
}
