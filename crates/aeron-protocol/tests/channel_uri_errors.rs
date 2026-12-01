//! Invalid channel URIs (Req 6.3).

use aeron_protocol::{ChannelUri, UriError};

fn err(input: &str) -> UriError {
    ChannelUri::parse(input).expect_err(input)
}

#[test]
fn bad_prefix() {
    for input in [
        "",
        "aeron",
        "udp?endpoint=x",
        "aeron-spy:udp",
        "Aeron:udp",
        "aeron-spy:",
        "xaeron:udp",
    ] {
        let e = err(input);
        assert!(e.cause.contains("must start with 'aeron:'"), "{input}: {e}");
    }
    assert_eq!(err("udp").position, 0);
    // With the spy prefix, the scheme is expected right after it.
    assert_eq!(err("aeron-spy:udp").position, 10);
}

#[test]
fn unsupported_media() {
    let e = err("aeron:tcp?endpoint=localhost:1");
    assert_eq!(e.position, 6);
    assert!(e.cause.contains("unknown media: 'tcp'"), "{e}");

    let e = err("aeron:");
    assert_eq!(e.position, 6);
    assert!(e.cause.contains("unknown media: ''"), "{e}");

    let e = err("aeron-spy:aeron:udpx");
    assert_eq!(e.position, 16);
    assert!(e.cause.contains("unknown media"), "{e}");
}

#[test]
fn separators_inside_media() {
    let e = err("aeron:udp:extra");
    assert_eq!(e.position, 9);
    assert!(e.cause.contains("':' within media"), "{e}");
    assert_eq!(err("aeron:ud|p").position, 8);
    assert_eq!(err("aeron:udp=1").position, 9);
}

#[test]
fn malformed_key_value_pairs() {
    // Empty key.
    let e = err("aeron:udp?=value");
    assert_eq!(e.position, 10);
    assert!(e.cause.contains("empty key"), "{e}");
    let e = err("aeron:udp?endpoint=x|=y");
    assert_eq!(e.position, 21);
    assert!(e.cause.contains("empty key"), "{e}");

    // Key terminated by `|` without a value.
    let e = err("aeron:udp?endpoint|ttl=1");
    assert_eq!(e.position, 18);
    assert!(e.cause.contains("invalid end of key"), "{e}");

    // Input ends while reading a key (including a trailing `?` or `|`).
    for input in ["aeron:udp?", "aeron:udp?endpoint", "aeron:udp?endpoint=x|"] {
        let e = err(input);
        assert_eq!(e.position, input.len(), "{input}");
        assert!(e.cause.contains("no more input"), "{input}: {e}");
    }
}

#[test]
fn error_display_includes_position_and_cause() {
    let e = err("aeron:udp?=v");
    assert_eq!(
        e.to_string(),
        "invalid channel URI at index 10: empty key not allowed"
    );
}
