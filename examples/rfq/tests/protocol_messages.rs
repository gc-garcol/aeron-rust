//! Message encode/decode and every decoding error path (task 2.2; Req 2.1, 2.5-2.8).

use rfq_example::protocol::*;

fn corr(s: &str) -> Correlation {
    Correlation::new(s).unwrap()
}

fn cusip(s: &str) -> Cusip {
    Cusip::new(s).unwrap()
}

fn create() -> Message {
    CreateRfqCommand {
        correlation: corr("c-1"),
        expire_time_ms: 1_700_000_030_000,
        quantity: 250,
        requester_side: Side::Sell,
        cusip: cusip("037833100"),
        requester_user_id: 500,
    }
    .into()
}

fn list(n: usize) -> Message {
    InstrumentsList {
        correlation: corr("l"),
        values: (0..n)
            .map(|i| InstrumentEntry {
                cusip: cusip(&format!("C{i}")),
                enabled: if i % 2 == 0 {
                    BooleanType::True
                } else {
                    BooleanType::False
                },
                min_size: i as i32 * 10,
            })
            .collect(),
    }
    .into()
}

#[test]
fn schema_has_28_message_types_with_distinct_ids() {
    assert_eq!(MESSAGE_TYPES.len(), 28);
    let mut ids: Vec<u16> = MESSAGE_TYPES.iter().map(|t| t.1).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 28);
    assert!(!ids.contains(&113));
}

#[test]
fn encode_writes_header_and_block() {
    let bytes = create().to_bytes().unwrap();
    assert_eq!(bytes.len(), 8 + 69);
    let h = MessageHeader::decode(&bytes).unwrap();
    assert_eq!(
        h,
        MessageHeader {
            block_length: 69,
            template_id: 106,
            schema_id: 101,
            version: 1
        }
    );
    assert_eq!(Message::decode(&bytes).unwrap(), create());
    assert_eq!(create().name(), "CreateRfqCommand");
    assert_eq!(create().template_id(), 106);
}

#[test]
fn encode_appends_and_reports_length() {
    let mut out = vec![9, 9];
    let n = create().encode(&mut out).unwrap();
    assert_eq!(n, 77);
    assert_eq!(out.len(), 79);
    assert_eq!(&out[..2], &[9, 9]);
    assert_eq!(Message::decode(&out[2..]).unwrap(), create());
}

#[test]
fn group_round_trip_and_length() {
    for n in [0, 1, 5] {
        let m = list(n);
        let bytes = m.to_bytes().unwrap();
        assert_eq!(bytes.len(), 8 + 36 + 4 + n * 17);
        assert_eq!(Message::decode(&bytes).unwrap(), m);
    }
}

#[test]
fn oversized_group_is_an_error_and_writes_nothing() {
    let m = list(65_536);
    let mut out = vec![1];
    assert_eq!(m.encode(&mut out), Err(CodecError::GroupTooLarge(65_536)));
    assert_eq!(out, vec![1]);
}

#[test]
fn short_header_is_truncated() {
    let bytes = create().to_bytes().unwrap();
    assert!(matches!(
        Message::decode(&bytes[..7]),
        Err(CodecError::Truncated { needed: 8, .. })
    ));
    assert!(matches!(
        Message::decode(&[]),
        Err(CodecError::Truncated { .. })
    ));
}

#[test]
fn wrong_schema_is_reported() {
    let mut bytes = create().to_bytes().unwrap();
    bytes[4] = 111;
    assert_eq!(Message::decode(&bytes), Err(CodecError::WrongSchema(111)));
}

#[test]
fn unknown_template_is_reported() {
    let mut bytes = create().to_bytes().unwrap();
    for id in [0u16, 99, 113, 129, 0xffff] {
        bytes[2..4].copy_from_slice(&id.to_le_bytes());
        assert_eq!(
            Message::decode(&bytes),
            Err(CodecError::UnknownTemplate(id))
        );
    }
}

#[test]
fn block_shorter_than_fields_is_reported() {
    let mut bytes = create().to_bytes().unwrap();
    bytes[0..2].copy_from_slice(&68u16.to_le_bytes());
    assert_eq!(
        Message::decode(&bytes),
        Err(CodecError::BlockTooShort {
            template_id: 106,
            block_length: 68
        })
    );
}

#[test]
fn truncated_body_is_reported() {
    let bytes = create().to_bytes().unwrap();
    assert_eq!(
        Message::decode(&bytes[..76]),
        Err(CodecError::Truncated {
            needed: 77,
            available: 76
        })
    );
}

#[test]
fn truncated_group_is_reported() {
    let bytes = list(2).to_bytes().unwrap();
    // Missing group header.
    assert!(matches!(
        Message::decode(&bytes[..44 + 3]),
        Err(CodecError::Truncated { .. })
    ));
    // Missing part of the last entry.
    assert!(matches!(
        Message::decode(&bytes[..bytes.len() - 1]),
        Err(CodecError::Truncated { .. })
    ));
}

#[test]
fn group_entry_block_too_short_is_reported() {
    let mut bytes = list(1).to_bytes().unwrap();
    bytes[44..46].copy_from_slice(&16u16.to_le_bytes());
    assert_eq!(
        Message::decode(&bytes),
        Err(CodecError::BlockTooShort {
            template_id: 119,
            block_length: 16
        })
    );
}

#[test]
fn longer_group_entries_from_newer_versions_are_skipped() {
    let m = list(2);
    let bytes = m.to_bytes().unwrap();
    let mut wide = bytes[..44].to_vec();
    wide.extend_from_slice(&20u16.to_le_bytes());
    wide.extend_from_slice(&2u16.to_le_bytes());
    for i in 0..2 {
        let at = 48 + i * 17;
        wide.extend_from_slice(&bytes[at..at + 17]);
        wide.extend_from_slice(&[0xee; 3]);
    }
    assert_eq!(Message::decode(&wide).unwrap(), m);
}

#[test]
fn bad_enum_value_is_reported() {
    let mut bytes = create().to_bytes().unwrap();
    bytes[8 + 52..8 + 56].copy_from_slice(&7i32.to_le_bytes());
    assert_eq!(
        Message::decode(&bytes),
        Err(CodecError::UnknownEnumValue {
            type_name: "Side",
            value: 7
        })
    );
}

#[test]
fn non_ascii_string_is_reported() {
    let mut bytes = create().to_bytes().unwrap();
    bytes[8 + 56] = 0xc3;
    assert_eq!(Message::decode(&bytes), Err(CodecError::NonAscii));
}

#[test]
fn longer_block_from_newer_version_is_skipped() {
    let bytes = create().to_bytes().unwrap();
    let mut newer = bytes.clone();
    newer[0..2].copy_from_slice(&75u16.to_le_bytes());
    newer[6..8].copy_from_slice(&2u16.to_le_bytes());
    newer.extend_from_slice(&[0xab; 6]);
    assert_eq!(Message::decode(&newer).unwrap(), create());
}

#[test]
fn trailing_bytes_are_ignored() {
    let mut bytes = create().to_bytes().unwrap();
    bytes.extend_from_slice(&[1, 2, 3]);
    assert_eq!(Message::decode(&bytes).unwrap(), create());
}
