//! Header, fixed-length strings and enums of the RFQ schema (task 2.1; Req 2.2-2.5).

use proptest::prelude::*;
use rfq_example::protocol::*;

#[test]
fn header_round_trip_is_little_endian() {
    let h = MessageHeader {
        block_length: 69,
        template_id: 106,
        schema_id: SCHEMA_ID,
        version: SCHEMA_VERSION,
    };
    let mut out = Vec::new();
    h.encode(&mut out);
    assert_eq!(out, [69, 0, 106, 0, 101, 0, 1, 0]);
    assert_eq!(MessageHeader::decode(&out).unwrap(), h);
}

#[test]
fn short_header_is_truncated() {
    assert_eq!(
        MessageHeader::decode(&[1, 2, 3]),
        Err(CodecError::Truncated {
            needed: 8,
            available: 3
        })
    );
}

fn enum_values<T: Copy + std::fmt::Debug + PartialEq + TryFrom<i32, Error = CodecError>>(
    all: &[T],
    value: impl Fn(T) -> i32,
    name: impl Fn(T) -> &'static str,
    expected: &[(&str, i32)],
) {
    let got: Vec<(&str, i32)> = all.iter().map(|&v| (name(v), value(v))).collect();
    assert_eq!(got, expected);
    for &v in all {
        assert_eq!(T::try_from(value(v)), Ok(v));
    }
}

#[test]
fn enums_have_upstream_names_and_values() {
    enum_values(
        BooleanType::ALL,
        BooleanType::value,
        BooleanType::name,
        &[("FALSE", 0), ("TRUE", 1)],
    );
    enum_values(
        RequestResult::ALL,
        RequestResult::value,
        RequestResult::name,
        &[("SUCCESS", 0), ("ERROR", 1)],
    );
    enum_values(
        Side::ALL,
        Side::value,
        Side::name,
        &[("BUY", 0), ("SELL", 1)],
    );
    enum_values(
        CreateRfqResult::ALL,
        CreateRfqResult::value,
        CreateRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_CUSIP", 2),
            ("INSTRUMENT_MIN_SIZE_NOT_MET", 3),
            ("INSTRUMENT_NOT_ENABLED", 4),
            ("RFQ_EXPIRES_IN_PAST", 5),
        ],
    );
    enum_values(
        CounterRfqResult::ALL,
        CounterRfqResult::value,
        CounterRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_RFQ", 2),
            ("CANNOT_COUNTER_OWN_PRICE", 3),
            ("CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH", 4),
            ("INVALID_TRANSITION", 5),
        ],
    );
    enum_values(
        AcceptRfqResult::ALL,
        AcceptRfqResult::value,
        AcceptRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_RFQ", 2),
            ("CANNOT_ACCEPT_OWN_PRICE", 3),
            ("CANNOT_ACCEPT_RFQ_NOT_INVOLVED_WITH", 4),
            ("INVALID_TRANSITION", 5),
        ],
    );
    enum_values(
        RejectRfqResult::ALL,
        RejectRfqResult::value,
        RejectRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_RFQ", 2),
            ("CANNOT_REJECT_OWN_PRICE", 3),
            ("CANNOT_REJECT_RFQ_NOT_INVOLVED_WITH", 4),
            ("INVALID_TRANSITION", 5),
        ],
    );
    enum_values(
        CancelRfqResult::ALL,
        CancelRfqResult::value,
        CancelRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_RFQ", 2),
            ("INVALID_TRANSITION", 3),
            ("CANNOT_CANCEL_USER_NOT_REQUESTER", 4),
        ],
    );
    enum_values(
        QuoteRfqResult::ALL,
        QuoteRfqResult::value,
        QuoteRfqResult::name,
        &[
            ("SUCCESS", 0),
            ("UNKNOWN_USER", 1),
            ("UNKNOWN_RFQ", 2),
            ("INVALID_TRANSITION", 3),
            ("ANOTHER_USER_RESPONDED", 4),
            ("CANNOT_QUOTE_OWN_RFQ", 5),
        ],
    );
}

#[test]
fn unknown_enum_values_are_errors() {
    assert_eq!(
        Side::try_from(2),
        Err(CodecError::UnknownEnumValue {
            type_name: "Side",
            value: 2
        })
    );
    assert!(BooleanType::try_from(-1).is_err());
    assert!(QuoteRfqResult::try_from(6).is_err());
    assert!(CancelRfqResult::try_from(i32::MIN).is_err());
}

#[test]
fn fixed_str_pads_with_nul_and_reads_to_first_nul() {
    let c = Cusip::new("ABC").unwrap();
    let mut buf = [0xffu8; 9];
    c.write(&mut buf);
    assert_eq!(&buf, b"ABC\0\0\0\0\0\0");
    assert_eq!(Cusip::read(&buf).unwrap(), c);
    // Full-length value has no terminator.
    let full = Cusip::new("123456789").unwrap();
    full.write(&mut buf);
    assert_eq!(&buf, b"123456789");
    assert_eq!(Cusip::read(&buf).unwrap().as_str(), "123456789");
    // Bytes after the first NUL are ignored.
    assert_eq!(Cusip::read(b"AB\0CD\0\0\0\0").unwrap().as_str(), "AB");
    assert_eq!(Cusip::read(&[0; 9]).unwrap().as_str(), "");
}

#[test]
fn fixed_str_rejects_invalid_values() {
    assert_eq!(
        Cusip::new("1234567890"),
        Err(CodecError::TooLong { max: 9, actual: 10 })
    );
    assert_eq!(Cusip::new("é"), Err(CodecError::NonAscii));
    assert_eq!(Cusip::new("a\0b"), Err(CodecError::NonAscii));
    assert_eq!(
        Cusip::read(&[b'A', 0x80, 0, 0, 0, 0, 0, 0, 0]),
        Err(CodecError::NonAscii)
    );
    assert_eq!(Correlation::LENGTH, 36);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: rfq-example, Property 4: Fixed string validation
    #[test]
    fn prop_fixed_string_validation(s in prop_oneof![
        "[ -~]{0,9}",
        "[ -~]{10,20}",
        "\\PC{0,12}",
        "[a-z]{0,4}\0[a-z]{0,4}",
    ]) {
        let valid = s.len() <= 9 && s.bytes().all(|b| b.is_ascii() && b != 0);
        match Cusip::new(&s) {
            Ok(c) => {
                prop_assert!(valid);
                let mut buf = [0xaau8; 12];
                c.write(&mut buf);
                prop_assert_eq!(&buf[..s.len()], s.as_bytes());
                prop_assert!(buf[s.len()..9].iter().all(|&b| b == 0));
                // Nothing beyond the field is touched.
                prop_assert_eq!(&buf[9..], &[0xaa; 3]);
                prop_assert_eq!(Cusip::read(&buf).unwrap(), c);
            }
            Err(e) => {
                prop_assert!(!valid);
                if s.len() > 9 {
                    prop_assert_eq!(e, CodecError::TooLong { max: 9, actual: s.len() });
                } else {
                    prop_assert_eq!(e, CodecError::NonAscii);
                }
            }
        }
    }
}
