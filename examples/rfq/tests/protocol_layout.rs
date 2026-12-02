//! The codec's layout checked against the vendored upstream schema (task 2.3; Req 2.2-2.4,
//! 2.6, 18.3). Offsets and sizes come from `schema/protocol-codecs.xml`, not from the codec.

mod common;

use common::gen::{self, Value};
use common::schema::{self, FieldDef, Kind};
use proptest::prelude::*;
use rfq_example::protocol::*;

#[test]
fn schema_id_and_version_match() {
    let s = schema::load();
    assert_eq!(s.id, SCHEMA_ID);
    assert_eq!(s.version, SCHEMA_VERSION);
}

#[test]
fn every_schema_message_has_the_same_id_block_and_offsets() {
    let s = schema::load();
    assert_eq!(s.messages.len(), 28);
    assert_eq!(MESSAGE_TYPES.len(), s.messages.len());
    for m in &s.messages {
        let (_, id, block) = MESSAGE_TYPES
            .iter()
            .find(|t| t.0 == m.name)
            .unwrap_or_else(|| panic!("codec lacks {}", m.name));
        assert_eq!(*id, m.id, "{} template id", m.name);
        assert_eq!(*block as usize, m.block_length, "{} block length", m.name);
        let (_, offsets) = MESSAGE_OFFSETS.iter().find(|t| t.0 == m.name).unwrap();
        let expected: Vec<(&str, usize)> = m
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.offset))
            .collect();
        assert_eq!(offsets.to_vec(), expected, "{} offsets", m.name);
    }
}

#[test]
fn instruments_list_group_matches() {
    let s = schema::load();
    let m = s.message("InstrumentsList");
    assert_eq!(m.groups.len(), 1);
    let g = &m.groups[0];
    assert_eq!(g.name, "values");
    assert_eq!(g.block_length, InstrumentEntry::BLOCK_LENGTH as usize);
    let expected: Vec<(&str, usize)> = g
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.offset))
        .collect();
    assert_eq!(InstrumentEntry::OFFSETS.to_vec(), expected);
}

fn codec_enum<T: Copy>(
    all: &[T],
    name: impl Fn(T) -> &'static str,
    value: impl Fn(T) -> i32,
) -> Vec<(String, i32)> {
    all.iter()
        .map(|&v| (name(v).to_string(), value(v)))
        .collect()
}

#[test]
fn enums_match_the_schema() {
    let s = schema::load();
    let codec: Vec<(&str, Vec<(String, i32)>)> = vec![
        (
            "BooleanType",
            codec_enum(BooleanType::ALL, BooleanType::name, BooleanType::value),
        ),
        (
            "RequestResult",
            codec_enum(
                RequestResult::ALL,
                RequestResult::name,
                RequestResult::value,
            ),
        ),
        ("Side", codec_enum(Side::ALL, Side::name, Side::value)),
        (
            "CreateRfqResult",
            codec_enum(
                CreateRfqResult::ALL,
                CreateRfqResult::name,
                CreateRfqResult::value,
            ),
        ),
        (
            "CounterRfqResult",
            codec_enum(
                CounterRfqResult::ALL,
                CounterRfqResult::name,
                CounterRfqResult::value,
            ),
        ),
        (
            "AcceptRfqResult",
            codec_enum(
                AcceptRfqResult::ALL,
                AcceptRfqResult::name,
                AcceptRfqResult::value,
            ),
        ),
        (
            "RejectRfqResult",
            codec_enum(
                RejectRfqResult::ALL,
                RejectRfqResult::name,
                RejectRfqResult::value,
            ),
        ),
        (
            "CancelRfqResult",
            codec_enum(
                CancelRfqResult::ALL,
                CancelRfqResult::name,
                CancelRfqResult::value,
            ),
        ),
        (
            "QuoteRfqResult",
            codec_enum(
                QuoteRfqResult::ALL,
                QuoteRfqResult::name,
                QuoteRfqResult::value,
            ),
        ),
    ];
    assert_eq!(codec.len(), s.enums.len());
    for (name, values) in codec {
        assert_eq!(&values, s.enums.get(name).unwrap(), "enum {name}");
    }
}

// Hand-checked byte vectors.

fn header(block: u16, template: u16) -> Vec<u8> {
    let mut v = Vec::new();
    for x in [block, template, 101, 1] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

fn padded(s: &str, n: usize) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.resize(n, 0);
    v
}

#[test]
fn create_rfq_command_bytes() {
    let m: Message = CreateRfqCommand {
        correlation: Correlation::new("11111111-2222-4333-8444-555555555555").unwrap(),
        expire_time_ms: 0x0102_0304_0506_0708,
        quantity: 100,
        requester_side: Side::Sell,
        cusip: Cusip::new("037833100").unwrap(),
        requester_user_id: 500,
    }
    .into();
    let mut expected = header(69, 106);
    expected.extend_from_slice(b"11111111-2222-4333-8444-555555555555");
    expected.extend_from_slice(&[8, 7, 6, 5, 4, 3, 2, 1]);
    expected.extend_from_slice(&[100, 0, 0, 0, 0, 0, 0, 0]);
    expected.extend_from_slice(&[1, 0, 0, 0]);
    expected.extend_from_slice(b"037833100");
    expected.extend_from_slice(&[0xf4, 0x01, 0, 0]);
    assert_eq!(m.to_bytes().unwrap(), expected);
    assert_eq!(Message::decode(&expected).unwrap(), m);
}

#[test]
fn instruments_list_bytes() {
    let m: Message = InstrumentsList {
        correlation: Correlation::new("x").unwrap(),
        values: vec![
            InstrumentEntry {
                cusip: Cusip::new("AAA").unwrap(),
                enabled: BooleanType::True,
                min_size: 10,
            },
            InstrumentEntry {
                cusip: Cusip::new("BBBBBBBBB").unwrap(),
                enabled: BooleanType::False,
                min_size: -1,
            },
        ],
    }
    .into();
    let mut expected = header(36, 119);
    expected.extend_from_slice(&padded("x", 36));
    expected.extend_from_slice(&[17, 0, 2, 0]);
    expected.extend_from_slice(&padded("AAA", 9));
    expected.extend_from_slice(&[1, 0, 0, 0, 10, 0, 0, 0]);
    expected.extend_from_slice(b"BBBBBBBBB");
    expected.extend_from_slice(&[0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff]);
    assert_eq!(m.to_bytes().unwrap(), expected);
    assert_eq!(Message::decode(&expected).unwrap(), m);
}

#[test]
fn rfq_quoted_event_bytes() {
    let m: Message = RfqQuotedEvent {
        correlation: Correlation::new("q").unwrap(),
        rfq_id: 7,
        price: -2,
        requester_user_id: 500,
        responder_user_id: 501,
    }
    .into();
    let mut expected = header(56, 115);
    expected.extend_from_slice(&padded("q", 36));
    expected.extend_from_slice(&[7, 0, 0, 0]);
    expected.extend_from_slice(&[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    expected.extend_from_slice(&[0xf4, 0x01, 0, 0, 0xf5, 0x01, 0, 0]);
    assert_eq!(m.to_bytes().unwrap(), expected);
}

#[test]
fn create_rfq_confirm_event_bytes() {
    let m: Message = CreateRfqConfirmEvent {
        correlation: Correlation::new("abc").unwrap(),
        rfq_id: -1,
        result: CreateRfqResult::RfqExpiresInPast,
    }
    .into();
    let mut expected = header(44, 122);
    expected.extend_from_slice(&padded("abc", 36));
    expected.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 5, 0, 0, 0]);
    assert_eq!(m.to_bytes().unwrap(), expected);
}

fn read_field(block: &[u8], f: &FieldDef) -> Result<Value, String> {
    let bytes = &block[f.offset..f.offset + f.size];
    Ok(match &f.kind {
        Kind::I32 | Kind::Enum(_) => Value::I32(i32::from_le_bytes(bytes.try_into().unwrap())),
        Kind::I64 => Value::I64(i64::from_le_bytes(bytes.try_into().unwrap())),
        Kind::Chars(n) => {
            let end = bytes.iter().position(|&b| b == 0).unwrap_or(*n);
            if bytes[end..].iter().any(|&b| b != 0) {
                return Err(format!("{}: not NUL-padded", f.name));
            }
            Value::Str(String::from_utf8(bytes[..end].to_vec()).unwrap())
        }
    })
}

fn by_schema(block: &[u8], fields: &[FieldDef]) -> Result<Vec<(String, Value)>, String> {
    fields
        .iter()
        .map(|f| Ok((f.name.clone(), read_field(block, f)?)))
        .collect()
}

fn named(v: Vec<(&'static str, Value)>) -> Vec<(String, Value)> {
    v.into_iter().map(|(n, x)| (n.to_string(), x)).collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: rfq-example, Property 3: Byte layout matches the upstream schema
    #[test]
    fn prop_byte_layout_matches_schema(m in gen::message()) {
        let s = schema::load();
        let def = s.message(m.name());
        let bytes = m.to_bytes().unwrap();
        let h: Vec<u16> = (0..4).map(|i| u16::from_le_bytes([bytes[2 * i], bytes[2 * i + 1]])).collect();
        prop_assert_eq!(h, vec![def.block_length as u16, def.id, s.id, s.version]);
        let block = &bytes[8..8 + def.block_length];
        let (root, groups) = gen::fields(&m);
        prop_assert_eq!(by_schema(block, &def.fields).unwrap(), named(root));
        let mut at = 8 + def.block_length;
        if let Some(g) = def.groups.first() {
            prop_assert_eq!(u16::from_le_bytes([bytes[at], bytes[at + 1]]) as usize, g.block_length);
            prop_assert_eq!(u16::from_le_bytes([bytes[at + 2], bytes[at + 3]]) as usize, groups.len());
            at += 4;
            for entry in groups {
                let e = &bytes[at..at + g.block_length];
                prop_assert_eq!(by_schema(e, &g.fields).unwrap(), named(entry));
                at += g.block_length;
            }
        }
        prop_assert_eq!(at, bytes.len());
    }
}
