//! Admin REPL parsing and formatting (task 7.1; Req 17.2-17.6; Property 19).

mod common;

use std::collections::HashSet;

use common::gen;
use proptest::prelude::*;
use rfq_example::admin::*;
use rfq_example::protocol::*;

const NOW: i64 = 1_700_000_000_000;

fn corr() -> Correlation {
    Correlation::new("c-1").unwrap()
}

fn send(line: &str) -> Message {
    match parse_line(line, 501, NOW, corr()) {
        Ok(AdminCommand::Send(m)) => m,
        other => panic!("{line}: {other:?}"),
    }
}

fn error(line: &str) -> ParseError {
    parse_line(line, 501, NOW, corr()).expect_err(line)
}

#[test]
fn instrument_commands() {
    assert_eq!(
        send("instrument-add AAA 10"),
        AddInstrument {
            correlation: corr(),
            cusip: Cusip::new("AAA").unwrap(),
            enabled: BooleanType::True,
            min_size: 10
        }
        .into()
    );
    assert!(matches!(
        send("instrument-add AAA 10 false"),
        Message::AddInstrument(AddInstrument {
            enabled: BooleanType::False,
            ..
        })
    ));
    assert!(matches!(
        send("  instrument-enable   BBB "),
        Message::SetInstrumentEnabledFlag(SetInstrumentEnabledFlag {
            enabled: BooleanType::True,
            ..
        })
    ));
    assert!(matches!(
        send("instrument-disable BBB"),
        Message::SetInstrumentEnabledFlag(SetInstrumentEnabledFlag {
            enabled: BooleanType::False,
            ..
        })
    ));
    assert_eq!(
        send("instrument-list"),
        ListInstrumentsCommand {
            correlation: corr()
        }
        .into()
    );
}

#[test]
fn rfq_commands_carry_the_user() {
    assert_eq!(
        send("rfq-create 037833100 250 SELL"),
        CreateRfqCommand {
            correlation: corr(),
            expire_time_ms: NOW + 30_000,
            quantity: 250,
            requester_side: Side::Sell,
            cusip: Cusip::new("037833100").unwrap(),
            requester_user_id: 501
        }
        .into()
    );
    assert!(matches!(
        send("rfq-create AAA 1 buy 5"),
        Message::CreateRfqCommand(CreateRfqCommand { expire_time_ms, requester_side: Side::Buy, .. }) if expire_time_ms == NOW + 5_000
    ));
    assert_eq!(
        send("rfq-quote 3 100"),
        QuoteRfqCommand {
            correlation: corr(),
            rfq_id: 3,
            responder_user_id: 501,
            price: 100
        }
        .into()
    );
    assert_eq!(
        send("rfq-counter 3 -5"),
        CounterRfqCommand {
            correlation: corr(),
            rfq_id: 3,
            counter_user_id: 501,
            price: -5
        }
        .into()
    );
    assert_eq!(
        send("rfq-accept 3"),
        AcceptRfqCommand {
            correlation: corr(),
            rfq_id: 3,
            accept_user_id: 501
        }
        .into()
    );
    assert_eq!(
        send("rfq-reject 3"),
        RejectRfqCommand {
            correlation: corr(),
            rfq_id: 3,
            responder_user_id: 501,
            price: 0
        }
        .into()
    );
    assert_eq!(
        send("rfq-cancel 3"),
        CancelRfqCommand {
            correlation: corr(),
            rfq_id: 3,
            cancel_user_id: 501
        }
        .into()
    );
}

#[test]
fn help_exit_and_blank_lines() {
    assert_eq!(parse_line("help", 1, NOW, corr()), Ok(AdminCommand::Help));
    assert_eq!(parse_line("exit", 1, NOW, corr()), Ok(AdminCommand::Exit));
    assert_eq!(parse_line("   ", 1, NOW, corr()), Ok(AdminCommand::Empty));
    assert!(USAGE.contains("rfq-create"));
}

#[test]
fn malformed_lines_report_the_command_usage() {
    let cases = [
        ("bogus 1 2", USAGE, "unknown command"),
        (
            "instrument-add",
            "instrument-add <cusip> <min-size> [true|false]",
            "missing <cusip>",
        ),
        (
            "instrument-add AAA",
            "instrument-add <cusip> <min-size> [true|false]",
            "missing <min-size>",
        ),
        (
            "instrument-add AAA ten",
            "instrument-add <cusip> <min-size> [true|false]",
            "must be a number",
        ),
        (
            "instrument-add AAA 1 maybe",
            "instrument-add <cusip> <min-size> [true|false]",
            "true or false",
        ),
        (
            "instrument-add 1234567890 1",
            "instrument-add <cusip> <min-size> [true|false]",
            "bad cusip",
        ),
        (
            "instrument-enable",
            "instrument-enable <cusip>",
            "missing <cusip>",
        ),
        (
            "instrument-list now",
            "instrument-list",
            "unexpected argument",
        ),
        (
            "rfq-create AAA 10 hold",
            "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
            "buy or sell",
        ),
        (
            "rfq-create AAA x buy",
            "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
            "must be a number",
        ),
        (
            "rfq-create AAA 10 buy 0",
            "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
            "expire-seconds",
        ),
        (
            "rfq-create AAA 10 buy -3",
            "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
            "expire-seconds",
        ),
        (
            "rfq-create AAA 10",
            "rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]",
            "missing <buy|sell>",
        ),
        (
            "rfq-quote 1",
            "rfq-quote <rfq-id> <price>",
            "missing <price>",
        ),
        (
            "rfq-quote one 2",
            "rfq-quote <rfq-id> <price>",
            "must be a number",
        ),
        (
            "rfq-counter 1 1.5",
            "rfq-counter <rfq-id> <price>",
            "must be a number",
        ),
        ("rfq-accept", "rfq-accept <rfq-id>", "missing <rfq-id>"),
        (
            "rfq-reject 1 2",
            "rfq-reject <rfq-id>",
            "unexpected argument",
        ),
        (
            "rfq-cancel 99999999999",
            "rfq-cancel <rfq-id>",
            "must be a number",
        ),
        ("help me", "help", "unexpected argument"),
    ];
    for (line, usage, text) in cases {
        let e = error(line);
        assert_eq!(e.usage, usage, "{line}");
        assert!(e.message.contains(text), "{line}: {}", e.message);
        assert!(e.to_string().contains(usage));
    }
}

#[test]
fn describe_covers_results_and_events() {
    let c = Correlation::new("x").unwrap();
    let samples: Vec<(Message, &str)> = vec![
        (
            CreateRfqConfirmEvent {
                correlation: c.clone(),
                rfq_id: 4,
                result: CreateRfqResult::Success,
            }
            .into(),
            "create RFQ 4: ok",
        ),
        (
            QuoteRfqConfirmEvent {
                correlation: c.clone(),
                rfq_id: -1,
                result: QuoteRfqResult::AnotherUserResponded,
            }
            .into(),
            "quote RFQ failed: ANOTHER_USER_RESPONDED",
        ),
        (
            InstrumentsList {
                correlation: c.clone(),
                values: vec![],
            }
            .into(),
            "instruments: none",
        ),
        (
            InstrumentsList {
                correlation: c.clone(),
                values: vec![InstrumentEntry {
                    cusip: Cusip::new("AAA").unwrap(),
                    enabled: BooleanType::False,
                    min_size: 3,
                }],
            }
            .into(),
            "instruments: AAA (disabled, min 3)",
        ),
        (
            RfqCanceledEvent {
                rfq_id: 2,
                requester_user_id: 500,
                responder_user_id: i32::MIN,
            }
            .into(),
            "RFQ 2 canceled (requester 500, responder -)",
        ),
        (
            RfqCounteredEvent {
                rfq_id: 2,
                price: 9,
            }
            .into(),
            "RFQ 2 countered at 9",
        ),
    ];
    for (m, want) in samples {
        assert_eq!(describe(&m), want);
    }
}

#[test]
fn correlation_ids_are_uuid_shaped_and_unique() {
    let mut ids = CorrelationIds::with_seed(0x6560_0000, 0x1234);
    let first = ids.next_id();
    assert_eq!(first.as_str(), "65600000-1234-4000-8000-000000000000");
    let mut seen = HashSet::new();
    seen.insert(first.as_str().to_string());
    for _ in 0..10_000 {
        let id = ids.next_id();
        assert_eq!(id.as_str().len(), 36);
        assert!(seen.insert(id.as_str().to_string()), "duplicate {id}");
    }
    assert_eq!(CorrelationIds::new().next_id().as_str().len(), 36);
}

fn arb_cusip() -> impl Strategy<Value = String> {
    "[A-Z0-9]{1,9}"
}

#[derive(Debug, Clone)]
enum Valid {
    Add(String, i32, Option<bool>),
    Enable(String, bool),
    List,
    Create(String, i64, bool, Option<i64>),
    Quote(i32, i64),
    Counter(i32, i64),
    Accept(i32),
    Reject(i32),
    Cancel(i32),
}

fn valid() -> impl Strategy<Value = Valid> {
    prop_oneof![
        (
            arb_cusip(),
            any::<i32>(),
            proptest::option::of(any::<bool>())
        )
            .prop_map(|(c, m, e)| Valid::Add(c, m, e)),
        (arb_cusip(), any::<bool>()).prop_map(|(c, e)| Valid::Enable(c, e)),
        Just(Valid::List),
        (
            arb_cusip(),
            any::<i64>(),
            any::<bool>(),
            proptest::option::of(1..=86_400i64)
        )
            .prop_map(|(c, q, b, s)| Valid::Create(c, q, b, s)),
        (any::<i32>(), any::<i64>()).prop_map(|(i, p)| Valid::Quote(i, p)),
        (any::<i32>(), any::<i64>()).prop_map(|(i, p)| Valid::Counter(i, p)),
        any::<i32>().prop_map(Valid::Accept),
        any::<i32>().prop_map(Valid::Reject),
        any::<i32>().prop_map(Valid::Cancel),
    ]
}

fn line(v: &Valid) -> String {
    match v {
        Valid::Add(c, m, None) => format!("instrument-add {c} {m}"),
        Valid::Add(c, m, Some(e)) => format!("instrument-add {c} {m} {e}"),
        Valid::Enable(c, true) => format!("instrument-enable {c}"),
        Valid::Enable(c, false) => format!("instrument-disable {c}"),
        Valid::List => "instrument-list".into(),
        Valid::Create(c, q, b, s) => {
            let side = if *b { "buy" } else { "sell" };
            match s {
                Some(s) => format!("rfq-create {c} {q} {side} {s}"),
                None => format!("rfq-create {c} {q} {side}"),
            }
        }
        Valid::Quote(i, p) => format!("rfq-quote {i} {p}"),
        Valid::Counter(i, p) => format!("rfq-counter {i} {p}"),
        Valid::Accept(i) => format!("rfq-accept {i}"),
        Valid::Reject(i) => format!("rfq-reject {i}"),
        Valid::Cancel(i) => format!("rfq-cancel {i}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: rfq-example, Property 19: Admin parsing
    #[test]
    fn prop_valid_lines_parse(v in valid(), user in any::<i32>(), now in 0..i64::MAX / 2, c in gen::correlation()) {
        let m = match parse_line(&line(&v), user, now, c.clone()) {
            Ok(AdminCommand::Send(m)) => m,
            other => return Err(TestCaseError::fail(format!("{v:?}: {other:?}"))),
        };
        let fields = gen::fields(&m).0;
        prop_assert!(fields.contains(&("correlation", gen::Value::Str(c.as_str().to_string()))));
        let user_field = match &m {
            Message::CreateRfqCommand(x) => Some(x.requester_user_id),
            Message::QuoteRfqCommand(x) => Some(x.responder_user_id),
            Message::CounterRfqCommand(x) => Some(x.counter_user_id),
            Message::AcceptRfqCommand(x) => Some(x.accept_user_id),
            Message::RejectRfqCommand(x) => Some(x.responder_user_id),
            Message::CancelRfqCommand(x) => Some(x.cancel_user_id),
            _ => None,
        };
        let is_rfq = matches!(v, Valid::Create(..) | Valid::Quote(..) | Valid::Counter(..)
            | Valid::Accept(_) | Valid::Reject(_) | Valid::Cancel(_));
        prop_assert_eq!(user_field, is_rfq.then_some(user));
        if let (Valid::Create(cu, q, b, s), Message::CreateRfqCommand(x)) = (&v, &m) {
            prop_assert_eq!(x.expire_time_ms, now + s.unwrap_or(30) * 1_000);
            prop_assert_eq!(x.quantity, *q);
            prop_assert_eq!(x.cusip.as_str(), cu.as_str());
            prop_assert_eq!(x.requester_side, if *b { Side::Buy } else { Side::Sell });
        }
        // Every parsed message is encodable.
        prop_assert!(m.to_bytes().is_ok());
    }

    // Feature: rfq-example, Property 19: Admin parsing
    #[test]
    fn prop_malformed_lines_are_errors(v in valid(), cut in 1usize..4, junk in "[a-z]{1,5}") {
        let words: Vec<String> = line(&v).split(' ').map(String::from).collect();
        // Dropping a required argument (where there is one) is an error...
        let required = match &v {
            Valid::List => 0,
            Valid::Add(..) | Valid::Quote(..) | Valid::Counter(..) => 2,
            Valid::Create(..) => 3,
            _ => 1,
        };
        if required > 0 {
            let keep = words.len().min(1 + required) - cut.min(required);
            let short = words[..keep].join(" ");
            prop_assert!(parse_line(&short, 500, NOW, corr()).is_err(), "{}", short);
        }
        // ...and so is an extra argument after a complete command.
        let all_args = match &v {
            Valid::Add(_, _, Some(_)) | Valid::Create(_, _, _, Some(_)) => true,
            Valid::Add(..) | Valid::Create(..) => false,
            _ => true,
        };
        if all_args {
            let long = format!("{} {junk}", line(&v));
            let e = parse_line(&long, 500, NOW, corr()).expect_err("extra argument");
            prop_assert!(e.message.contains("unexpected argument"));
        }
    }
}
