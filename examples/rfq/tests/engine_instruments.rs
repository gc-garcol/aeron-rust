//! Instrument commands of the engine (task 3.2; Req 3.1, 5.1-5.3, 5.5, 5.6).

mod common;

use std::collections::BTreeMap;

use common::cmd::*;
use proptest::prelude::*;
use rfq_example::domain::*;
use rfq_example::protocol::*;

#[test]
fn add_replies_success_and_replaces() {
    let mut e = RfqEngine::new();
    let fx = e.handle(add_instrument("AAA", true, 10), 0);
    assert_eq!(
        only_reply(&fx),
        &Message::from(AddInstrumentResult {
            correlation: corr("add-AAA"),
            result: RequestResult::Success
        })
    );
    e.handle(add_instrument("AAA", false, 20), 0);
    let i = e.instruments().get(&cusip("AAA")).unwrap();
    assert!(!i.enabled);
    assert_eq!(i.min_size, 20);
    assert_eq!(e.instruments().len(), 1);
}

#[test]
fn set_flag_on_known_and_unknown_cusip() {
    let mut e = RfqEngine::new();
    e.handle(add_instrument("AAA", true, 10), 0);
    let fx = e.handle(set_enabled("AAA", false), 0);
    assert_eq!(
        only_reply(&fx),
        &Message::from(SetInstrumentEnabledFlagResult {
            correlation: corr("set-AAA"),
            result: RequestResult::Success
        })
    );
    assert!(!e.instruments().get(&cusip("AAA")).unwrap().enabled);
    let before = e.clone();
    let fx = e.handle(set_enabled("ZZZ", true), 0);
    assert_eq!(
        only_reply(&fx),
        &Message::from(SetInstrumentEnabledFlagResult {
            correlation: corr("set-ZZZ"),
            result: RequestResult::Error
        })
    );
    assert_eq!(e, before);
}

#[test]
fn list_is_sorted_by_cusip_and_changes_nothing() {
    let mut e = RfqEngine::new();
    let fx = e.handle(list(), 0);
    assert_eq!(
        only_reply(&fx),
        &Message::from(InstrumentsList {
            correlation: corr("list"),
            values: vec![]
        })
    );
    e.handle(add_instrument("ZZZ", true, 1), 0);
    e.handle(add_instrument("AAA", false, 2), 0);
    let before = e.clone();
    let fx = e.handle(list(), 0);
    assert_eq!(e, before);
    let Message::InstrumentsList(l) = only_reply(&fx) else {
        panic!()
    };
    let got: Vec<(&str, BooleanType, i32)> = l
        .values
        .iter()
        .map(|v| (v.cusip.as_str(), v.enabled, v.min_size))
        .collect();
    assert_eq!(
        got,
        [
            ("AAA", BooleanType::False, 2),
            ("ZZZ", BooleanType::True, 1)
        ]
    );
}

#[test]
fn only_commands_map_to_commands() {
    let s = add_instrument("A", true, 1);
    let Command::AddInstrument(a) = s else {
        panic!()
    };
    assert!(Command::from_message(a.clone().into()).is_some());
    let not_commands: Vec<Message> = vec![
        InstrumentRecord {
            cusip: cusip("A"),
            enabled: BooleanType::True,
            min_size: 1,
        }
        .into(),
        DisconnectRfqUserCommand {
            correlation: corr("d"),
            user_id: 500,
        }
        .into(),
        AddInstrumentResult {
            correlation: corr("r"),
            result: RequestResult::Success,
        }
        .into(),
        RfqExpiredEvent {
            rfq_id: 1,
            requester_user_id: 500,
            responder_user_id: 501,
        }
        .into(),
    ];
    for m in not_commands {
        assert_eq!(Command::from_message(m.clone()), None, "{m:?}");
    }
}

#[derive(Debug, Clone)]
enum Op {
    Add(usize, bool, i32),
    Set(usize, bool),
    List,
}

const CUSIPS: [&str; 4] = ["AAA", "BBB", "CCC", "DDD"];

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0..4usize, any::<bool>(), -5..50i32).prop_map(|(c, e, m)| Op::Add(c, e, m)),
        (0..4usize, any::<bool>()).prop_map(|(c, e)| Op::Set(c, e)),
        Just(Op::List),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: rfq-example, Property 20: Instrument registry
    #[test]
    fn prop_instrument_registry_matches_model(ops in proptest::collection::vec(op(), 0..60)) {
        let mut e = RfqEngine::new();
        let mut model: BTreeMap<&str, (bool, i32)> = BTreeMap::new();
        for o in ops {
            match o {
                Op::Add(c, en, m) => {
                    let fx = e.handle(add_instrument(CUSIPS[c], en, m), 0);
                    model.insert(CUSIPS[c], (en, m));
                    let Message::AddInstrumentResult(r) = only_reply(&fx) else { panic!() };
                    prop_assert_eq!(r.result, RequestResult::Success);
                }
                Op::Set(c, en) => {
                    let fx = e.handle(set_enabled(CUSIPS[c], en), 0);
                    let known = model.contains_key(CUSIPS[c]);
                    if let Some(v) = model.get_mut(CUSIPS[c]) {
                        v.0 = en;
                    }
                    let Message::SetInstrumentEnabledFlagResult(r) = only_reply(&fx) else { panic!() };
                    prop_assert_eq!(r.result, if known { RequestResult::Success } else { RequestResult::Error });
                }
                Op::List => {
                    let fx = e.handle(list(), 0);
                    let Message::InstrumentsList(l) = only_reply(&fx) else { panic!() };
                    let got: Vec<(String, bool, i32)> = l.values.iter()
                        .map(|v| (v.cusip.as_str().to_string(), v.enabled == BooleanType::True, v.min_size))
                        .collect();
                    let want: Vec<(String, bool, i32)> = model.iter()
                        .map(|(c, (en, m))| (c.to_string(), *en, *m))
                        .collect();
                    prop_assert_eq!(got, want);
                }
            }
            let got: Vec<(String, bool, i32)> = e.instruments().iter()
                .map(|i| (i.cusip.as_str().to_string(), i.enabled, i.min_size))
                .collect();
            let want: Vec<(String, bool, i32)> = model.iter().map(|(c, (en, m))| (c.to_string(), *en, *m)).collect();
            prop_assert_eq!(got, want);
        }
    }
}
