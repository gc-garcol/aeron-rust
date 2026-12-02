//! Users, instruments and the RFQ state machine (task 3.1; Req 4.1, 5.1-5.3, 13.1, 13.3).

use rfq_example::domain::*;
use rfq_example::protocol::{Correlation, Cusip, Side};
use RfqState::*;

fn cusip(s: &str) -> Cusip {
    Cusip::new(s).unwrap()
}

#[test]
fn only_500_501_502_are_valid_users() {
    assert_eq!(VALID_USERS, [500, 501, 502]);
    for u in [500, 501, 502] {
        assert!(is_valid_user(u));
    }
    for u in [0, 499, 503, -500, i32::MIN, i32::MAX] {
        assert!(!is_valid_user(u));
    }
}

#[test]
fn instruments_add_replace_enable_and_iterate_sorted() {
    let mut i = Instruments::new();
    assert!(i.is_empty());
    for (c, min) in [("CCC", 1), ("AAA", 2), ("BBB", 3)] {
        i.add(Instrument {
            cusip: cusip(c),
            enabled: true,
            min_size: min,
        });
    }
    i.add(Instrument {
        cusip: cusip("AAA"),
        enabled: false,
        min_size: 99,
    });
    assert_eq!(i.len(), 3);
    let order: Vec<(&str, bool, i32)> = i
        .iter()
        .map(|x| (x.cusip.as_str(), x.enabled, x.min_size))
        .collect();
    assert_eq!(
        order,
        [("AAA", false, 99), ("BBB", true, 3), ("CCC", true, 1)]
    );
    assert!(i.set_enabled(&cusip("AAA"), true));
    assert!(i.get(&cusip("AAA")).unwrap().enabled);
    assert!(i.set_enabled(&cusip("BBB"), false));
    assert!(!i.get(&cusip("BBB")).unwrap().enabled);
    let before = i.clone();
    assert!(!i.set_enabled(&cusip("ZZZ"), true));
    assert_eq!(i, before);
    assert!(i.get(&cusip("ZZZ")).is_none());
}

#[test]
fn transition_table_is_exactly_req_13_1() {
    let allowed = [
        (Created, Quoted),
        (Created, Canceled),
        (Created, Expired),
        (Quoted, Countered),
        (Quoted, Accepted),
        (Quoted, Rejected),
        (Quoted, Canceled),
        (Quoted, Expired),
        (Countered, Countered),
        (Countered, Accepted),
        (Countered, Rejected),
        (Countered, Canceled),
        (Countered, Expired),
    ];
    let mut count = 0;
    for from in RfqState::ALL {
        for to in RfqState::ALL {
            let expected = allowed.contains(&(from, to));
            assert_eq!(from.can_transition(to), expected, "{from:?} -> {to:?}");
            count += 1;
        }
    }
    assert_eq!(count, 49);
}

#[test]
fn live_and_terminal_states() {
    for s in RfqState::ALL {
        let live = matches!(s, Created | Quoted | Countered);
        assert_eq!(s.is_live(), live, "{s:?}");
        assert_eq!(s.is_terminal(), !live);
        if s.is_terminal() {
            assert!(RfqState::ALL.iter().all(|&t| !s.can_transition(t)));
        }
    }
}

fn rfq() -> Rfq {
    Rfq::new(
        1,
        Correlation::new("c").unwrap(),
        1000,
        10,
        Side::Buy,
        cusip("AAA"),
        500,
    )
}

#[test]
fn new_rfq_is_created_with_nulls() {
    let r = rfq();
    assert_eq!(r.state(), Created);
    assert_eq!(r.responder(), NULL_USER);
    assert_eq!(r.price(), NULL_PRICE);
    assert_eq!(r.last_counter_user(), NULL_USER);
    assert_eq!(r.closed_by(), NULL_USER);
    assert!(!r.has_responder());
    assert!(r.is_involved(500));
    assert!(!r.is_involved(501));
    assert!(!r.is_involved(NULL_USER));
}

#[test]
fn illegal_transitions_leave_the_rfq_unchanged() {
    let mut r = rfq();
    let before = r.clone();
    for to in [Created, Countered, Accepted, Rejected] {
        assert!(!r.transition(to));
        assert_eq!(r, before);
    }
    assert!(r.transition(Quoted));
    assert!(r.transition(Expired));
    let expired = r.clone();
    for to in RfqState::ALL {
        assert!(!r.transition(to));
        assert_eq!(r, expired);
    }
}
