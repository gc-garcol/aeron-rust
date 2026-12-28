//! The rules, the messages and the snapshot, without a cluster.

use std::collections::VecDeque;

use auction_example::domain::*;
use auction_example::protocol::*;
use auction_example::snapshot;
use proptest::prelude::*;

const NOW: i64 = 1_000_000;

fn new_auction(seller: &str) -> Command {
    Command::Create {
        seller: seller.into(),
        title: "Camera".into(),
        description: "As new".into(),
        category: Category::Electronics,
        start_price: 1_000,
        min_increment: 100,
        duration_ms: 60_000,
    }
}

fn bid(auction_id: i64, bidder: &str, amount: i64) -> Command {
    Command::Bid {
        auction_id,
        bidder: bidder.into(),
        amount,
    }
}

fn cancel(auction_id: i64, user: &str) -> Command {
    Command::Cancel {
        auction_id,
        user: user.into(),
    }
}

fn with_auction() -> Engine {
    let mut e = Engine::default();
    assert_eq!(e.handle(new_auction("sam"), NOW).unwrap().auction_id, 1);
    e
}

#[test]
fn the_highest_bid_wins_at_the_end() {
    let mut e = with_auction();
    e.handle(bid(1, "bea", 1_000), NOW).unwrap();
    assert_eq!(
        e.handle(bid(1, "cat", 1_099), NOW),
        Err(Reject::BidTooLow),
        "below the increment"
    );
    e.handle(bid(1, "cat", 1_100), NOW + 1).unwrap();

    assert_eq!(e.on_timer(1, NOW + 59_999), None, "too early");
    assert!(e.on_timer(1, NOW + 60_000).is_some());
    let a = e.auctions.get(1).unwrap();
    assert_eq!((a.status, a.bid_count), (Status::Sold, 2));
    assert_eq!(a.leading().unwrap().bidder, "cat");
    assert_eq!(e.on_timer(1, NOW + 60_001), None, "only once");
}

#[test]
fn an_auction_without_bids_is_unsold() {
    let mut e = with_auction();
    e.on_timer(1, NOW + 60_000).unwrap();
    assert_eq!(e.auctions.get(1).unwrap().status, Status::Unsold);
}

#[test]
fn a_late_bid_extends_the_auction() {
    let mut e = with_auction();
    let early = e.handle(bid(1, "bea", 1_000), NOW + 50_000).unwrap();
    assert_eq!(early.timer_ms, None);
    let late = e.handle(bid(1, "cat", 1_100), NOW + 59_000).unwrap();
    assert_eq!(late.timer_ms, Some(NOW + 59_000 + EXTENSION_MS));
    assert_eq!(e.on_timer(1, NOW + 60_000), None, "the old timer");
    assert!(e.on_timer(1, NOW + 69_000).is_some());
}

#[test]
fn wrong_commands_change_nothing() {
    let mut e = with_auction();
    e.handle(bid(1, "bea", 1_000), NOW).unwrap();
    let before = e.clone();
    let create = |f: &dyn Fn(&mut Command)| {
        let mut c = new_auction("sam");
        f(&mut c);
        c
    };
    type Edit = (Reject, Command);
    let cases: Vec<Edit> = vec![
        (Reject::UnknownAuction, bid(2, "bea", 5_000)),
        (Reject::SellerCannotBid, bid(1, "sam", 5_000)),
        (Reject::InvalidUser, bid(1, "", 5_000)),
        (Reject::InvalidUser, bid(1, "<b>", 5_000)),
        (Reject::InvalidUser, bid(1, &"x".repeat(21), 5_000)),
        (Reject::BidTooLow, bid(1, "cat", i64::MIN)),
        (Reject::InvalidPrice, bid(1, "cat", i64::MAX)),
        (Reject::NotTheSeller, cancel(1, "bea")),
        (Reject::HasBids, cancel(1, "sam")),
        (
            Reject::InvalidTitle,
            create(&|c| {
                if let Command::Create { title, .. } = c {
                    *title = "  ".into();
                }
            }),
        ),
        (
            Reject::InvalidDescription,
            create(&|c| {
                if let Command::Create { description, .. } = c {
                    *description = "x".repeat(MAX_DESCRIPTION + 1);
                }
            }),
        ),
        (
            Reject::InvalidPrice,
            create(&|c| {
                if let Command::Create { min_increment, .. } = c {
                    *min_increment = 0;
                }
            }),
        ),
        (
            Reject::InvalidDuration,
            create(&|c| {
                if let Command::Create { duration_ms, .. } = c {
                    *duration_ms = i64::MAX;
                }
            }),
        ),
    ];
    for (reject, command) in cases {
        assert_eq!(e.handle(command.clone(), NOW), Err(reject), "{command:?}");
    }
    // The end has come, but its timer has not fired yet.
    let late = e.handle(bid(1, "cat", 5_000), NOW + 60_000);
    assert_eq!(late, Err(Reject::AuctionEnded));
    assert_eq!(e, before);
}

#[test]
fn the_seller_cancels_without_bids() {
    let mut e = with_auction();
    e.handle(cancel(1, "sam"), NOW).unwrap();
    assert_eq!(e.auctions.get(1).unwrap().status, Status::Canceled);
    assert_eq!(
        e.handle(bid(1, "bea", 1_000), NOW),
        Err(Reject::AuctionEnded)
    );
    assert_eq!(e.on_timer(1, NOW + 60_000), None);
}

#[test]
fn the_state_is_bounded() {
    let mut e = Engine::default();
    for _ in 0..MAX_OPEN {
        e.handle(new_auction("sam"), NOW).unwrap();
    }
    assert_eq!(e.handle(new_auction("sam"), NOW), Err(Reject::TooManyOpen));
    for id in 1..=MAX_OPEN as i64 {
        e.on_timer(id, NOW + 60_000).unwrap();
    }
    assert_eq!(e.auctions.len(), MAX_ENDED);
    assert!(e.auctions.get(1).is_none(), "the oldest are forgotten");

    let id = e.handle(new_auction("sam"), NOW).unwrap().auction_id;
    for n in 0..200 {
        e.handle(bid(id, "bea", 1_000 + 100 * n), NOW).unwrap();
    }
    let a = e.auctions.get(id).unwrap();
    assert_eq!((a.bid_count, a.bids.len()), (200, MAX_BIDS));
    assert_eq!(a.leading().unwrap().amount, 20_900);
}

/// The largest messages there can be still fit into one fragment.
#[test]
fn messages_fit_into_a_fragment() {
    let user = "x".repeat(MAX_USER);
    let create = Command::Create {
        seller: user.clone(),
        title: "x".repeat(MAX_TITLE),
        description: "x".repeat(MAX_DESCRIPTION),
        category: Category::Other,
        start_price: MAX_AMOUNT,
        min_increment: MAX_AMOUNT,
        duration_ms: MAX_DURATION_MS,
    };
    let mut e = Engine::default();
    let created = e.handle(create.clone(), NOW).unwrap().event;
    let request = Request {
        correlation: 1,
        trace: TraceContext::default(),
        ask: Ask::Command(create),
    };
    let bids = vec![
        Bid {
            bidder: user,
            amount: MAX_AMOUNT,
            time_ms: NOW,
        };
        BIDS_PER_MESSAGE
    ];
    for length in [
        request.encode().len(),
        Reply::Event {
            seq: 1,
            event: created,
        }
        .encode()
        .len(),
        Reply::Bids {
            auction_id: 1,
            bids,
        }
        .encode()
        .len(),
    ] {
        assert!(length <= MAX_MESSAGE, "{length}");
    }
}

fn any_command() -> impl Strategy<Value = Command> {
    let user = prop::sample::select(vec!["ann", "bob", "cat", "bad name"]).prop_map(String::from);
    prop_oneof![
        1 => (user.clone(), ".{0,30}", 0i64..5_000, 0i64..500, 5_000i64..100_000).prop_map(
            |(seller, title, start_price, min_increment, duration_ms)| Command::Create {
                seller,
                description: title.clone(),
                title,
                category: Category::Art,
                start_price,
                min_increment,
                duration_ms,
            }
        ),
        5 => (1i64..8, user.clone(), 0i64..20_000).prop_map(|(auction_id, bidder, amount)| {
            Command::Bid { auction_id, bidder, amount }
        }),
        1 => (1i64..8, user).prop_map(|(auction_id, user)| Command::Cancel { auction_id, user }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Runs commands and timers on an engine that is replaced by its snapshot half way, and
    /// applies the events, sent over the wire, to a copy.
    #[test]
    fn copies_and_snapshots_equal_the_engine(
        steps in prop::collection::vec((any_command(), 0i64..20_000), 1..80),
    ) {
        let mut e = Engine::default();
        let mut copy = Auctions::default();
        let mut now = NOW;
        let half = steps.len() / 2;
        for (i, (command, wait)) in steps.into_iter().enumerate() {
            if i == half {
                e = snapshot::decode(&snapshot::encode(&e)).unwrap();
            }
            now += wait;
            let request = Request {
                correlation: i as i64,
                trace: TraceContext { trace_id: [7; 16], span_id: [8; 8], flags: 1 },
                ask: Ask::Command(command.clone()),
            };
            prop_assert_eq!(&Request::decode(&request.encode()).unwrap(), &request);

            let mut applied: Vec<_> = (1..=e.last_id).filter_map(|id| e.on_timer(id, now)).collect();
            applied.extend(e.handle(command, now));
            for a in applied {
                let sent = Reply::Event { seq: e.seq, event: a.event };
                let received = Reply::decode(&sent.encode()).unwrap();
                prop_assert_eq!(&received, &sent);
                if let Reply::Event { event, .. } = received {
                    copy.apply(&event);
                }
            }
            prop_assert_eq!(&copy, &e.auctions);
            for a in e.auctions.iter() {
                let rising = a.bids.iter().zip(a.bids.iter().skip(1))
                    .all(|(x, y)| y.amount >= x.amount + a.min_increment);
                prop_assert!(rising);
                prop_assert!(a.bids.iter().all(|b| b.bidder != a.seller && b.amount >= a.start_price));
            }
        }
    }

    #[test]
    fn damaged_bytes_are_refused_without_a_panic(
        bytes in prop::collection::vec(any::<u8>(), 0..200),
        cut in 0usize..60,
    ) {
        let _ = Request::decode(&bytes);
        let _ = Reply::decode(&bytes);
        let _ = snapshot::decode(&bytes);
        let mut e = with_auction();
        e.handle(bid(1, "bea", 1_000), NOW).unwrap();
        let whole = snapshot::encode(&e);
        prop_assert!(snapshot::decode(&whole[..whole.len() - 1 - cut]).is_err());
    }
}

#[test]
fn a_snapshot_with_a_wrong_id_is_refused() {
    let mut e = with_auction();
    e.last_id = 0;
    assert!(snapshot::decode(&snapshot::encode(&e)).is_err());
    let mut e = with_auction();
    let mut a = e.auctions.get(1).unwrap().clone();
    a.bid_count = 3;
    a.bids = VecDeque::new();
    e.auctions.insert(a);
    assert!(snapshot::decode(&snapshot::encode(&e)).is_err());
}
