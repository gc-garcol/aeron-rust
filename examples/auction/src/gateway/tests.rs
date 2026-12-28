//! The follower against the real service: whatever is lost on the way, the gateway ends up with the
//! state of the engine.

use std::time::Instant;

use super::follower::{Follower, Step, CHECK, CHECK_INTERVAL};
use super::*;
use crate::domain::{Engine, MIN_DURATION_MS};
use crate::protocol::{Reply, AUCTIONS_PER_PAGE, BIDS_PER_MESSAGE};

fn create(engine: &mut Engine, now: i64) -> Reply {
    let command = Command::Create {
        seller: "sam".into(),
        title: "Watch".into(),
        description: String::new(),
        category: Category::Fashion,
        start_price: 100,
        min_increment: 10,
        duration_ms: MIN_DURATION_MS,
    };
    let event = engine.handle(command, now).unwrap().event;
    Reply::Event {
        seq: engine.seq,
        event,
    }
}

fn bid(engine: &mut Engine, auction_id: i64, now: i64) -> Reply {
    let amount = engine.auctions.get(auction_id).unwrap().min_next_bid();
    let command = Command::Bid {
        auction_id,
        bidder: "bea".into(),
        amount,
    };
    let event = engine.handle(command, now).unwrap().event;
    Reply::Event {
        seq: engine.seq,
        event,
    }
}

/// The messages of one page, as the service sends them.
fn page(engine: &Engine, correlation: i64, after: i64) -> Vec<Reply> {
    let mut replies = Vec::new();
    let mut last = after;
    for a in engine.auctions.after(after).take(AUCTIONS_PER_PAGE) {
        last = a.id;
        let mut head = a.clone();
        head.bids.clear();
        replies.push(Reply::Auction(head));
        let bids: Vec<Bid> = a.bids.iter().cloned().collect();
        for bids in bids.chunks(BIDS_PER_MESSAGE) {
            replies.push(Reply::Bids {
                auction_id: a.id,
                bids: bids.to_vec(),
            });
        }
    }
    let more = engine.auctions.after(last).next().is_some();
    replies.push(Reply::Page {
        correlation,
        seq: engine.seq,
        messages: replies.len() as u32,
        next: if more { last } else { 0 },
    });
    replies
}

fn deliver(f: &mut Follower, reply: Reply) -> Step {
    match reply {
        Reply::Event { seq, event } => f.on_event(seq, &event),
        Reply::Auction(a) => {
            f.on_auction(a);
            Step::Nothing
        }
        Reply::Bids { auction_id, bids } => {
            f.on_bids(auction_id, bids);
            Step::Nothing
        }
        Reply::Page {
            correlation,
            seq,
            messages,
            next,
        } => f.on_page(correlation, seq, messages, next),
        _ => unreachable!(),
    }
}

fn deliver_all(f: &mut Follower, replies: Vec<Reply>) -> Step {
    replies
        .into_iter()
        .map(|r| deliver(f, r))
        .last()
        .unwrap_or(Step::Nothing)
}

/// Loads all pages; `between` runs after each.
fn load(f: &mut Follower, engine: &mut Engine, mut between: impl FnMut(&mut Engine) -> Vec<Reply>) {
    assert_eq!(f.restart(), Step::Ask { after: 0 });
    let mut after = 0;
    for correlation in 1..100 {
        f.asked(correlation, Instant::now());
        match deliver_all(f, page(engine, correlation, after)) {
            Step::Loaded => return,
            Step::Ask { after: next } => after = next,
            step => panic!("{step:?}"),
        }
        deliver_all(f, between(engine));
    }
    panic!("never loaded");
}

fn busy_engine() -> Engine {
    let mut engine = Engine::default();
    for id in 1..=50 {
        create(&mut engine, 0);
        for _ in 0..id {
            bid(&mut engine, id, 0);
        }
    }
    engine
}

#[test]
fn changes_between_the_pages_are_not_lost() {
    let mut engine = busy_engine();
    let mut f = Follower::default();
    load(&mut f, &mut engine, |e| {
        // On the first page, on the last one, and a new auction.
        vec![bid(e, 1, 1), bid(e, 50, 1), create(e, 1)]
    });
    assert_eq!(f.auctions(), &engine.auctions);
    let next = bid(&mut engine, 7, 2);
    assert_eq!(deliver(&mut f, next), Step::Changed);
    assert_eq!(f.auctions(), &engine.auctions);
}

#[test]
fn a_lost_event_loads_everything_again() {
    let mut engine = busy_engine();
    let mut f = Follower::default();
    load(&mut f, &mut engine, |_| Vec::new());
    let before = f.auctions().clone();
    bid(&mut engine, 1, 1);
    let after_gap = bid(&mut engine, 2, 1);
    assert_eq!(deliver(&mut f, after_gap), Step::Ask { after: 0 });
    assert_eq!(f.auctions(), &before, "the old state is served meanwhile");
    load(&mut f, &mut engine, |_| Vec::new());
    assert_eq!(f.auctions(), &engine.auctions);
}

#[test]
fn an_incomplete_page_loads_everything_again() {
    let mut engine = busy_engine();
    for lost in [0, 1, 5] {
        let mut f = Follower::default();
        f.restart();
        f.asked(1, Instant::now());
        let mut replies = page(&engine, 1, 0);
        replies.remove(lost);
        assert_eq!(deliver_all(&mut f, replies), Step::Ask { after: 0 });
        load(&mut f, &mut engine, |_| Vec::new());
        assert_eq!(f.auctions(), &engine.auctions);
    }
}

#[test]
fn a_lost_end_of_page_times_out() {
    let now = Instant::now();
    let mut f = Follower::default();
    f.restart();
    f.asked(1, now);
    assert_eq!(f.on_time(now), Step::Nothing);
    assert_eq!(
        f.on_time(now + Duration::from_secs(4)),
        Step::Ask { after: 0 }
    );
}

#[test]
fn a_check_finds_a_lost_last_event() {
    let now = Instant::now();
    let later = now + CHECK_INTERVAL;
    let mut engine = busy_engine();
    let mut f = Follower::default();
    assert_eq!(f.on_time(now), Step::Nothing, "nothing to check yet");
    load(&mut f, &mut engine, |_| Vec::new());
    assert_eq!(f.on_time(now), Step::Check);
    assert_eq!(f.on_time(now), Step::Nothing, "once per interval");
    let check = |f: &mut Follower, e: &Engine| deliver_all(f, page(e, 1_000, CHECK));
    assert_eq!(check(&mut f, &engine), Step::Nothing, "up to date");

    // No event follows this one, so there is no gap to notice.
    bid(&mut engine, 1, 1);
    assert_eq!(f.on_time(later), Step::Check);
    assert_eq!(check(&mut f, &engine), Step::Ask { after: 0 });
    load(&mut f, &mut engine, |_| Vec::new());
    assert_eq!(f.auctions(), &engine.auctions);
}

#[test]
fn a_check_does_not_disturb_loading() {
    let now = Instant::now();
    let mut engine = busy_engine();
    let mut f = Follower::default();
    load(&mut f, &mut engine, |_| Vec::new());
    f.restart();
    f.asked(1, now);
    assert_eq!(f.on_time(now), Step::Nothing);
    // The answer to a check sent before.
    assert_eq!(
        deliver_all(&mut f, page(&engine, 1_000, CHECK)),
        Step::Nothing
    );
    assert_eq!(
        deliver_all(&mut f, page(&engine, 1, 0)),
        Step::Ask { after: 20 }
    );
}
