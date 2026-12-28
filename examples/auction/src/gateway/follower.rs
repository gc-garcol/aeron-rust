//! The gateway's copy of the auctions: loaded in pages, then kept up to date by events.
//!
//! Egress is best effort, so a message may be missing, above all around a change of the leader.
//! Every event has a number; after a gap the copy is loaded again. Until that is done the old copy
//! is still served. When the last event is missing there is no gap to see, so the follower also checks
//! the number of the last event from time to time.

use std::time::{Duration, Instant};

use crate::domain::{Auction, Auctions, Bid, Event};

/// How long a page may take.
const PAGE_TIMEOUT: Duration = Duration::from_secs(3);
/// Time between two checks for a lost last event.
pub const CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// A check asks for the page after this id, which is empty but has the number of the last event.
pub const CHECK: i64 = i64::MAX;

/// What the caller has to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Nothing,
    /// The event changed the copy.
    Changed,
    /// The copy was replaced.
    Loaded,
    /// Ask for the page after this id, with the correlation given to [`Follower::asked`].
    Ask {
        after: i64,
    },
    /// Ask for the page after [`CHECK`], without a call to [`Follower::asked`].
    Check,
}

struct Loading {
    auctions: Auctions,
    /// The last event in `auctions`; unknown until the first event or page.
    seq: Option<u64>,
    correlation: i64,
    messages: u32,
    deadline: Instant,
}

#[derive(Default)]
pub struct Follower {
    auctions: Auctions,
    seq: Option<u64>,
    loading: Option<Loading>,
    checked: Option<Instant>,
}

impl Follower {
    pub fn auctions(&self) -> &Auctions {
        &self.auctions
    }

    pub fn is_loaded(&self) -> bool {
        self.seq.is_some()
    }

    /// Loads everything again.
    pub fn restart(&mut self) -> Step {
        self.loading = None;
        Step::Ask { after: 0 }
    }

    /// A page was asked for.
    pub fn asked(&mut self, correlation: i64, now: Instant) {
        let loading = self.loading.get_or_insert_with(|| Loading {
            auctions: Auctions::default(),
            seq: None,
            correlation,
            messages: 0,
            deadline: now,
        });
        loading.correlation = correlation;
        loading.messages = 0;
        loading.deadline = now + PAGE_TIMEOUT;
    }

    pub fn on_time(&mut self, now: Instant) -> Step {
        match &self.loading {
            Some(l) if now >= l.deadline => self.restart(),
            None if self.is_loaded()
                && self.checked.is_none_or(|at| now - at >= CHECK_INTERVAL) =>
            {
                self.checked = Some(now);
                Step::Check
            }
            _ => Step::Nothing,
        }
    }

    pub fn on_event(&mut self, seq: u64, event: &Event) -> Step {
        if let Some(l) = &mut self.loading {
            if l.seq.is_some_and(|s| seq != s + 1) {
                return self.restart();
            }
            // Auctions of a later page are not here yet; the page will have this event in it.
            l.auctions.apply(event);
            l.seq = Some(seq);
        }
        match self.seq {
            Some(s) if seq == s + 1 => {
                self.auctions.apply(event);
                self.seq = Some(seq);
                Step::Changed
            }
            Some(s) if seq > s && self.loading.is_none() => self.restart(),
            _ => Step::Nothing,
        }
    }

    pub fn on_auction(&mut self, auction: Auction) {
        if let Some(l) = &mut self.loading {
            l.messages += 1;
            l.auctions.insert(auction);
        }
    }

    pub fn on_bids(&mut self, auction_id: i64, bids: Vec<Bid>) {
        if let Some(l) = &mut self.loading {
            l.messages += 1;
            l.auctions.add_bids(auction_id, bids);
        }
    }

    pub fn on_page(&mut self, correlation: i64, seq: u64, messages: u32, next: i64) -> Step {
        let Some(l) = &mut self.loading else {
            // The answer to a check. Messages arrive in order, so newer events were lost.
            return match self.seq {
                Some(s) if seq > s => self.restart(),
                _ => Step::Nothing,
            };
        };
        if l.correlation != correlation {
            return Step::Nothing;
        }
        if l.messages != messages || l.seq.is_some_and(|s| s != seq) {
            return self.restart();
        }
        l.seq = Some(seq);
        if next != 0 {
            return Step::Ask { after: next };
        }
        self.auctions = std::mem::take(&mut l.auctions);
        self.seq = Some(seq);
        self.loading = None;
        Step::Loaded
    }
}
