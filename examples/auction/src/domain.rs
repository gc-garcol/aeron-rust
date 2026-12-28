//! The auction rules, without I/O. Every member runs them on the same log, so they depend only on
//! the command and the cluster time.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

/// Amounts are cents. The limit keeps them exact in JavaScript.
pub const MAX_AMOUNT: i64 = 100_000_000_000_000;
pub const MIN_DURATION_MS: i64 = 10_000;
pub const MAX_DURATION_MS: i64 = 7 * 24 * 3_600_000;
/// A bid this close to the end moves the end, so that others can still answer it.
pub const EXTENSION_MS: i64 = 10_000;
/// The latest bids an auction keeps; `bid_count` counts all of them.
pub const MAX_BIDS: usize = 50;
pub const MAX_OPEN: usize = 1_000;
/// Ended auctions beyond this are forgotten, lowest id first.
pub const MAX_ENDED: usize = 500;
pub const MAX_USER: usize = 20;
/// Bytes. With these every message fits in one Aeron fragment.
pub const MAX_TITLE: usize = 80;
pub const MAX_DESCRIPTION: usize = 500;

/// An enum with a stable one-byte code.
macro_rules! coded {
    ($(#[$doc:meta])* $name:ident { $($(#[$vdoc:meta])* $variant:ident = $code:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($(#[$vdoc])* $variant = $code),+ }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub fn code(self) -> u8 {
                self as u8
            }

            pub fn from_code(code: u8) -> Option<Self> {
                Self::ALL.iter().copied().find(|v| v.code() == code)
            }
        }
    };
}

coded!(Category { Art = 0, Collectibles = 1, Electronics = 2, Fashion = 3, Vehicles = 4, Other = 5 });

coded!(Status {
    Open = 0,
    /// Ended with a winner: the last bid.
    Sold = 1,
    /// Ended without a bid.
    Unsold = 2,
    Canceled = 3,
});

coded!(
    /// Why a command was refused.
    Reject {
        InvalidUser = 1,
        InvalidTitle = 2,
        InvalidDescription = 3,
        InvalidPrice = 4,
        InvalidDuration = 5,
        TooManyOpen = 6,
        UnknownAuction = 7,
        AuctionEnded = 8,
        SellerCannotBid = 9,
        BidTooLow = 10,
        NotTheSeller = 11,
        HasBids = 12,
    }
);

impl Reject {
    pub fn name(self) -> &'static str {
        match self {
            Self::InvalidUser => "invalid_user",
            Self::InvalidTitle => "invalid_title",
            Self::InvalidDescription => "invalid_description",
            Self::InvalidPrice => "invalid_price",
            Self::InvalidDuration => "invalid_duration",
            Self::TooManyOpen => "too_many_open",
            Self::UnknownAuction => "unknown_auction",
            Self::AuctionEnded => "auction_ended",
            Self::SellerCannotBid => "seller_cannot_bid",
            Self::BidTooLow => "bid_too_low",
            Self::NotTheSeller => "not_the_seller",
            Self::HasBids => "has_bids",
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::InvalidUser => "A user name is 1 to 20 letters, digits, '-' or '_'",
            Self::InvalidTitle => "A title has 1 to 80 bytes",
            Self::InvalidDescription => "A description has at most 500 bytes",
            Self::InvalidPrice => "Prices are positive and at most 1,000,000,000,000",
            Self::InvalidDuration => "An auction lasts from 10 seconds to 7 days",
            Self::TooManyOpen => "Too many open auctions, try again later",
            Self::UnknownAuction => "There is no such auction",
            Self::AuctionEnded => "The auction has ended",
            Self::SellerCannotBid => "You cannot bid on your own item",
            Self::BidTooLow => "The bid is below the next valid bid",
            Self::NotTheSeller => "Only the seller can cancel the auction",
            Self::HasBids => "An auction with bids cannot be canceled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Bid {
    pub bidder: String,
    pub amount: i64,
    pub time_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Auction {
    pub id: i64,
    pub seller: String,
    pub title: String,
    pub description: String,
    pub category: Category,
    pub start_price: i64,
    pub min_increment: i64,
    pub created_ms: i64,
    pub ends_ms: i64,
    pub status: Status,
    pub bid_count: u32,
    /// The latest bids, oldest first; the last one leads.
    pub bids: VecDeque<Bid>,
}

impl Auction {
    pub fn leading(&self) -> Option<&Bid> {
        self.bids.back()
    }

    /// The lowest amount the next bid may have.
    pub fn min_next_bid(&self) -> i64 {
        self.leading()
            .map_or(self.start_price, |b| b.amount + self.min_increment)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Create {
        seller: String,
        title: String,
        description: String,
        category: Category,
        start_price: i64,
        min_increment: i64,
        duration_ms: i64,
    },
    Bid {
        auction_id: i64,
        bidder: String,
        amount: i64,
    },
    Cancel {
        auction_id: i64,
        user: String,
    },
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Create { .. } => "create",
            Self::Bid { .. } => "bid",
            Self::Cancel { .. } => "cancel",
        }
    }
}

/// A change of the state. Applying all events in order gives the state of the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// The new auction, without bids.
    Created(Auction),
    Bid {
        auction_id: i64,
        bid: Bid,
        bid_count: u32,
        /// Later than before when the bid extended the auction.
        ends_ms: i64,
    },
    Ended {
        auction_id: i64,
        status: Status,
    },
}

/// What a command or a timer led to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    pub auction_id: i64,
    pub event: Event,
    /// When to call [`Engine::on_timer`] for this auction; replaces the previous timer.
    pub timer_ms: Option<i64>,
}

/// The auctions by id. The gateway keeps the same structure, fed by events.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Auctions(BTreeMap<i64, Auction>);

impl Auctions {
    pub fn get(&self, id: i64) -> Option<&Auction> {
        self.0.get(&id)
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Auction> {
        self.0.values()
    }

    /// Auctions with an id above `id`.
    pub fn after(&self, id: i64) -> impl Iterator<Item = &Auction> {
        self.0
            .range((std::ops::Bound::Excluded(id), std::ops::Bound::Unbounded))
            .map(|(_, a)| a)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn open(&self) -> usize {
        self.iter().filter(|a| a.status == Status::Open).count()
    }

    pub fn insert(&mut self, auction: Auction) -> bool {
        self.0.insert(auction.id, auction).is_none()
    }

    /// Adds bids that are older than any later event; for state that arrives in parts.
    pub fn add_bids(&mut self, id: i64, bids: Vec<Bid>) {
        if let Some(a) = self.0.get_mut(&id) {
            a.bids.extend(bids);
        }
    }

    /// Applies `event`; `false` when it is about an auction that is not here.
    pub fn apply(&mut self, event: &Event) -> bool {
        match event {
            Event::Created(a) => {
                self.insert(a.clone());
                true
            }
            Event::Bid {
                auction_id,
                bid,
                bid_count,
                ends_ms,
            } => {
                let Some(a) = self.0.get_mut(auction_id) else {
                    return false;
                };
                a.bids.push_back(bid.clone());
                if a.bids.len() > MAX_BIDS {
                    a.bids.pop_front();
                }
                a.bid_count = *bid_count;
                a.ends_ms = *ends_ms;
                true
            }
            Event::Ended { auction_id, status } => {
                let Some(a) = self.0.get_mut(auction_id) else {
                    return false;
                };
                a.status = *status;
                self.forget_ended();
                true
            }
        }
    }

    fn forget_ended(&mut self) {
        let ended = self.0.values().filter(|a| a.status != Status::Open);
        let ids: Vec<i64> = ended.map(|a| a.id).collect();
        for id in &ids[..ids.len().saturating_sub(MAX_ENDED)] {
            self.0.remove(id);
        }
    }
}

/// The replicated state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Engine {
    pub auctions: Auctions,
    pub last_id: i64,
    /// Events so far. Receivers use it to notice that they missed one.
    pub seq: u64,
}

impl Engine {
    pub fn handle(&mut self, command: Command, now_ms: i64) -> Result<Applied, Reject> {
        let (auction_id, event, timer_ms) = match command {
            Command::Create {
                seller,
                title,
                description,
                category,
                start_price,
                min_increment,
                duration_ms,
            } => {
                check_user(&seller)?;
                let title = title.trim().to_string();
                if title.is_empty() || title.len() > MAX_TITLE {
                    return Err(Reject::InvalidTitle);
                }
                if description.len() > MAX_DESCRIPTION {
                    return Err(Reject::InvalidDescription);
                }
                let prices = 1..=MAX_AMOUNT;
                if !prices.contains(&start_price) || !prices.contains(&min_increment) {
                    return Err(Reject::InvalidPrice);
                }
                if !(MIN_DURATION_MS..=MAX_DURATION_MS).contains(&duration_ms) {
                    return Err(Reject::InvalidDuration);
                }
                if self.auctions.open() >= MAX_OPEN {
                    return Err(Reject::TooManyOpen);
                }
                self.last_id += 1;
                let ends_ms = now_ms + duration_ms;
                let auction = Auction {
                    id: self.last_id,
                    seller,
                    title,
                    description,
                    category,
                    start_price,
                    min_increment,
                    created_ms: now_ms,
                    ends_ms,
                    status: Status::Open,
                    bid_count: 0,
                    bids: VecDeque::new(),
                };
                (self.last_id, Event::Created(auction), Some(ends_ms))
            }
            Command::Bid {
                auction_id,
                bidder,
                amount,
            } => {
                check_user(&bidder)?;
                let a = self.open_auction(auction_id, now_ms)?;
                if a.seller == bidder {
                    return Err(Reject::SellerCannotBid);
                }
                if amount > MAX_AMOUNT {
                    return Err(Reject::InvalidPrice);
                }
                if amount < a.min_next_bid() {
                    return Err(Reject::BidTooLow);
                }
                let ends_ms = a.ends_ms.max(now_ms + EXTENSION_MS);
                let timer = (ends_ms != a.ends_ms).then_some(ends_ms);
                let event = Event::Bid {
                    auction_id,
                    bid: Bid {
                        bidder,
                        amount,
                        time_ms: now_ms,
                    },
                    bid_count: a.bid_count.saturating_add(1),
                    ends_ms,
                };
                (auction_id, event, timer)
            }
            Command::Cancel { auction_id, user } => {
                let a = self.open_auction(auction_id, now_ms)?;
                if a.seller != user {
                    return Err(Reject::NotTheSeller);
                }
                if a.bid_count > 0 {
                    return Err(Reject::HasBids);
                }
                let status = Status::Canceled;
                (auction_id, Event::Ended { auction_id, status }, None)
            }
        };
        Ok(self.applied(auction_id, event, timer_ms))
    }

    /// Ends the auction when its time is up. A timer that was overtaken by an extension or a
    /// cancellation does nothing.
    pub fn on_timer(&mut self, auction_id: i64, now_ms: i64) -> Option<Applied> {
        let a = self.auctions.get(auction_id)?;
        if a.status != Status::Open || now_ms < a.ends_ms {
            return None;
        }
        let status = if a.bid_count > 0 {
            Status::Sold
        } else {
            Status::Unsold
        };
        Some(self.applied(auction_id, Event::Ended { auction_id, status }, None))
    }

    fn applied(&mut self, auction_id: i64, event: Event, timer_ms: Option<i64>) -> Applied {
        self.auctions.apply(&event);
        self.seq += 1;
        Applied {
            auction_id,
            event,
            timer_ms,
        }
    }

    /// The timer may fire a little after the end; bids are refused from the end on.
    fn open_auction(&self, id: i64, now_ms: i64) -> Result<&Auction, Reject> {
        let a = self.auctions.get(id).ok_or(Reject::UnknownAuction)?;
        if a.status != Status::Open || now_ms >= a.ends_ms {
            return Err(Reject::AuctionEnded);
        }
        Ok(a)
    }
}

fn check_user(name: &str) -> Result<(), Reject> {
    let valid = (1..=MAX_USER).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    valid.then_some(()).ok_or(Reject::InvalidUser)
}
