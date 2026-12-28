//! Messages between the gateway and the cluster.
//!
//! Every message starts with a version and a type (one byte each); integers are little-endian,
//! texts have a two-byte length. A request carries the W3C trace context of its caller, which is
//! how one trace spans the gateway and all members: the log hands it to each of them.
//!
//! Messages stay within one fragment, see [`MAX_MESSAGE`].

use std::collections::VecDeque;

use crate::domain::{Auction, Bid, Category, Command, Event, Reject, Status};
use crate::wire::{Reader, WireError, Writer};

const VERSION: u8 = 1;
/// The default MTU without the frame header and the cluster's session header.
pub const MAX_MESSAGE: usize = 1408 - 32 - 32;
/// Bids per [`Reply::Bids`].
pub const BIDS_PER_MESSAGE: usize = 25;
/// Auctions per answer to a [`Ask::Sync`].
pub const AUCTIONS_PER_PAGE: usize = 20;

/// `traceparent` in binary; all zero without a trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TraceContext {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ask {
    Command(Command),
    /// Send the state of the auctions with an id above `after`.
    Sync {
        after: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Chosen by the sender, returned in the reply.
    pub correlation: i64,
    pub trace: TraceContext,
    pub ask: Ask,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Done {
        correlation: i64,
        auction_id: i64,
    },
    Refused {
        correlation: i64,
        reject: Reject,
        /// The next valid bid, or 0.
        min_next_bid: i64,
    },
    /// Goes to every session.
    Event {
        seq: u64,
        event: Event,
    },
    /// One auction of a page, without its bids.
    Auction(Auction),
    Bids {
        auction_id: i64,
        bids: Vec<Bid>,
    },
    /// Ends a page. The state is the one after event `seq`.
    Page {
        correlation: i64,
        seq: u64,
        /// How many `Auction` and `Bids` messages the page has.
        messages: u32,
        /// Ask for the rest after this id; 0 when there is none.
        next: i64,
    },
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u8(VERSION);
        w.u8(match &self.ask {
            Ask::Command(Command::Create { .. }) => 1,
            Ask::Command(Command::Bid { .. }) => 2,
            Ask::Command(Command::Cancel { .. }) => 3,
            Ask::Sync { .. } => 4,
        });
        w.i64(self.correlation);
        w.bytes(&self.trace.trace_id);
        w.bytes(&self.trace.span_id);
        w.u8(self.trace.flags);
        match &self.ask {
            Ask::Command(Command::Create {
                seller,
                title,
                description,
                category,
                start_price,
                min_increment,
                duration_ms,
            }) => {
                w.text(seller);
                w.text(title);
                w.text(description);
                w.u8(category.code());
                w.i64(*start_price);
                w.i64(*min_increment);
                w.i64(*duration_ms);
            }
            Ask::Command(Command::Bid {
                auction_id,
                bidder,
                amount,
            }) => {
                w.i64(*auction_id);
                w.text(bidder);
                w.i64(*amount);
            }
            Ask::Command(Command::Cancel { auction_id, user }) => {
                w.i64(*auction_id);
                w.text(user);
            }
            Ask::Sync { after } => w.i64(*after),
        }
        w.0
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut r = Reader::new(bytes);
        let kind = kind(&mut r)?;
        let correlation = r.i64()?;
        let trace = TraceContext {
            trace_id: r.array()?,
            span_id: r.array()?,
            flags: r.u8()?,
        };
        let ask = match kind {
            1 => Ask::Command(Command::Create {
                seller: r.text()?,
                title: r.text()?,
                description: r.text()?,
                category: category(&mut r)?,
                start_price: r.i64()?,
                min_increment: r.i64()?,
                duration_ms: r.i64()?,
            }),
            2 => Ask::Command(Command::Bid {
                auction_id: r.i64()?,
                bidder: r.text()?,
                amount: r.i64()?,
            }),
            3 => Ask::Command(Command::Cancel {
                auction_id: r.i64()?,
                user: r.text()?,
            }),
            4 => Ask::Sync { after: r.i64()? },
            _ => return Err(WireError::Invalid("request type")),
        };
        r.end()?;
        Ok(Self {
            correlation,
            trace,
            ask,
        })
    }
}

impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u8(VERSION);
        match self {
            Self::Done {
                correlation,
                auction_id,
            } => {
                w.u8(1);
                w.i64(*correlation);
                w.i64(*auction_id);
            }
            Self::Refused {
                correlation,
                reject,
                min_next_bid,
            } => {
                w.u8(2);
                w.i64(*correlation);
                w.u8(reject.code());
                w.i64(*min_next_bid);
            }
            Self::Event { seq, event } => match event {
                Event::Created(a) => {
                    w.u8(3);
                    w.u64(*seq);
                    write_auction(&mut w, a);
                }
                Event::Bid {
                    auction_id,
                    bid,
                    bid_count,
                    ends_ms,
                } => {
                    w.u8(4);
                    w.u64(*seq);
                    w.i64(*auction_id);
                    write_bid(&mut w, bid);
                    w.u32(*bid_count);
                    w.i64(*ends_ms);
                }
                Event::Ended { auction_id, status } => {
                    w.u8(5);
                    w.u64(*seq);
                    w.i64(*auction_id);
                    w.u8(status.code());
                }
            },
            Self::Auction(a) => {
                w.u8(6);
                write_auction(&mut w, a);
            }
            Self::Bids { auction_id, bids } => {
                w.u8(7);
                w.i64(*auction_id);
                write_bids(&mut w, bids.iter());
            }
            Self::Page {
                correlation,
                seq,
                messages,
                next,
            } => {
                w.u8(8);
                w.i64(*correlation);
                w.u64(*seq);
                w.u32(*messages);
                w.i64(*next);
            }
        }
        w.0
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut r = Reader::new(bytes);
        let reply = match kind(&mut r)? {
            1 => Self::Done {
                correlation: r.i64()?,
                auction_id: r.i64()?,
            },
            2 => Self::Refused {
                correlation: r.i64()?,
                reject: Reject::from_code(r.u8()?).ok_or(WireError::Invalid("reject code"))?,
                min_next_bid: r.i64()?,
            },
            3 => Self::Event {
                seq: r.u64()?,
                event: Event::Created(read_auction(&mut r)?),
            },
            4 => Self::Event {
                seq: r.u64()?,
                event: Event::Bid {
                    auction_id: r.i64()?,
                    bid: read_bid(&mut r)?,
                    bid_count: r.u32()?,
                    ends_ms: r.i64()?,
                },
            },
            5 => Self::Event {
                seq: r.u64()?,
                event: Event::Ended {
                    auction_id: r.i64()?,
                    status: status(&mut r)?,
                },
            },
            6 => Self::Auction(read_auction(&mut r)?),
            7 => Self::Bids {
                auction_id: r.i64()?,
                bids: read_bids(&mut r)?,
            },
            8 => Self::Page {
                correlation: r.i64()?,
                seq: r.u64()?,
                messages: r.u32()?,
                next: r.i64()?,
            },
            _ => return Err(WireError::Invalid("reply type")),
        };
        r.end()?;
        Ok(reply)
    }
}

fn kind(r: &mut Reader<'_>) -> Result<u8, WireError> {
    if r.u8()? != VERSION {
        return Err(WireError::Invalid("version"));
    }
    r.u8()
}

fn category(r: &mut Reader<'_>) -> Result<Category, WireError> {
    Category::from_code(r.u8()?).ok_or(WireError::Invalid("category"))
}

fn status(r: &mut Reader<'_>) -> Result<Status, WireError> {
    Status::from_code(r.u8()?).ok_or(WireError::Invalid("status"))
}

/// Writes everything but the bids.
pub(crate) fn write_auction(w: &mut Writer, a: &Auction) {
    w.i64(a.id);
    w.text(&a.seller);
    w.text(&a.title);
    w.text(&a.description);
    w.u8(a.category.code());
    w.i64(a.start_price);
    w.i64(a.min_increment);
    w.i64(a.created_ms);
    w.i64(a.ends_ms);
    w.u8(a.status.code());
    w.u32(a.bid_count);
}

pub(crate) fn read_auction(r: &mut Reader<'_>) -> Result<Auction, WireError> {
    Ok(Auction {
        id: r.i64()?,
        seller: r.text()?,
        title: r.text()?,
        description: r.text()?,
        category: category(r)?,
        start_price: r.i64()?,
        min_increment: r.i64()?,
        created_ms: r.i64()?,
        ends_ms: r.i64()?,
        status: status(r)?,
        bid_count: r.u32()?,
        bids: VecDeque::new(),
    })
}

fn write_bid(w: &mut Writer, b: &Bid) {
    w.text(&b.bidder);
    w.i64(b.amount);
    w.i64(b.time_ms);
}

fn read_bid(r: &mut Reader<'_>) -> Result<Bid, WireError> {
    Ok(Bid {
        bidder: r.text()?,
        amount: r.i64()?,
        time_ms: r.i64()?,
    })
}

pub(crate) fn write_bids<'a>(w: &mut Writer, bids: impl ExactSizeIterator<Item = &'a Bid>) {
    w.u32(bids.len() as u32);
    for b in bids {
        write_bid(w, b);
    }
}

pub(crate) fn read_bids(r: &mut Reader<'_>) -> Result<Vec<Bid>, WireError> {
    (0..r.u32()?).map(|_| read_bid(r)).collect()
}
