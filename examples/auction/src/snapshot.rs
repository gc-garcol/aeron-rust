//! The engine state in a cluster snapshot. Pending timers are not in it: the consensus module
//! keeps them in its own.

use crate::domain::{Engine, MAX_BIDS};
use crate::protocol::{read_auction, read_bids, write_auction, write_bids};
use crate::wire::{Reader, WireError, Writer};

const MAGIC: &[u8; 8] = b"AUCTION1";

pub fn encode(engine: &Engine) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(MAGIC);
    w.i64(engine.last_id);
    w.u64(engine.seq);
    w.u32(engine.auctions.len() as u32);
    for a in engine.auctions.iter() {
        write_auction(&mut w, a);
        write_bids(&mut w, a.bids.iter());
    }
    w.0
}

pub fn decode(bytes: &[u8]) -> Result<Engine, WireError> {
    let mut r = Reader::new(bytes);
    if &r.array::<8>()? != MAGIC {
        return Err(WireError::Invalid("magic"));
    }
    let mut engine = Engine {
        last_id: r.i64()?,
        seq: r.u64()?,
        ..Engine::default()
    };
    for _ in 0..r.u32()? {
        let mut a = read_auction(&mut r)?;
        a.bids = read_bids(&mut r)?.into();
        if a.id < 1 || a.id > engine.last_id {
            return Err(WireError::Invalid("auction id"));
        }
        if a.bids.len() != MAX_BIDS.min(a.bid_count as usize) {
            return Err(WireError::Invalid("number of bids"));
        }
        if !engine.auctions.insert(a) {
            return Err(WireError::Invalid("auction id, used twice"));
        }
    }
    r.end()?;
    Ok(engine)
}
