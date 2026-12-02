//! Instrument static data keyed by CUSIP (Req 5).

use std::collections::BTreeMap;

use crate::protocol::Cusip;

/// A tradable instrument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instrument {
    pub cusip: Cusip,
    pub enabled: bool,
    pub min_size: i32,
}

/// All instruments, ordered by CUSIP so iteration is deterministic (C6).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Instruments {
    by_cusip: BTreeMap<Cusip, Instrument>,
}

impl Instruments {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `instrument`, replacing any instrument with the same CUSIP (Req 5.1).
    pub fn add(&mut self, instrument: Instrument) {
        self.by_cusip.insert(instrument.cusip.clone(), instrument);
    }

    /// Sets the enabled flag; `false` if the CUSIP is unknown (Req 5.2, 5.3).
    pub fn set_enabled(&mut self, cusip: &Cusip, enabled: bool) -> bool {
        match self.by_cusip.get_mut(cusip) {
            Some(i) => {
                i.enabled = enabled;
                true
            }
            None => false,
        }
    }

    pub fn get(&self, cusip: &Cusip) -> Option<&Instrument> {
        self.by_cusip.get(cusip)
    }

    /// Instruments in ascending CUSIP order (Req 5.5).
    pub fn iter(&self) -> impl Iterator<Item = &Instrument> {
        self.by_cusip.values()
    }

    pub fn len(&self) -> usize {
        self.by_cusip.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_cusip.is_empty()
    }
}
