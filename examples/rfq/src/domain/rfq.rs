//! One RFQ and its lifecycle state machine (Req 13).

use crate::protocol::{Correlation, Cusip, Side};

/// Null user id (`int32` null value), e.g. no responder yet.
pub const NULL_USER: i32 = i32::MIN;
/// Null price (`int64` null value), e.g. not quoted yet.
pub const NULL_PRICE: i64 = i64::MIN;

/// Lifecycle state of an RFQ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RfqState {
    Created,
    Quoted,
    Countered,
    Accepted,
    Rejected,
    Canceled,
    Expired,
}

impl RfqState {
    /// Every state.
    pub const ALL: [RfqState; 7] = [
        RfqState::Created,
        RfqState::Quoted,
        RfqState::Countered,
        RfqState::Accepted,
        RfqState::Rejected,
        RfqState::Canceled,
        RfqState::Expired,
    ];

    /// The transition table of Req 13.1; nothing else is allowed (design decision C3).
    pub fn can_transition(self, to: RfqState) -> bool {
        use RfqState::*;
        matches!(
            (self, to),
            (Created, Quoted | Canceled | Expired)
                | (Quoted, Countered | Accepted | Rejected | Canceled | Expired)
                | (
                    Countered,
                    Countered | Accepted | Rejected | Canceled | Expired
                )
        )
    }

    /// CREATED, QUOTED or COUNTERED.
    pub fn is_live(self) -> bool {
        matches!(
            self,
            RfqState::Created | RfqState::Quoted | RfqState::Countered
        )
    }

    /// ACCEPTED, REJECTED, CANCELED or EXPIRED.
    pub fn is_terminal(self) -> bool {
        !self.is_live()
    }

    /// Upstream state name.
    pub fn name(self) -> &'static str {
        match self {
            RfqState::Created => "CREATED",
            RfqState::Quoted => "QUOTED",
            RfqState::Countered => "COUNTERED",
            RfqState::Accepted => "ACCEPTED",
            RfqState::Rejected => "REJECTED",
            RfqState::Canceled => "CANCELED",
            RfqState::Expired => "EXPIRED",
        }
    }
}

/// One request for quote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rfq {
    pub(crate) id: i32,
    pub(crate) correlation: Correlation,
    pub(crate) expire_time_ms: i64,
    pub(crate) quantity: i64,
    pub(crate) side: Side,
    pub(crate) cusip: Cusip,
    pub(crate) requester: i32,
    pub(crate) responder: i32,
    pub(crate) price: i64,
    pub(crate) last_counter_user: i32,
    pub(crate) closed_by: i32,
    pub(crate) state: RfqState,
}

impl Rfq {
    /// A new RFQ in CREATED with no responder, price or counter.
    pub fn new(
        id: i32,
        correlation: Correlation,
        expire_time_ms: i64,
        quantity: i64,
        side: Side,
        cusip: Cusip,
        requester: i32,
    ) -> Self {
        Self {
            id,
            correlation,
            expire_time_ms,
            quantity,
            side,
            cusip,
            requester,
            responder: NULL_USER,
            price: NULL_PRICE,
            last_counter_user: NULL_USER,
            closed_by: NULL_USER,
            state: RfqState::Created,
        }
    }

    pub fn id(&self) -> i32 {
        self.id
    }
    /// Correlation of the creating command.
    pub fn correlation(&self) -> &Correlation {
        &self.correlation
    }
    pub fn expire_time_ms(&self) -> i64 {
        self.expire_time_ms
    }
    pub fn quantity(&self) -> i64 {
        self.quantity
    }
    pub fn side(&self) -> Side {
        self.side
    }
    pub fn cusip(&self) -> &Cusip {
        &self.cusip
    }
    pub fn requester(&self) -> i32 {
        self.requester
    }
    /// The responder, or [`NULL_USER`].
    pub fn responder(&self) -> i32 {
        self.responder
    }
    /// The current price, or [`NULL_PRICE`].
    pub fn price(&self) -> i64 {
        self.price
    }
    /// The user who countered last, or [`NULL_USER`].
    pub fn last_counter_user(&self) -> i32 {
        self.last_counter_user
    }
    /// The user who accepted or rejected, or [`NULL_USER`].
    pub fn closed_by(&self) -> i32 {
        self.closed_by
    }
    pub fn state(&self) -> RfqState {
        self.state
    }

    pub fn has_responder(&self) -> bool {
        self.responder != NULL_USER
    }

    /// The user whose price is current: the last counterer, else the responder.
    pub fn price_setter(&self) -> i32 {
        if self.last_counter_user != NULL_USER {
            self.last_counter_user
        } else {
            self.responder
        }
    }

    /// `true` for the requester and (once set) the responder.
    pub fn is_involved(&self, user: i32) -> bool {
        user != NULL_USER && (user == self.requester || user == self.responder)
    }

    /// Moves to `to` if the table allows it; otherwise leaves the RFQ unchanged and returns
    /// `false` (Req 13.3).
    pub fn transition(&mut self, to: RfqState) -> bool {
        if !self.state.can_transition(to) {
            return false;
        }
        self.state = to;
        true
    }
}
