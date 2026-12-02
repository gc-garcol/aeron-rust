//! The RFQ domain: static data (users, instruments) and the RFQ state machine.
//!
//! Pure and deterministic (design decision C2): no networking, clocks or cluster types here.

mod engine;
mod instruments;
mod rfq;
mod users;

pub use engine::{expiry_timer_id, Command, Effect, RfqEngine, FAILED_RFQ_ID};
pub use instruments::{Instrument, Instruments};
pub use rfq::{Rfq, RfqState, NULL_PRICE, NULL_USER};
pub use users::{is_valid_user, VALID_USERS};
