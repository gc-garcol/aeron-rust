//! Aeron client library: client conductor, publications, subscriptions, images and fragment
//! assembler.

pub mod term_appender;

pub use term_appender::{
    AppendError, AppendOutcome, BufferClaim, ClaimOutcome, ConcurrentTermAppender,
    ExclusiveTermAppender, HeaderWriter, ReservedValueSupplier,
};
