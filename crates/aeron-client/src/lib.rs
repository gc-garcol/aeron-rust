//! Aeron client library: client conductor, publications, subscriptions, images and fragment
//! assembler.

pub mod aeron;
pub mod conductor;
pub mod context;
pub mod error;
pub mod fragment_assembler;
pub mod header;
pub mod image;
pub mod publication;
pub mod subscription;
pub mod term_appender;
pub mod term_reader;

pub use aeron::Aeron;
pub use context::Context;
pub use error::{AeronError, AeronResult};
pub use fragment_assembler::FragmentAssembler;
pub use header::{ControlledPollAction, Header};
pub use image::{Image, ImagePositionError, LocalPosition, Position};
pub use publication::{ExclusivePublication, OfferResult, Publication, TryClaim};
pub use subscription::{ClientImage, ImageHandler, Subscription};
pub use term_appender::{
    AppendError, AppendOutcome, BufferClaim, ClaimOutcome, ConcurrentTermAppender,
    ExclusiveTermAppender, HeaderWriter, ReservedValueSupplier,
};
