//! Aeron wire protocol: frame codec and printer, channel URI parser and printer, log buffer
//! layout, CnC layout.

pub mod frame;

pub use frame::{Frame, FrameCodec, FrameError};
