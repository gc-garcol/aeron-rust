//! Aeron Media Driver: driver conductor, sender, receiver, flow, congestion and loss control.

pub mod config;

pub use config::{ConfigError, DriverConfig, IdleStrategyConfig, Properties, ThreadingMode};
