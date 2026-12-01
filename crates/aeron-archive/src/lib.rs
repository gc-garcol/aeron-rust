//! Aeron Archive: archive conductor, catalog, recording, replay and replication.

pub mod catalog;

pub use catalog::{Catalog, CatalogError, RecordingDescriptorEntry};
