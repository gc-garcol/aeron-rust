//! Aeron Archive: archive conductor, catalog, recording, replay and replication.
//!
//! [`Archive::launch`] starts an [`ArchiveConductor`] on its own thread against a running
//! media driver. Clients talk to it with the upstream archive control protocol over the
//! local control channel (`aeron:ipc?term-length=64k`, stream 10) and, if configured, a
//! remote control channel.

pub mod catalog;
pub mod conductor;
pub mod context;
pub mod control;
pub mod mark_file;
pub mod recording;
pub mod replay;
pub mod replication;
pub mod segment;

use aeron_agrona::{AgentRunner, IdleStrategy, SleepingIdleStrategy, YieldingIdleStrategy};

pub use catalog::{Catalog, CatalogError, RecordingDescriptorEntry};
pub use conductor::{ArchiveConductor, ArchiveError};
pub use context::{ArchiveContext, Authenticator, NullAuthenticator, SessionProxy};

/// A running archive.
#[derive(Debug)]
pub struct Archive {
    archive_id: i64,
    runner: AgentRunner,
}

impl Archive {
    /// Starts an archive for `ctx` on a dedicated thread.
    pub fn launch(ctx: ArchiveContext) -> Result<Self, ArchiveError> {
        let idle: Box<dyn IdleStrategy> = if ctx.idle_sleep.is_zero() {
            Box::new(YieldingIdleStrategy)
        } else {
            Box::new(SleepingIdleStrategy::new(ctx.idle_sleep))
        };
        let conductor = ArchiveConductor::new(ctx)?;
        let archive_id = conductor.archive_id();
        let runner = AgentRunner::start(conductor, idle, Box::new(|e| eprintln!("archive: {e}")))?;
        Ok(Self { archive_id, runner })
    }

    /// Id of this archive.
    pub fn archive_id(&self) -> i64 {
        self.archive_id
    }

    /// Stops the archive, closing sessions and syncing the catalog.
    pub fn close(&mut self) {
        self.runner.close();
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        self.close();
    }
}
