//! Test harness: an embedded Rust driver and archive.
#![allow(dead_code)]

use std::path::PathBuf;
use std::time::Duration;

use aeron_archive::{Archive, ArchiveContext};
use aeron_client::{Aeron, Context};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

pub struct Env {
    pub driver: MediaDriver,
    pub aeron_dir: PathBuf,
    pub archive_dir: PathBuf,
}

impl Env {
    pub fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "aeron-archive-client-test-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let aeron_dir = base.join("driver");
        let archive_dir = base.join("archive");
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, aeron_dir.to_str().unwrap())
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
            .set(prop::TERM_BUFFER_LENGTH, "64k")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
            .set(prop::PUBLICATION_LINGER_TIMEOUT, "100ms")
            .set(prop::CONDUCTOR_BUFFER_LENGTH, "1049344")
            .set(prop::COUNTERS_VALUES_BUFFER_LENGTH, "1m");
        let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
        Self {
            driver,
            aeron_dir,
            archive_dir,
        }
    }

    pub fn archive_context(&self) -> ArchiveContext {
        let mut ctx = ArchiveContext::new(&self.archive_dir, &self.aeron_dir);
        ctx.segment_file_length = 256 * 1024;
        ctx
    }

    pub fn archive(&self) -> Archive {
        Archive::launch(self.archive_context()).unwrap()
    }

    pub fn client(&self) -> Aeron {
        let mut ctx = Context::new(&self.aeron_dir);
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).unwrap()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        self.driver.close();
        if let Some(base) = self.aeron_dir.parent() {
            let _ = std::fs::remove_dir_all(base);
        }
    }
}
