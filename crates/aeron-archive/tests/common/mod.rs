//! Test harness: an embedded Rust driver, an archive, and a raw control-protocol client.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use aeron_archive::{Archive, ArchiveContext};
use aeron_client::{Aeron, Context, ExclusivePublication, FragmentAssembler, Header, Subscription};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use aeron_sbe::archive::{self, AuthConnectRequest, ControlResponse, ControlResponseCode, Message};

pub struct Env {
    pub driver: MediaDriver,
    pub aeron_dir: PathBuf,
    pub archive_dir: PathBuf,
}

impl Env {
    pub fn new(name: &str) -> Self {
        let base =
            std::env::temp_dir().join(format!("aeron-archive-test-{name}-{}", std::process::id()));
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

/// Protocol version 1.12.0.
pub const CLIENT_VERSION: i32 = (1 << 16) | (12 << 8);

/// A minimal archive control client speaking raw SBE.
pub struct RawClient {
    pub request: ExclusivePublication,
    pub response: Subscription,
    pub control_session_id: i64,
    next_correlation_id: i64,
    pending: Vec<Message>,
}

impl RawClient {
    pub fn open(aeron: &Aeron, response_stream_id: i32) -> Self {
        let response = aeron
            .add_subscription("aeron:ipc", response_stream_id)
            .unwrap();
        let request = aeron
            .add_exclusive_publication("aeron:ipc?term-length=64k", 10)
            .unwrap();
        wait(|| request.is_connected());
        Self {
            request,
            response,
            control_session_id: -1,
            next_correlation_id: 1,
            pending: Vec::new(),
        }
    }

    pub fn next_id(&mut self) -> i64 {
        self.next_correlation_id += 1;
        self.next_correlation_id
    }

    pub fn send(&mut self, message: &Message) {
        let mut bytes = Vec::new();
        message.encode(&mut bytes).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.request.offer(&bytes).unwrap().is_success() {
            assert!(Instant::now() < deadline, "request not sent");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Next message matching `pred` (others are kept for later), skipping pings.
    pub fn expect(&mut self, mut pred: impl FnMut(&Message) -> bool) -> Message {
        if let Some(i) = self.pending.iter().position(&mut pred) {
            return self.pending.remove(i);
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(
                Instant::now() < deadline,
                "expected message not received; pending={:?}",
                self.pending
            );
            let mut got = Vec::new();
            let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
                if let Ok(m) = Message::decode(b) {
                    got.push(m);
                }
            });
            self.response.poll(|b, h| assembler.on_fragment(b, h), 10);
            drop(assembler);
            // Keep every non-ping message; later matches in the same batch stay pending.
            self.pending
                .extend(got.into_iter().filter(|m| !matches!(m, Message::Ping(_))));
            if let Some(i) = self.pending.iter().position(&mut pred) {
                return self.pending.remove(i);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Polls once and returns a message matching `pred` if one has arrived.
    pub fn try_expect(&mut self, mut pred: impl FnMut(&Message) -> bool) -> Option<Message> {
        let mut got = Vec::new();
        let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
            if let Ok(m) = Message::decode(b) {
                got.push(m);
            }
        });
        self.response.poll(|b, h| assembler.on_fragment(b, h), 10);
        drop(assembler);
        self.pending
            .extend(got.into_iter().filter(|m| !matches!(m, Message::Ping(_))));
        let i = self.pending.iter().position(&mut pred)?;
        Some(self.pending.remove(i))
    }

    pub fn response(&mut self, correlation_id: i64) -> ControlResponse {
        match self.expect(
            |m| matches!(m, Message::ControlResponse(r) if r.correlation_id == correlation_id),
        ) {
            Message::ControlResponse(r) => r,
            _ => unreachable!(),
        }
    }

    /// Connects (AuthConnectRequest) and returns the connect response.
    pub fn connect_with(&mut self, version: i32, credentials: &[u8]) -> Message {
        let correlation_id = self.next_id();
        let stream = self.response.stream_id();
        self.send(&Message::AuthConnectRequest(AuthConnectRequest {
            correlation_id,
            response_stream_id: stream,
            version,
            response_channel: "aeron:ipc".into(),
            encoded_credentials: credentials.to_vec(),
            client_info: "rust-test".into(),
        }));
        self.expect(|m| match m {
            Message::ControlResponse(r) => r.correlation_id == correlation_id,
            Message::Challenge(c) => c.correlation_id == correlation_id,
            _ => false,
        })
    }

    pub fn connect(&mut self) {
        match self.connect_with(CLIENT_VERSION, &[]) {
            Message::ControlResponse(r) => {
                assert_eq!(r.code, ControlResponseCode::Ok, "{r:?}");
                self.control_session_id = r.control_session_id;
            }
            other => panic!("{other:?}"),
        }
    }

    /// Sends a request built from the session and a new correlation id, returning the
    /// correlation id.
    pub fn request(&mut self, build: impl FnOnce(i64, i64) -> Message) -> i64 {
        let correlation_id = self.next_id();
        let message = build(self.control_session_id, correlation_id);
        self.send(&message);
        correlation_id
    }

    /// Sends a request and waits for its control response.
    pub fn call(&mut self, build: impl FnOnce(i64, i64) -> Message) -> ControlResponse {
        let correlation_id = self.request(build);
        self.response(correlation_id)
    }

    pub fn signal(
        &mut self,
        recording_id: i64,
        signal: archive::RecordingSignal,
    ) -> archive::RecordingSignalEvent {
        match self.expect(|m| matches!(m, Message::RecordingSignalEvent(e) if e.recording_id == recording_id && e.signal == signal)) {
            Message::RecordingSignalEvent(e) => e,
            _ => unreachable!(),
        }
    }

    pub fn any_signal(
        &mut self,
        signal: archive::RecordingSignal,
    ) -> archive::RecordingSignalEvent {
        match self.expect(|m| matches!(m, Message::RecordingSignalEvent(e) if e.signal == signal)) {
            Message::RecordingSignalEvent(e) => e,
            _ => unreachable!(),
        }
    }
}

pub fn wait(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Simulates an unclean shutdown of a closed archive: the given recordings lose their stop
/// position and stop timestamp, as when the archive is killed while recording them.
pub fn force_unstopped(archive_dir: &Path, recording_ids: &[i64]) {
    let mut catalog = aeron_archive::Catalog::open(
        archive_dir,
        aeron_archive::catalog::DEFAULT_CAPACITY,
        None,
        0,
    )
    .unwrap();
    for id in recording_ids {
        catalog.extend(*id).unwrap();
    }
}
