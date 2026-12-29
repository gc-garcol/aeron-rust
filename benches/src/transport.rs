//! Messages between two processes over IPC or UDP on this host, through a media driver in a
//! third process.
//!
//! The driver runs a conductor thread and one busy thread for sending and receiving; the client
//! and the other process are busy too. For IPC the driver is not on the path of a message.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context, ExclusivePublication, Subscription};

use crate::drive::{drive, Echoes, Port, Report, Run};
use crate::ports::free_port;
use crate::process::{ready, wait_for_stop, Process};
use crate::wait_connected;

const REQUEST_STREAM: i32 = 1001;
const RESPONSE_STREAM: i32 = 1002;
const FRAGMENT_LIMIT: usize = 64;
/// Longest payload that fits one fragment of the default UDP MTU.
pub const MAX_PAYLOAD_LENGTH: usize = 1_376;

/// The first byte of a message to the sink: a normal one, or one that asks for the count.
const DATA: u8 = 0;
const COUNT: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Media {
    Ipc,
    Udp,
}

impl Media {
    pub fn name(self) -> &'static str {
        match self {
            Media::Ipc => "ipc",
            Media::Udp => "udp",
        }
    }

    fn channel(self) -> String {
        match self {
            Media::Ipc => "aeron:ipc".into(),
            Media::Udp => format!("aeron:udp?endpoint=localhost:{}", free_port()),
        }
    }
}

fn connect(dir: impl Into<PathBuf>) -> Result<Aeron, String> {
    let mut ctx = Context::new(dir);
    ctx.idle_sleep = Duration::from_millis(1);
    Aeron::connect(ctx).map_err(|e| e.to_string())
}

/// A connection from this process to an echo or sink process.
struct Link {
    publication: ExclusivePublication,
    subscription: Subscription,
    _aeron: Aeron,
    _peer: Process,
    _driver: Process,
    _dir: TempDir,
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Link {
    fn open(media: Media, peer: &str) -> Result<Self, String> {
        let name = format!("aeron-bench-{}-{peer}-{}", media.name(), std::process::id());
        // In memory where the host has such a directory, as Aeron's own default on Linux.
        let shm = PathBuf::from("/dev/shm");
        let base = if shm.is_dir() {
            shm
        } else {
            std::env::temp_dir()
        };
        let dir = TempDir(base.join(name));
        let _ = std::fs::remove_dir_all(&dir.0);
        let (request, response) = (media.channel(), media.channel());
        let driver = Process::driver(&dir.0, "SHARED_NETWORK", "noop")?;
        let mut peer = Process::start(&[peer, &dir.0.to_string_lossy(), &request, &response])?;
        peer.wait_ready()?;
        let aeron = connect(&dir.0)?;
        let subscription = aeron
            .add_subscription(&response, RESPONSE_STREAM)
            .map_err(|e| e.to_string())?;
        let publication = aeron
            .add_exclusive_publication(&request, REQUEST_STREAM)
            .map_err(|e| e.to_string())?;
        wait_connected(|| publication.is_connected() && subscription.is_connected());
        Ok(Self {
            publication,
            subscription,
            _aeron: aeron,
            _peer: peer,
            _driver: driver,
            _dir: dir,
        })
    }
}

impl Port for Link {
    fn offer(&mut self, payload: &[u8]) -> Result<bool, String> {
        let result = self.publication.offer(payload).map_err(|e| e.to_string())?;
        Ok(result.is_success())
    }

    fn poll(&mut self, echoes: &mut Echoes) -> usize {
        self.subscription
            .poll(|b, _| echoes.on_echo(b), FRAGMENT_LIMIT)
    }

    fn idle(&mut self) {
        std::hint::spin_loop();
    }
}

/// A process that echoes messages, for round-trip latency.
pub struct EchoLink(Link);

impl EchoLink {
    pub fn open(media: Media) -> Result<Self, String> {
        Link::open(media, "echo").map(Self)
    }

    pub fn run(&mut self, run: Run) -> Result<Report, String> {
        drive(&mut self.0, run)
    }
}

/// A process that counts messages, for one-way throughput.
pub struct SinkLink(Link);

impl SinkLink {
    pub fn open(media: Media) -> Result<Self, String> {
        Link::open(media, "sink").map(Self)
    }

    /// Sends messages for `duration`. Returns messages per second, up to the time the sink
    /// confirmed that it received them all.
    pub fn run(&mut self, payload_length: usize, duration: Duration) -> Result<f64, String> {
        let link = &mut self.0;
        let mut payload = vec![DATA; payload_length];
        let mut sent = 0u64;
        let begin = Instant::now();
        loop {
            // The clock is read every 1024 messages.
            if sent.is_multiple_of(1024) && begin.elapsed() >= duration {
                break;
            }
            send(link, &payload)?;
            sent += 1;
        }
        payload[0] = COUNT;
        send(link, &payload)?;
        sent += 1;
        let mut confirmed = None;
        let deadline = Instant::now() + Duration::from_secs(15);
        while confirmed.is_none() {
            link.subscription.poll(
                |b, _| confirmed = b.first_chunk().map(|b| u64::from_le_bytes(*b)),
                1,
            );
            if Instant::now() >= deadline {
                return Err("the sink did not confirm the messages".into());
            }
        }
        let elapsed = begin.elapsed();
        if confirmed != Some(sent) {
            return Err(format!("sent {sent} messages, the sink got {confirmed:?}"));
        }
        Ok(sent as f64 / elapsed.as_secs_f64())
    }
}

fn send(link: &mut Link, payload: &[u8]) -> Result<(), String> {
    while !link.offer(payload)? {
        if !link.publication.is_connected() {
            return Err("disconnected".into());
        }
        std::hint::spin_loop();
    }
    Ok(())
}

/// Sends `payload` unless the process is stopping.
fn reply(publication: &mut ExclusivePublication, payload: &[u8], running: &AtomicBool) {
    while !matches!(publication.offer(payload), Ok(r) if r.is_success()) {
        if !running.load(Ordering::Relaxed) {
            return;
        }
        std::hint::spin_loop();
    }
}

fn serve(
    dir: &str,
    request: &str,
    response: &str,
    mut on_message: impl FnMut(&[u8], &mut ExclusivePublication, &AtomicBool),
) {
    let aeron = connect(dir).expect("client connects");
    let subscription = aeron
        .add_subscription(request, REQUEST_STREAM)
        .expect("subscription");
    let mut publication = aeron
        .add_exclusive_publication(response, RESPONSE_STREAM)
        .expect("publication");
    let running = Arc::new(AtomicBool::new(true));
    let stop = Arc::clone(&running);
    std::thread::spawn(move || {
        wait_for_stop();
        stop.store(false, Ordering::Relaxed);
    });
    ready();
    while running.load(Ordering::Relaxed) {
        let fragments = subscription.poll(
            |b, _| on_message(b, &mut publication, &running),
            FRAGMENT_LIMIT,
        );
        if fragments == 0 {
            std::hint::spin_loop();
        }
    }
}

/// The echo process.
pub fn run_echo(dir: &str, request: &str, response: &str) {
    serve(dir, request, response, reply_same);
}

fn reply_same(message: &[u8], publication: &mut ExclusivePublication, running: &AtomicBool) {
    reply(publication, message, running);
}

/// The sink process.
pub fn run_sink(dir: &str, request: &str, response: &str) {
    let mut count = 0u64;
    serve(dir, request, response, |message, publication, running| {
        count += 1;
        if message[0] == COUNT {
            reply(publication, &count.to_le_bytes(), running);
            count = 0;
        }
    });
}
