//! Loss detection, NAKs and retransmission (Req 13.1-13.4).

mod common;
#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context};
use aeron_driver::config::prop;
use aeron_driver::system_counters;
use aeron_driver::wire;
use aeron_driver::DriverConductor;
use aeron_protocol::frame::{data, nak, setup, Frame, FrameCodec};
use ports::free_port;

const SESSION: i32 = 99;
const TERM_ID: i32 = 3;

struct Driver {
    runner: AgentRunner,
    dir: std::path::PathBuf,
}

impl Driver {
    fn start(name: &str, extra: &[(&str, &str)]) -> Self {
        let config = common::config(name, extra);
        let dir = config.aeron_dir.clone();
        let runner = AgentRunner::start(
            DriverConductor::new(config).unwrap(),
            YieldingIdleStrategy,
            Box::new(|e| eprintln!("driver: {e}")),
        )
        .unwrap();
        Self { runner, dir }
    }

    fn connect(&self) -> Aeron {
        let mut ctx = Context::new(&self.dir);
        ctx.driver_timeout = Duration::from_millis(5000);
        ctx.keepalive_interval = Duration::from_millis(20);
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).unwrap()
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.runner.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn free_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], free_port()))
}

fn data_frame(stream_id: i32, term_offset: i32, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![0u8; data::HEADER_LENGTH + payload.len()];
    let frame_length = b.len() as i32;
    wire::put_i32(&mut b, 0, frame_length);
    b[5] = data::BEGIN_AND_END_FLAGS;
    b[6] = 1; // DATA
    wire::put_i32(&mut b, data::TERM_OFFSET_FIELD_OFFSET, term_offset);
    wire::put_i32(&mut b, data::SESSION_ID_FIELD_OFFSET, SESSION);
    wire::put_i32(&mut b, data::STREAM_ID_FIELD_OFFSET, stream_id);
    wire::put_i32(&mut b, data::TERM_ID_FIELD_OFFSET, TERM_ID);
    b[data::HEADER_LENGTH..].copy_from_slice(payload);
    b
}

/// A raw sender that creates an image on the driver's receiver.
fn raw_sender_with_image(
    aeron: &Aeron,
    channel_extra: &str,
    stream_id: i32,
) -> (UdpSocket, SocketAddr, aeron_client::Subscription) {
    let endpoint = free_addr();
    let subscription = aeron
        .add_subscription(
            &format!("aeron:udp?endpoint={endpoint}{channel_extra}"),
            stream_id,
        )
        .unwrap();
    let raw = UdpSocket::bind("127.0.0.1:0").unwrap();
    raw.set_read_timeout(Some(Duration::from_millis(10)))
        .unwrap();
    let mut s = [0u8; setup::HEADER_LENGTH];
    wire::write_setup(
        &mut s,
        0,
        SESSION,
        stream_id,
        TERM_ID,
        TERM_ID,
        64 * 1024,
        1408,
        0,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while subscription.image_count() == 0 {
        assert!(Instant::now() < deadline, "no image");
        raw.send_to(&s, endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(10));
    }
    (raw, endpoint, subscription)
}

fn recv_frames(raw: &UdpSocket, for_ms: u64) -> Vec<(Frame, Instant)> {
    let mut out = Vec::new();
    let mut buf = [0u8; 2048];
    let deadline = Instant::now() + Duration::from_millis(for_ms);
    while Instant::now() < deadline {
        if let Ok((n, _)) = raw.recv_from(&mut buf) {
            out.push((FrameCodec::decode(&buf[..n]).unwrap().0, Instant::now()));
        }
    }
    out
}

fn naks(frames: &[(Frame, Instant)]) -> Vec<(aeron_protocol::frame::Nak, Instant)> {
    frames
        .iter()
        .filter_map(|(f, t)| match f {
            Frame::Nak(n) => Some((*n, *t)),
            _ => None,
        })
        .collect()
}

#[test]
fn nak_sent_after_delay_for_the_gap_and_retried_after_retry_delay() {
    let driver = Driver::start(
        "loss-nak-timing",
        &[
            (prop::NAK_UNICAST_DELAY, "30ms"),
            (prop::NAK_UNICAST_RETRY_DELAY_RATIO, "10"),
        ],
    );
    let aeron = driver.connect();
    let (raw, endpoint, subscription) = raw_sender_with_image(&aeron, "", 10);
    raw.send_to(&data_frame(10, 0, &[1u8; 32]), endpoint)
        .unwrap();
    let gap_created = Instant::now();
    raw.send_to(&data_frame(10, 128, &[3u8; 32]), endpoint)
        .unwrap();

    let frames = recv_frames(&raw, 500);
    let naks = naks(&frames);
    assert!(!naks.is_empty(), "no NAK");
    let (first, at) = naks[0];
    assert_eq!(
        (
            first.session_id,
            first.stream_id,
            first.term_id,
            first.term_offset,
            first.length
        ),
        (SESSION, 10, TERM_ID, 64, 64)
    );
    assert!(
        at - gap_created >= Duration::from_millis(25),
        "{:?}",
        at - gap_created
    );
    // Retry after 10 x 30 ms, not before.
    if naks.len() > 1 {
        assert!(
            naks[1].1 - at >= Duration::from_millis(250),
            "{:?}",
            naks[1].1 - at
        );
    }

    // Filling the gap stops the NAKs and delivers the data in order.
    raw.send_to(&data_frame(10, 64, &[2u8; 32]), endpoint)
        .unwrap();
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < 3 {
        assert!(Instant::now() < deadline);
        subscription.poll(|b, _| got.push(b[0]), 10);
    }
    assert_eq!(got, vec![1, 2, 3]);
    std::thread::sleep(Duration::from_millis(50));
    let later = naks_after(&raw, 400);
    assert!(later.is_empty(), "NAKs after gap filled: {later:?}");
}

fn naks_after(raw: &UdpSocket, ms: u64) -> Vec<aeron_protocol::frame::Nak> {
    naks(&recv_frames(raw, ms))
        .into_iter()
        .map(|(n, _)| n)
        .collect()
}

#[test]
fn unreliable_stream_fills_gap_with_padding() {
    let driver = Driver::start("loss-unreliable", &[(prop::NAK_UNICAST_DELAY, "10ms")]);
    let aeron = driver.connect();
    let (raw, endpoint, subscription) = raw_sender_with_image(&aeron, "|reliable=false", 11);
    raw.send_to(&data_frame(11, 0, &[1u8; 32]), endpoint)
        .unwrap();
    raw.send_to(&data_frame(11, 128, &[3u8; 32]), endpoint)
        .unwrap();
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while got.len() < 2 {
        assert!(Instant::now() < deadline, "got {got:?}");
        subscription.poll(|b, _| got.push(b[0]), 10);
    }
    assert_eq!(got, vec![1, 3]);
    let counters = aeron.counters_reader();
    assert_eq!(
        counters
            .counter_value(system_counters::LOSS_GAP_FILLS.id)
            .unwrap(),
        1
    );
    assert!(naks_after(&raw, 100).is_empty());
}

/// A raw receiver for a driver publication.
struct Peer {
    socket: UdpSocket,
    src: SocketAddr,
    session_id: i32,
    term_id: i32,
}

impl Peer {
    fn connect(publication_channel_peer: UdpSocket, stream_id: i32) -> Self {
        let socket = publication_channel_peer;
        socket
            .set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let mut buf = [0u8; 2048];
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "no setup");
            if let Ok((n, src)) = socket.recv_from(&mut buf) {
                if let Frame::Setup(s) = FrameCodec::decode(&buf[..n]).unwrap().0 {
                    let peer = Self {
                        socket,
                        src,
                        session_id: s.session_id,
                        term_id: s.active_term_id,
                    };
                    peer.sm(stream_id, 0, 64 * 1024);
                    return peer;
                }
            }
        }
    }

    fn sm(&self, stream_id: i32, offset: i32, window: i32) {
        let mut b = [0u8; wire::SM_WITH_GROUP_TAG_LENGTH];
        let n = wire::write_status_message(
            &mut b,
            0,
            self.session_id,
            stream_id,
            self.term_id,
            offset,
            window,
            1,
            None,
        );
        self.socket.send_to(&b[..n], self.src).unwrap();
    }

    fn nak(&self, stream_id: i32, offset: i32, length: i32) {
        let mut b = [0u8; nak::HEADER_LENGTH];
        wire::write_nak(
            &mut b,
            self.session_id,
            stream_id,
            self.term_id,
            offset,
            length,
        );
        self.socket.send_to(&b, self.src).unwrap();
    }

    fn data_frames_at(&self, offset: i32, ms: u64) -> usize {
        recv_frames(&self.socket, ms)
            .iter()
            .filter(|(f, _)| {
                matches!(f, Frame::Data { header, payload } if header.term_offset == offset && !payload.is_empty())
            })
            .count()
    }
}

#[test]
fn duplicate_naks_ignored_while_lingering_and_overwritten_naks_counted() {
    let driver = Driver::start(
        "loss-retransmit",
        &[(prop::RETRANSMIT_UNICAST_LINGER, "300ms")],
    );
    let aeron = driver.connect();
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let channel = format!(
        "aeron:udp?endpoint={}|term-length=64k",
        socket.local_addr().unwrap()
    );
    let mut publication = aeron.add_exclusive_publication(&channel, 12).unwrap();
    let peer = Peer::connect(socket, 12);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !publication.is_connected() || publication.position_limit() == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
    for _ in 0..4 {
        // 1344-byte frames: one per datagram with the default 1408-byte MTU.
        while !publication.offer(&[5u8; 1300]).unwrap().is_success() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(peer.data_frames_at(1344, 200), 1);

    // First NAK resends; duplicates during the linger are ignored (Req 13.2).
    peer.nak(12, 1344, 1344);
    peer.nak(12, 1344, 1344);
    peer.nak(12, 1344, 1344);
    assert_eq!(peer.data_frames_at(1344, 150), 1);
    std::thread::sleep(Duration::from_millis(250));
    peer.nak(12, 1344, 1344);
    assert_eq!(peer.data_frames_at(1344, 150), 1);

    // A NAK for data not in the term buffer is ignored and counted (Req 13.3).
    let counters = aeron.counters_reader();
    let before = counters
        .counter_value(system_counters::RETRANSMIT_OVERFLOW.id)
        .unwrap();
    peer.nak(12, 32 * 1024, 64);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        counters
            .counter_value(system_counters::RETRANSMIT_OVERFLOW.id)
            .unwrap(),
        before + 1
    );
    assert_eq!(peer.data_frames_at(32 * 1024, 100), 0);
}
