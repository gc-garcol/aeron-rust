//! Network publication and sender against a raw UDP peer acting as receiver
//! (Req 10.1, 10.4, 13.5).

mod common;

use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, OfferResult};
use aeron_driver::wire;
use aeron_driver::DriverConductor;
use aeron_protocol::frame::{rttm, Frame, FrameCodec};

struct Driver {
    runner: AgentRunner,
    dir: std::path::PathBuf,
}

impl Driver {
    fn start(name: &str) -> Self {
        let config = common::config(name, &[]);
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
        ctx.driver_timeout = Duration::from_millis(2000);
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

/// A raw UDP socket playing the receiver.
struct Peer {
    socket: UdpSocket,
}

impl Peer {
    fn bind() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        Self { socket }
    }

    fn addr(&self) -> SocketAddr {
        self.socket.local_addr().unwrap()
    }

    /// Receives the next frame (and the datagram source) within `timeout`.
    fn recv(&self, timeout: Duration) -> Option<(Frame, SocketAddr, Instant)> {
        let deadline = Instant::now() + timeout;
        let mut buf = [0u8; 65536];
        while Instant::now() < deadline {
            if let Ok((n, from)) = self.socket.recv_from(&mut buf) {
                return Some((
                    FrameCodec::decode(&buf[..n]).unwrap().0,
                    from,
                    Instant::now(),
                ));
            }
        }
        None
    }

    /// Receives frames until `pred` matches one.
    fn recv_until(&self, mut pred: impl FnMut(&Frame) -> bool) -> (Frame, SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "expected frame not received");
            if let Some((f, from, _)) = self.recv(Duration::from_millis(100)) {
                if pred(&f) {
                    return (f, from);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_sm(
        &self,
        to: SocketAddr,
        flags: u8,
        session_id: i32,
        stream_id: i32,
        term_id: i32,
        term_offset: i32,
        window: i32,
        receiver_id: i64,
    ) {
        let mut b = [0u8; wire::SM_WITH_GROUP_TAG_LENGTH];
        let n = wire::write_status_message(
            &mut b,
            flags,
            session_id,
            stream_id,
            term_id,
            term_offset,
            window,
            receiver_id,
            None,
        );
        self.socket.send_to(&b[..n], to).unwrap();
    }
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn unicast_setup_data_heartbeat_rttm_and_flow_control() {
    let driver = Driver::start("sender-unicast");
    let aeron = driver.connect();
    let peer = Peer::bind();
    let channel = format!("aeron:udp?endpoint={}|term-length=64k", peer.addr());
    let mut publication = aeron.add_exclusive_publication(&channel, 10).unwrap();
    assert_ne!(publication.channel_status_id(), -1);
    assert!(!publication.is_connected());

    // SETUP is repeated (every 100 ms) until a status message arrives (Req 10.1).
    let (first, src, t1) = loop {
        let (f, src, t) = peer.recv(Duration::from_secs(2)).expect("setup");
        if matches!(f, Frame::Setup(_)) {
            break (f, src, t);
        }
    };
    let Frame::Setup(setup) = first else {
        unreachable!()
    };
    assert_eq!(setup.session_id, publication.session_id());
    assert_eq!(setup.stream_id, 10);
    assert_eq!(setup.term_length, 64 * 1024);
    assert_eq!(setup.mtu, 1408);
    let (second, _, t2) = peer.recv(Duration::from_secs(2)).expect("second setup");
    assert!(matches!(second, Frame::Setup(_)));
    assert!(t2 - t1 >= Duration::from_millis(50), "{:?}", t2 - t1);

    // Status message with a 4 KiB window connects the publication.
    let (sid, term_id) = (setup.session_id, setup.active_term_id);
    peer.send_sm(src, 0, sid, 10, term_id, 0, 4096, 1);
    wait_for(|| publication.is_connected() && publication.position_limit() > 0);

    // Data within the window is sent.
    assert!(publication.offer(b"hello").unwrap().is_success());
    let (data, _) =
        peer.recv_until(|f| matches!(f, Frame::Data { payload, .. } if !payload.is_empty()));
    let Frame::Data { header, payload } = data else {
        unreachable!()
    };
    assert_eq!(payload, b"hello");
    assert_eq!((header.term_offset, header.term_id), (0, term_id));

    // Idle publication heart-beats at the sender position.
    let (hb, _) =
        peer.recv_until(|f| matches!(f, Frame::Data { payload, .. } if payload.is_empty()));
    let Frame::Data { header, .. } = hb else {
        unreachable!()
    };
    assert_eq!(header.term_offset, 64);

    // RTT measurement requests are answered with the echo timestamp (Req 13.5).
    let mut r = [0u8; rttm::HEADER_LENGTH];
    wire::write_rttm(&mut r, rttm::REPLY_FLAG, sid, 10, 123_456, 0, 1);
    peer.socket.send_to(&r, src).unwrap();
    let (reply, _) = peer.recv_until(|f| matches!(f, Frame::Rttm(_)));
    let Frame::Rttm(reply) = reply else {
        unreachable!()
    };
    assert_eq!(reply.echo_timestamp, 123_456);
    assert_eq!(reply.flags & rttm::REPLY_FLAG, 0);

    // Only the flow control window (4 KiB past the consumption position) is sent.
    let message = [3u8; 992]; // 1024-byte frames
    let mut offered = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while offered < 16 {
        assert!(Instant::now() < deadline);
        match publication.offer(&message).unwrap() {
            OfferResult::Position(_) => offered += 1,
            OfferResult::BackPressured | OfferResult::AdminAction => {
                std::thread::sleep(Duration::from_millis(1))
            }
            other => panic!("{other:?}"),
        }
    }
    let mut highest = 0;
    let quiet = Instant::now() + Duration::from_millis(300);
    while Instant::now() < quiet {
        if let Some((Frame::Data { header, payload }, _, _)) = peer.recv(Duration::from_millis(50))
        {
            if !payload.is_empty() {
                highest = highest.max(header.term_offset + header.frame_length);
            }
        }
    }
    assert!(highest <= 4096, "sent past the window: {highest}");
    assert!(highest > 2048, "{highest}");

    // Advancing the consumption position releases the rest; a NAK is served by resending.
    peer.send_sm(src, 0, sid, 10, term_id, 64 + 16 * 1024, 4096, 1);
    let (_, _) = peer.recv_until(|f| {
        matches!(f, Frame::Data { header, .. } if header.term_offset + header.frame_length == 64 + 16 * 1024)
    });
    let mut nak = [0u8; aeron_protocol::frame::nak::HEADER_LENGTH];
    wire::write_nak(&mut nak, sid, 10, term_id, 0, 64);
    peer.socket.send_to(&nak, src).unwrap();
    let (resent, _) = peer.recv_until(
        |f| matches!(f, Frame::Data { header, payload } if header.term_offset == 0 && !payload.is_empty()),
    );
    assert!(matches!(resent, Frame::Data { payload, .. } if payload == b"hello"));
}

#[test]
fn dynamic_mdc_sends_to_receivers_registered_by_status_messages() {
    let driver = Driver::start("sender-mdc");
    let aeron = driver.connect();
    let control_port = UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let control: SocketAddr = format!("127.0.0.1:{control_port}").parse().unwrap();
    let channel = format!("aeron:udp?control={control}|control-mode=dynamic|term-length=64k");
    let mut publication = aeron.add_exclusive_publication(&channel, 11).unwrap();
    let sid = publication.session_id();
    let peers = [Peer::bind(), Peer::bind()];

    // Each receiver elicits a SETUP with an SM carrying the setup flag (Req 10.4).
    let mut term_id = 0;
    for (i, peer) in peers.iter().enumerate() {
        let elicit = aeron_protocol::frame::status_message::SEND_SETUP_FLAG;
        peer.send_sm(control, elicit, sid, 11, 0, 0, 0, i as i64 + 1);
        let (setup, _) = peer.recv_until(|f| matches!(f, Frame::Setup(_)));
        let Frame::Setup(setup) = setup else {
            unreachable!()
        };
        term_id = setup.active_term_id;
    }
    for (i, peer) in peers.iter().enumerate() {
        peer.send_sm(control, 0, sid, 11, term_id, 0, 8192, i as i64 + 1);
    }
    wait_for(|| publication.is_connected() && publication.position_limit() > 0);
    assert!(publication.offer(b"to-all").unwrap().is_success());
    for peer in &peers {
        let (data, from) =
            peer.recv_until(|f| matches!(f, Frame::Data { payload, .. } if !payload.is_empty()));
        assert!(matches!(data, Frame::Data { payload, .. } if payload == b"to-all"));
        assert_eq!(from, control);
    }
}

#[test]
fn min_flow_control_waits_for_group_min_size() {
    let driver = Driver::start("sender-min-fc");
    let aeron = driver.connect();
    let control_port = UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let control: SocketAddr = format!("127.0.0.1:{control_port}").parse().unwrap();
    let channel =
        format!("aeron:udp?control={control}|control-mode=dynamic|term-length=64k|fc=min,g:/2");
    let mut publication = aeron.add_exclusive_publication(&channel, 12).unwrap();
    let sid = publication.session_id();
    let peers = [Peer::bind(), Peer::bind()];
    let elicit = aeron_protocol::frame::status_message::SEND_SETUP_FLAG;
    peers[0].send_sm(control, elicit, sid, 12, 0, 0, 0, 1);
    let (setup, _) = peers[0].recv_until(|f| matches!(f, Frame::Setup(_)));
    let Frame::Setup(setup) = setup else {
        unreachable!()
    };
    let term_id = setup.active_term_id;

    // One receiver of a group of two: not connected (Req 12.3).
    peers[0].send_sm(control, 0, sid, 12, term_id, 0, 8192, 1);
    std::thread::sleep(Duration::from_millis(200));
    assert!(!publication.is_connected());

    // The second receiver completes the group; the limit follows the slowest receiver.
    peers[1].send_sm(control, elicit, sid, 12, 0, 0, 0, 2);
    peers[1].send_sm(control, 0, sid, 12, term_id, 0, 1024, 2);
    peers[0].send_sm(control, 0, sid, 12, term_id, 0, 8192, 1);
    wait_for(|| publication.is_connected() && publication.position_limit() > 0);
    for _ in 0..4 {
        while !publication.offer(&[1u8; 480]).unwrap().is_success() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let mut highest = 0;
    let quiet = Instant::now() + Duration::from_millis(300);
    while Instant::now() < quiet {
        if let Some((Frame::Data { header, payload }, _, _)) =
            peers[0].recv(Duration::from_millis(50))
        {
            if !payload.is_empty() {
                highest = highest.max(header.term_offset + header.frame_length);
            }
        }
    }
    assert!(highest > 0 && highest <= 1024, "{highest}");
}
