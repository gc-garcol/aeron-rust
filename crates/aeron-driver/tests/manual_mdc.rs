//! Manual multi-destination-cast: add/remove destination commands (Req 10.5).

mod common;

use std::net::UdpSocket;
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, ManyToOneRingBuffer, RingBuffer, YieldingIdleStrategy};
use aeron_client::{Aeron, Context, Subscription};
use aeron_driver::config::prop;
use aeron_driver::DriverConductor;
use aeron_protocol::cnc::{CncFile, CNC_FILE};
use aeron_protocol::command::{event, ControlMessage, DestinationMessage};

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn drain(sub: &Subscription) -> Vec<u8> {
    let mut got = Vec::new();
    sub.poll(|b, _| got.push(b[0]), 100);
    got
}

#[test]
fn manual_control_mode_sends_only_to_added_destinations() {
    let config = common::config("manual-mdc", &[(prop::IMAGE_LIVENESS_TIMEOUT, "500ms")]);
    let dir = config.aeron_dir.clone();
    let mut runner = AgentRunner::start(
        DriverConductor::new(config).unwrap(),
        YieldingIdleStrategy,
        Box::new(|e| eprintln!("driver: {e}")),
    )
    .unwrap();
    let mut ctx = Context::new(&dir);
    ctx.idle_sleep = Duration::from_millis(1);
    let aeron = Aeron::connect(ctx).unwrap();
    let cnc = CncFile::open(dir.join(CNC_FILE)).unwrap();
    let to_driver = ManyToOneRingBuffer::new(cnc.view().to_driver_buffer().unwrap()).unwrap();

    let endpoints = [
        format!("aeron:udp?endpoint=127.0.0.1:{}", free_port()),
        format!("aeron:udp?endpoint=127.0.0.1:{}", free_port()),
    ];
    let subs: Vec<Subscription> = endpoints
        .iter()
        .map(|e| aeron.add_subscription(e, 7).unwrap())
        .collect();
    let mut publication = aeron
        .add_exclusive_publication("aeron:udp?control-mode=manual|term-length=64k", 7)
        .unwrap();
    let publication_registration_id = publication.registration_id();
    let command = |msg_type_id: i32, channel: &str| {
        let msg = DestinationMessage {
            client_id: aeron.client_id(),
            correlation_id: aeron.next_correlation_id(),
            registration_correlation_id: publication_registration_id,
            channel,
        };
        assert!(to_driver.write(msg_type_id, &msg.to_vec()).unwrap());
    };

    // No destinations: nothing is sent and nobody connects.
    std::thread::sleep(Duration::from_millis(200));
    assert!(subs.iter().all(|s| s.image_count() == 0));

    command(event::ADD_DESTINATION, &endpoints[0]);
    wait_for(|| subs[0].image_count() == 1 && publication.is_connected());
    let mut offer = |v: u8| {
        while !publication.offer(&[v; 16]).unwrap().is_success() {
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    offer(1);
    let mut got0 = Vec::new();
    eprintln!(subs[0].image_count(), subs[1].image_count());
    wait_for(|| {
        got0.extend(drain(&subs[0]));
        got0 == [1]
    });
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(subs[1].image_count(), 0);

    // A second destination joins; then the first is removed and its image times out.
    command(event::ADD_DESTINATION, &endpoints[1]);
    eprintln!(subs[0].image_count(), subs[1].image_count());
    wait_for(|| subs[1].image_count() == 1);
    command(event::REMOVE_DESTINATION, &endpoints[0]);
    eprintln!(subs[0].image_count(), subs[1].image_count());
    wait_for(|| subs[0].image_count() == 0);
    offer(2);
    let mut got1 = Vec::new();
    eprintln!(subs[0].image_count(), subs[1].image_count());
    wait_for(|| {
        got1.extend(drain(&subs[1]));
        got1.contains(&2)
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(drain(&subs[0]).is_empty());

    drop((subs, publication, aeron));
    runner.close();
    let _ = std::fs::remove_dir_all(dir);
}
