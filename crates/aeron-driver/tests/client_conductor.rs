//! Rust client against the Rust driver conductor (Req 8.2-8.5, 15.5).

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aeron_agrona::{AgentRunner, YieldingIdleStrategy};
use aeron_client::{Aeron, AeronError, Context};
use aeron_driver::DriverConductor;
use aeron_protocol::cnc::{CNC_FILE, CNC_VERSION_FIELD_OFFSET};

fn start_driver(name: &str) -> (AgentRunner, std::path::PathBuf) {
    let config = common::config(name, &[]);
    let dir = config.aeron_dir.clone();
    let conductor = DriverConductor::new(config).unwrap();
    let runner = AgentRunner::start(
        conductor,
        YieldingIdleStrategy,
        Box::new(|e| eprintln!("driver: {e}")),
    )
    .unwrap();
    (runner, dir)
}

fn ctx(dir: &std::path::Path) -> Context {
    let mut ctx = Context::new(dir);
    ctx.driver_timeout = Duration::from_millis(1000);
    ctx.keepalive_interval = Duration::from_millis(20);
    ctx.idle_sleep = Duration::from_millis(1);
    ctx
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn connect_add_resources_and_image_notifications() {
    let (mut driver, dir) = start_driver("client-conductor");
    let available = Arc::new(AtomicUsize::new(0));
    let unavailable = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx(&dir);
    let (a, u) = (available.clone(), unavailable.clone());
    ctx.available_image_handler = Some(Arc::new(move |_| {
        a.fetch_add(1, Ordering::SeqCst);
    }));
    ctx.unavailable_image_handler = Some(Arc::new(move |_| {
        u.fetch_add(1, Ordering::SeqCst);
    }));
    let aeron = Aeron::connect(ctx).unwrap();

    let subscription = aeron.add_subscription("aeron:ipc", 1001).unwrap();
    let publication = aeron.add_exclusive_publication("aeron:ipc", 1001).unwrap();
    assert_eq!(publication.stream_id(), 1001);
    assert_eq!(publication.channel_status_id(), -1);

    wait_for(|| subscription.image_count() == 1);
    assert_eq!(available.load(Ordering::SeqCst), 1);
    let image = subscription
        .image_by_session_id(publication.session_id())
        .unwrap();
    assert_eq!(image.correlation_id(), publication.registration_id());
    wait_for(|| publication.is_connected());

    // Errors from the driver surface as registration errors.
    match aeron.add_publication("aeron:ipc?term-length=1000", 1) {
        Err(AeronError::Registration { message, .. }) => {
            assert!(message.contains("term length"), "{message}")
        }
        other => panic!("{other:?}"),
    }

    // Heartbeat counter is maintained by the client.
    let counters = aeron.counters_reader();
    wait_for(|| {
        counters
            .find_by_type_id_and_registration_id(
                aeron_protocol::counter_types::DRIVER_HEARTBEAT_TYPE_ID,
                aeron.client_id(),
            )
            .is_some()
    });

    // Closing the publication makes the image unavailable.
    drop(publication);
    wait_for(|| unavailable.load(Ordering::SeqCst) == 1);
    assert_eq!(subscription.image_count(), 0);

    let (counter_registration, counter_id) = aeron.add_counter(1001, b"k", "my counter").unwrap();
    assert_eq!(counters.counter_label(counter_id).unwrap(), "my counter");
    aeron.remove_counter(counter_registration).unwrap();

    drop(subscription);
    drop(aeron);
    driver.close();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cnc_version_mismatch_is_reported() {
    let (mut driver, dir) = start_driver("client-cnc-version");
    driver.close();
    // Rewrite the CnC version with an incompatible major version.
    let cnc = aeron_agrona::MappedBuffer::open(dir.join(CNC_FILE)).unwrap();
    cnc.buffer()
        .put_i32_ordered(
            CNC_VERSION_FIELD_OFFSET,
            aeron_protocol::cnc::semantic_version_compose(1, 0, 0),
        )
        .unwrap();
    match Aeron::connect(ctx(&dir)) {
        Err(AeronError::CncVersionMismatch(message)) => {
            assert!(message.contains("file=1.0.0"), "{message}")
        }
        other => panic!("{other:?}"),
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn driver_timeout_closes_client() {
    let (mut driver, dir) = start_driver("client-driver-timeout");
    let errors = Arc::new(Mutex::new(Vec::new()));
    let mut ctx = ctx(&dir);
    ctx.driver_timeout = Duration::from_millis(200);
    let sink = errors.clone();
    ctx.error_handler = Arc::new(move |e| sink.lock().unwrap().push(e.clone()));
    let aeron = Aeron::connect(ctx).unwrap();
    let subscription = aeron.add_subscription("aeron:ipc", 7).unwrap();

    driver.close(); // driver stops heart-beating
    wait_for(|| aeron.is_closed());
    assert!(errors
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, AeronError::DriverTimeout(m) if m.contains("keepalive"))));
    assert!(subscription.is_closed());
    assert!(matches!(
        aeron.add_subscription("aeron:ipc", 7),
        Err(AeronError::DriverTimeout(_))
    ));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn offer_try_claim_and_padding_reach_the_image() {
    use aeron_client::{OfferResult, TryClaim};
    let (mut driver, dir) = start_driver("client-offer");
    let aeron = Aeron::connect(ctx(&dir)).unwrap();
    let subscription = aeron.add_subscription("aeron:ipc", 11).unwrap();
    let mut exclusive = aeron.add_exclusive_publication("aeron:ipc", 11).unwrap();
    let shared = aeron.add_publication("aeron:ipc", 11).unwrap();
    wait_for(|| {
        subscription.image_count() == 2 && exclusive.is_connected() && shared.is_connected()
    });
    wait_for(|| exclusive.position_limit() > 0 && shared.position_limit() > 0);

    assert_eq!(exclusive.offer(b"one").unwrap(), OfferResult::Position(64));
    assert!(matches!(
        exclusive.offer_vectored(&[b"t", b"wo"], None).unwrap(),
        OfferResult::Position(128)
    ));
    match exclusive.try_claim(5).unwrap() {
        TryClaim::Claimed { mut claim, .. } => {
            claim.put_bytes(0, b"three");
            claim.commit();
        }
        other => panic!("{other:?}"),
    }
    assert!(exclusive.append_padding(100).unwrap().is_success());
    assert!(exclusive.offer(b"four").unwrap().is_success());
    assert!(shared.offer(b"shared").unwrap().is_success());

    let mut received = Vec::new();
    for image in subscription.images().iter() {
        image.poll(|b, h| received.push((h.session_id(), b.to_vec())), 10);
    }
    let from = |s: i32| {
        received
            .iter()
            .filter(|(sid, _)| *sid == s)
            .map(|(_, b)| b.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        from(exclusive.session_id()),
        vec![
            b"one".to_vec(),
            b"two".to_vec(),
            b"three".to_vec(),
            b"four".to_vec()
        ]
    );
    assert_eq!(from(shared.session_id()), vec![b"shared".to_vec()]);

    exclusive.close();
    assert_eq!(exclusive.offer(b"x").unwrap(), OfferResult::Closed);
    drop((exclusive, shared, subscription, aeron));
    driver.close();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn subscription_polls_all_images() {
    use aeron_client::ControlledPollAction;
    let (mut driver, dir) = start_driver("client-sub-poll");
    let aeron = Aeron::connect(ctx(&dir)).unwrap();
    let subscription = aeron.add_subscription("aeron:ipc", 12).unwrap();
    let mut a = aeron.add_exclusive_publication("aeron:ipc", 12).unwrap();
    let mut b = aeron.add_exclusive_publication("aeron:ipc", 12).unwrap();
    wait_for(|| {
        subscription.image_count() == 2 && a.position_limit() > 0 && b.position_limit() > 0
    });
    for i in 0..5u8 {
        assert!(a.offer(&[b'a', i]).unwrap().is_success());
        assert!(b.offer(&[b'b', i]).unwrap().is_success());
    }

    // Fragment limit is shared across images.
    let mut got = Vec::new();
    assert_eq!(subscription.poll(|m, _| got.push(m.to_vec()), 3), 3);
    // Controlled poll: abort at the first message from `b` that is still unread.
    let n = subscription.controlled_poll(
        |m, _| {
            if m[0] == b'b' {
                ControlledPollAction::Abort
            } else {
                got.push(m.to_vec());
                ControlledPollAction::Continue
            }
        },
        100,
    );
    assert!(n <= 5);
    while subscription.poll(|m, _| got.push(m.to_vec()), 100) > 0 {}
    let mut sorted = got.clone();
    sorted.sort();
    let mut expected: Vec<Vec<u8>> = (0..5u8)
        .flat_map(|i| [vec![b'a', i], vec![b'b', i]])
        .collect();
    expected.sort();
    assert_eq!(sorted, expected);
    // Per-publisher order is preserved.
    let order = |p: u8| {
        got.iter()
            .filter(|m| m[0] == p)
            .map(|m| m[1])
            .collect::<Vec<_>>()
    };
    assert_eq!(order(b'a'), (0..5).collect::<Vec<_>>());
    assert_eq!(order(b'b'), (0..5).collect::<Vec<_>>());

    // Block poll consumes whole frames.
    assert!(a.offer(b"blk").unwrap().is_success());
    let mut blocks = 0;
    assert_eq!(
        subscription.block_poll(|blk, _, _| blocks += blk.len(), 4096),
        64
    );
    assert_eq!(blocks, 64);
    drop((a, b, subscription, aeron));
    driver.close();
    let _ = std::fs::remove_dir_all(dir);
}
