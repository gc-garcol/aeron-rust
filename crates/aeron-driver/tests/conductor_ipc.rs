//! End-to-end IPC flow through the conductor (Req 9.3, 9.4, 11.1, 11.2).

mod common;

use aeron_agrona::AtomicCounter;
use aeron_client::{AppendOutcome, ExclusiveTermAppender, Image};
use aeron_protocol::command::event;
use aeron_protocol::logbuffer::LogBuffers;
use common::{Harness, Response, CLIENT_ID};

#[test]
fn ipc_publication_and_subscription_exchange_data() {
    let mut h = Harness::new("ipc-flow", &[]);

    let (pub_id, responses) = h.add_publication("aeron:ipc", 1001, true);
    // First command from the client also registers its heartbeat counter.
    assert!(matches!(
        responses[0],
        Response::CounterReady {
            correlation_id: CLIENT_ID,
            ..
        }
    ));
    let Response::PublicationReady {
        correlation_id,
        registration_id,
        session_id,
        limit_counter_id,
        ref log_file,
        exclusive,
    } = responses[1]
    else {
        panic!("{responses:?}")
    };
    assert_eq!(
        (correlation_id, registration_id, exclusive),
        (pub_id, pub_id, true)
    );
    assert!(
        log_file.ends_with(&format!("publications/{pub_id}.logbuffer")),
        "{log_file}"
    );
    let log_file = log_file.clone();

    // No subscriber yet: publisher limit stays at the start position (not connected).
    let counters = h.counters();
    assert_eq!(counters.counter_value(limit_counter_id).unwrap(), 0);

    let (sub_id, responses) = h.add_subscription("aeron:ipc", 1001);
    assert_eq!(
        responses[0],
        Response::SubscriptionReady {
            correlation_id: sub_id
        }
    );
    let Response::AvailableImage {
        correlation_id,
        session_id: image_session,
        subscription_registration_id,
        position_counter_id,
        log_file: ref image_log,
        ref source,
    } = responses[1]
    else {
        panic!("{responses:?}")
    };
    assert_eq!(
        (correlation_id, image_session, subscription_registration_id),
        (pub_id, session_id, sub_id)
    );
    assert_eq!(image_log, &log_file);
    assert_eq!(source, "aeron:ipc");

    // With a subscriber at 0 the limit becomes 0 + term window (term length for IPC).
    h.work();
    assert_eq!(counters.counter_value(limit_counter_id).unwrap(), 64 * 1024);
    assert_eq!(
        counters.counter_label(position_counter_id).unwrap(),
        format!("sub-pos: {sub_id} {session_id} 1001 aeron:ipc @0")
    );

    // Publish through the log as a client would, then consume via the image.
    let logs = LogBuffers::open(&log_file).unwrap();
    let log = logs.view();
    assert!(log.metadata().is_connected());
    let mut appender = ExclusiveTermAppender::new(log);
    assert!(matches!(
        appender.append(&[b"hello ipc"], None).unwrap(),
        AppendOutcome::Position(64)
    ));

    let position = AtomicCounter::new(counters.values_buffer(), position_counter_id).unwrap();
    let image = Image::new(log, position, session_id, pub_id, sub_id, "aeron:ipc");
    let mut received = Vec::new();
    assert_eq!(image.poll(|b, _| received.push(b.to_vec()), 10), 1);
    assert_eq!(received, vec![b"hello ipc".to_vec()]);

    // The limit only moves once the subscriber advances past the trip gain (window / 8),
    // as upstream does to avoid updating the counter on every message.
    h.work();
    assert_eq!(counters.counter_value(limit_counter_id).unwrap(), 64 * 1024);
    let chunk = vec![1u8; 1000];
    for _ in 0..9 {
        assert!(matches!(
            appender.append(&[&chunk], None).unwrap(),
            AppendOutcome::Position(_)
        ));
    }
    while image.poll(|_, _| {}, 10) > 0 {}
    h.work();
    assert_eq!(
        counters.counter_value(limit_counter_id).unwrap(),
        image.position() + 64 * 1024
    );

    // Shared publications are reused for the same stream, exclusive ones are not.
    let (shared_a, responses_a) = h.add_publication("aeron:ipc", 7, false);
    let (_, responses_b) = h.add_publication("aeron:ipc", 7, false);
    let reg = |r: &[Response]| match r[0] {
        Response::PublicationReady {
            registration_id, ..
        } => registration_id,
        _ => panic!("{r:?}"),
    };
    assert_eq!(reg(&responses_a), shared_a);
    assert_eq!(reg(&responses_b), shared_a);
    assert_eq!(
        h.conductor.ipc_publication(shared_a).unwrap().ref_count(),
        2
    );

    // Remove the subscription.
    let (remove_id, responses) = h.remove(event::REMOVE_SUBSCRIPTION, sub_id);
    assert_eq!(
        responses,
        vec![Response::OperationSuccess {
            correlation_id: remove_id
        }]
    );
    assert_eq!(
        h.conductor
            .ipc_publication(pub_id)
            .unwrap()
            .subscribers()
            .len(),
        0
    );
}
