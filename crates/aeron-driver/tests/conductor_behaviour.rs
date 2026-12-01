//! DriverConductor behaviour: errors, linger, client timeout, active driver detection
//! (Req 7.2, 8.6, 8.7, 9.5, 9.6).

mod common;

use aeron_driver::config::prop;
use aeron_driver::{DriverConductor, DriverStartError, IpcPublicationState};
use aeron_protocol::command::{event, CorrelatedMessage, CounterMessage, ErrorCode};
use common::{Harness, Response, CLIENT_ID};

/// The first error response: (correlation id, error code, message).
fn error_of(responses: &[Response]) -> (i64, i32, String) {
    responses
        .iter()
        .find_map(|r| match r {
            Response::Error {
                correlation_id,
                code,
                message,
            } => Some((*correlation_id, *code, message.clone())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no error in {responses:?}"))
}

/// (correlation id, error code) of the first error response.
fn code_of(responses: &[Response]) -> (i64, i32) {
    let (id, code, _) = error_of(responses);
    (id, code)
}

#[test]
fn invalid_channel_uri_returns_invalid_channel_error() {
    let mut h = Harness::new("err-uri", &[]);
    let (id, responses) = h.add_publication("aeron:tcp?endpoint=x", 1, false);
    let (correlation_id, code, message) = error_of(&responses);
    assert_eq!(
        (correlation_id, code),
        (id, ErrorCode::InvalidChannel.value())
    );
    assert!(message.contains("unknown media"), "{message}");

    let (id, responses) = h.add_subscription("not-a-uri", 1);
    assert_eq!(code_of(&responses), (id, ErrorCode::InvalidChannel.value()));

    let (id, responses) = h.add_publication("aeron-spy:aeron:ipc", 1, false);
    let (correlation_id, code, message) = error_of(&responses);
    assert_eq!(
        (correlation_id, code),
        (id, ErrorCode::InvalidChannel.value())
    );
    assert!(message.contains("spies are invalid"), "{message}");

    let (_, responses) = h.add_publication("aeron:ipc?init-term-id=1|term-id=2", 1, false);
    assert!(error_of(&responses).2.contains("complete set"));

    // Errors are recorded in the error log and counted.
    assert!(
        h.counters()
            .counter_value(aeron_driver::system_counters::ERRORS.id)
            .unwrap()
            >= 4
    );
}

#[test]
fn invalid_term_length_is_rejected() {
    let mut h = Harness::new("err-term", &[]);
    for bad in ["100000", "32k", "2g"] {
        let (id, responses) = h.add_publication(&format!("aeron:ipc?term-length={bad}"), 1, true);
        let (correlation_id, code, message) = error_of(&responses);
        assert_eq!(correlation_id, id);
        assert_eq!(code, ErrorCode::GenericError.value());
        assert!(message.contains("term length"), "{message}");
    }
    assert_eq!(h.conductor.ipc_publication_count(), 0);

    let (_, responses) = h.add_publication("aeron:ipc?term-length=128k", 1, true);
    assert!(
        responses
            .iter()
            .any(|r| matches!(r, Response::PublicationReady { .. })),
        "{responses:?}"
    );
}

#[test]
fn conflicting_parameters_with_existing_publication() {
    let mut h = Harness::new("err-conflict", &[]);
    let (_, responses) = h.add_publication("aeron:ipc?term-length=64k", 5, false);
    assert!(responses
        .iter()
        .any(|r| matches!(r, Response::PublicationReady { .. })));

    let (id, responses) = h.add_publication("aeron:ipc?term-length=128k", 5, false);
    let (correlation_id, code, message) = error_of(&responses);
    assert_eq!(
        (correlation_id, code),
        (id, ErrorCode::GenericError.value())
    );
    assert!(
        message.contains("existing publication has different 'term-length'"),
        "{message}"
    );

    let (_, responses) = h.add_publication("aeron:ipc?mtu=4096", 5, false);
    assert!(error_of(&responses).2.contains("'mtu'"));

    let (_, responses) = h.add_publication("aeron:ipc?session-id=77", 6, true);
    assert!(responses
        .iter()
        .any(|r| matches!(r, Response::PublicationReady { session_id: 77, .. })));
    let (_, responses) = h.add_publication("aeron:ipc?session-id=77", 6, true);
    assert!(error_of(&responses).2.contains("clashing sessionId=77"));
}

#[test]
fn unknown_resources_and_commands() {
    let mut h = Harness::new("err-unknown", &[]);
    let (id, responses) = h.remove(event::REMOVE_PUBLICATION, 999);
    assert_eq!(
        code_of(&responses),
        (id, ErrorCode::UnknownPublication.value())
    );
    let (id, responses) = h.remove(event::REMOVE_SUBSCRIPTION, 999);
    assert_eq!(
        code_of(&responses),
        (id, ErrorCode::UnknownSubscription.value())
    );
    let (id, responses) = h.remove(event::REMOVE_COUNTER, 999);
    assert_eq!(code_of(&responses), (id, ErrorCode::UnknownCounter.value()));

    h.send(
        0x7F,
        &CorrelatedMessage {
            client_id: CLIENT_ID,
            correlation_id: 5,
        },
    );
    assert_eq!(
        code_of(&h.work()),
        (5, ErrorCode::UnknownCommandTypeId.value())
    );

    // A command too short for its type is malformed.
    let correlation_id = h.next_id();
    h.send(
        event::ADD_PUBLICATION,
        &CorrelatedMessage {
            client_id: CLIENT_ID,
            correlation_id,
        },
    );
    assert_eq!(
        code_of(&h.work()),
        (correlation_id, ErrorCode::MalformedCommand.value())
    );
}

#[test]
fn publication_lingers_before_release() {
    let linger_ms = 50;
    let mut h = Harness::new("linger", &[(prop::PUBLICATION_LINGER_TIMEOUT, "50ms")]);
    let (pub_id, responses) = h.add_publication("aeron:ipc", 9, true);
    let Some(Response::PublicationReady { log_file, .. }) = responses
        .iter()
        .find(|r| matches!(r, Response::PublicationReady { .. }))
        .cloned()
    else {
        panic!("{responses:?}")
    };
    let (sub_id, _) = h.add_subscription("aeron:ipc", 9);

    // Removing the only publisher reference: subscriber is caught up (nothing published), so
    // the publication drains immediately and enters linger. The image goes unavailable.
    let (remove_id, responses) = h.remove(event::REMOVE_PUBLICATION, pub_id);
    assert!(responses.contains(&Response::OperationSuccess {
        correlation_id: remove_id
    }));
    let responses = h.advance_ms(2);
    assert!(
        responses.contains(&Response::UnavailableImage {
            correlation_id: pub_id,
            subscription_registration_id: sub_id
        }),
        "{responses:?}"
    );
    assert!(matches!(
        h.conductor.ipc_publication(pub_id).unwrap().state(),
        IpcPublicationState::Linger { .. }
    ));

    // The log buffer is retained during the linger timeout...
    h.advance_ms(linger_ms / 2);
    assert!(h.conductor.ipc_publication(pub_id).is_some());
    assert!(std::path::Path::new(&log_file).exists());

    // ...and released afterwards.
    h.advance_ms(linger_ms);
    assert!(h.conductor.ipc_publication(pub_id).is_none());
    assert!(!std::path::Path::new(&log_file).exists());
}

#[test]
fn client_timeout_releases_resources_and_notifies() {
    let mut h = Harness::new(
        "client-timeout",
        &[
            (prop::CLIENT_LIVENESS_TIMEOUT, "100ms"),
            (prop::PUBLICATION_UNBLOCK_TIMEOUT, "1s"),
            (prop::PUBLICATION_LINGER_TIMEOUT, "10ms"),
        ],
    );
    let (pub_id, _) = h.add_publication("aeron:ipc", 3, false);
    let (_sub_id, _) = h.add_subscription("aeron:ipc", 3);
    let counter_id = h.next_id();
    h.send(
        event::ADD_COUNTER,
        &CounterMessage {
            client_id: CLIENT_ID,
            correlation_id: counter_id,
            type_id: 1001,
            key: &[],
            label: b"app",
        },
    );
    let responses = h.work();
    let Some(Response::CounterReady { counter_id: app_counter, .. }) =
        responses.iter().find(|r| matches!(r, Response::CounterReady { correlation_id, .. } if *correlation_id == counter_id)).cloned()
    else {
        panic!("{responses:?}")
    };
    assert_eq!(h.conductor.client_count(), 1);

    // Keepalives keep the client alive past the timeout.
    for _ in 0..3 {
        h.advance_ms(60);
        h.keepalive();
        h.work();
    }
    assert_eq!(h.conductor.client_count(), 1);

    // Silence: the client times out, the driver notifies and frees everything it owned.
    let responses = h.advance_ms(150);
    assert!(
        responses.contains(&Response::ClientTimeout {
            client_id: CLIENT_ID
        }),
        "{responses:?}"
    );
    assert!(responses.contains(&Response::UnavailableCounter {
        correlation_id: counter_id,
        counter_id: app_counter
    }));
    assert_eq!(h.conductor.client_count(), 0);
    assert_eq!(
        h.counters().counter_state(app_counter).unwrap(),
        aeron_agrona::counters::RECORD_RECLAIMED
    );
    assert_eq!(
        h.counters()
            .counter_value(aeron_driver::system_counters::CLIENT_TIMEOUTS.id)
            .unwrap(),
        1
    );
    assert_eq!(h.conductor.ipc_publication(pub_id).unwrap().ref_count(), 0);
    assert!(h
        .conductor
        .ipc_publication(pub_id)
        .unwrap()
        .subscribers()
        .is_empty());

    // The orphaned publication drains, lingers and is released.
    h.advance_ms(5);
    h.advance_ms(20);
    assert!(h.conductor.ipc_publication(pub_id).is_none());
}

#[test]
fn client_close_is_not_reported_as_timeout() {
    let mut h = Harness::new(
        "client-close",
        &[
            (prop::CLIENT_LIVENESS_TIMEOUT, "100ms"),
            (prop::PUBLICATION_UNBLOCK_TIMEOUT, "1s"),
        ],
    );
    h.add_publication("aeron:ipc", 3, true);
    h.send(
        event::CLIENT_CLOSE,
        &CorrelatedMessage {
            client_id: CLIENT_ID,
            correlation_id: 0,
        },
    );
    let responses = h.advance_ms(2);
    assert!(
        !responses
            .iter()
            .any(|r| matches!(r, Response::ClientTimeout { .. })),
        "{responses:?}"
    );
    assert!(responses.iter().any(|r| matches!(
        r,
        Response::UnavailableCounter {
            correlation_id: CLIENT_ID,
            ..
        }
    )));
    assert_eq!(h.conductor.client_count(), 0);
}

#[test]
fn second_driver_in_same_directory_is_refused() {
    let h = Harness::new("active-driver", &[]);
    let config = common::config("active-driver", &[]);
    assert!(matches!(
        DriverConductor::new(config),
        Err(DriverStartError::ActiveDriver(_))
    ));
    drop(h);
}
