//! Authenticated driver termination (Req 9.7).

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use aeron_agrona::{Agent, AgentError};
use aeron_driver::config::prop;
use aeron_driver::TokenTerminationValidator;
use aeron_protocol::command::{event, TerminateDriverMessage};
use common::{Harness, CLIENT_ID};

fn terminate(h: &mut Harness, token: &[u8]) {
    let correlation_id = h.next_id();
    h.send(
        event::TERMINATE_DRIVER,
        &TerminateDriverMessage {
            client_id: CLIENT_ID,
            correlation_id,
            token,
        },
    );
    h.work();
}

#[test]
fn default_validator_denies_termination() {
    let mut h = Harness::new("term-deny", &[]);
    terminate(&mut h, b"anything");
    assert!(!h.conductor.is_termination_requested());
    assert!(h.conductor.do_work().is_ok());
}

#[test]
fn allow_validator_from_config_terminates() {
    let mut h = Harness::new(
        "term-allow",
        &[(
            prop::TERMINATION_VALIDATOR,
            "io.aeron.driver.DefaultAllowTerminationValidator",
        )],
    );
    terminate(&mut h, b"");
    assert!(h.conductor.is_termination_requested());
    assert!(matches!(h.conductor.do_work(), Err(AgentError::Terminated)));
}

#[test]
fn token_validator_and_hook() {
    let mut h = Harness::new("term-token", &[]);
    h.conductor
        .set_termination_validator(TokenTerminationValidator::new(b"s3cret".to_vec()));
    let hook_ran = Arc::new(AtomicBool::new(false));
    let flag = hook_ran.clone();
    h.conductor
        .set_termination_hook(Box::new(move || flag.store(true, Ordering::SeqCst)));

    terminate(&mut h, b"wrong");
    assert!(!h.conductor.is_termination_requested());
    assert!(!hook_ran.load(Ordering::SeqCst));

    terminate(&mut h, b"s3cret");
    assert!(h.conductor.is_termination_requested());
    assert!(hook_ran.load(Ordering::SeqCst));
}
