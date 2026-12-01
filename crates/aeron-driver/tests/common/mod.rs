//! Test harness: a conductor with controllable clocks plus a fake client talking to it through
//! the CnC file exactly like a real client would.
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::Arc;

use aeron_agrona::{
    BroadcastReceiver, CachedClock, CopyBroadcastReceiver, ManyToOneRingBuffer, RingBuffer,
};
use aeron_driver::config::prop;
use aeron_driver::{DriverConductor, DriverConfig, Properties};
use aeron_protocol::command::*;

pub const CLIENT_ID: i64 = 42;

/// Builds a small-footprint configuration rooted in a unique temp dir.
pub fn config(name: &str, extra: &[(&str, &str)]) -> DriverConfig {
    let dir = std::env::temp_dir().join(format!("aeron-rust-{name}-{}", std::process::id()));
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().unwrap())
        .set(prop::CONDUCTOR_BUFFER_LENGTH, "66304") // 64 KiB + ring trailer
        .set(prop::TO_CLIENTS_BUFFER_LENGTH, "65664") // 64 KiB + broadcast trailer
        .set(prop::COUNTERS_VALUES_BUFFER_LENGTH, "64k")
        .set(prop::ERROR_BUFFER_LENGTH, "64k")
        .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
        .set(prop::TIMER_INTERVAL, "1ms");
    for (k, v) in extra {
        props.set(*k, *v);
    }
    DriverConfig::from_properties(&props).unwrap()
}

/// A decoded response broadcast by the driver.
#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    Error {
        correlation_id: i64,
        code: i32,
        message: String,
    },
    PublicationReady {
        correlation_id: i64,
        registration_id: i64,
        session_id: i32,
        limit_counter_id: i32,
        log_file: String,
        exclusive: bool,
    },
    SubscriptionReady {
        correlation_id: i64,
    },
    AvailableImage {
        correlation_id: i64,
        session_id: i32,
        subscription_registration_id: i64,
        position_counter_id: i32,
        log_file: String,
        source: String,
    },
    UnavailableImage {
        correlation_id: i64,
        subscription_registration_id: i64,
    },
    OperationSuccess {
        correlation_id: i64,
    },
    CounterReady {
        correlation_id: i64,
        counter_id: i32,
    },
    UnavailableCounter {
        correlation_id: i64,
        counter_id: i32,
    },
    ClientTimeout {
        client_id: i64,
    },
    Other(i32),
}

fn decode(msg_type_id: i32, m: &[u8]) -> Response {
    match msg_type_id {
        event::ON_ERROR => {
            let r = ErrorResponse::decode(m).unwrap();
            Response::Error {
                correlation_id: r.offending_command_correlation_id,
                code: r.error_code,
                message: r.error_message.to_string(),
            }
        }
        event::ON_PUBLICATION_READY | event::ON_EXCLUSIVE_PUBLICATION_READY => {
            let r = PublicationBuffersReady::decode(m).unwrap();
            Response::PublicationReady {
                correlation_id: r.correlation_id,
                registration_id: r.registration_id,
                session_id: r.session_id,
                limit_counter_id: r.publication_limit_counter_id,
                log_file: r.log_file_name.to_string(),
                exclusive: msg_type_id == event::ON_EXCLUSIVE_PUBLICATION_READY,
            }
        }
        event::ON_SUBSCRIPTION_READY => Response::SubscriptionReady {
            correlation_id: SubscriptionReady::decode(m).unwrap().correlation_id,
        },
        event::ON_AVAILABLE_IMAGE => {
            let r = ImageBuffersReady::decode(m).unwrap();
            Response::AvailableImage {
                correlation_id: r.correlation_id,
                session_id: r.session_id,
                subscription_registration_id: r.subscription_registration_id,
                position_counter_id: r.subscriber_position_id,
                log_file: r.log_file_name.to_string(),
                source: r.source_identity.to_string(),
            }
        }
        event::ON_UNAVAILABLE_IMAGE => {
            let r = ImageMessage::decode(m).unwrap();
            Response::UnavailableImage {
                correlation_id: r.correlation_id,
                subscription_registration_id: r.subscription_registration_id,
            }
        }
        event::ON_OPERATION_SUCCESS => Response::OperationSuccess {
            correlation_id: OperationSucceeded::decode(m).unwrap().correlation_id,
        },
        event::ON_COUNTER_READY | event::ON_UNAVAILABLE_COUNTER => {
            let r = CounterUpdate::decode(m).unwrap();
            if msg_type_id == event::ON_COUNTER_READY {
                Response::CounterReady {
                    correlation_id: r.correlation_id,
                    counter_id: r.counter_id,
                }
            } else {
                Response::UnavailableCounter {
                    correlation_id: r.correlation_id,
                    counter_id: r.counter_id,
                }
            }
        }
        event::ON_CLIENT_TIMEOUT => Response::ClientTimeout {
            client_id: ClientTimeout::decode(m).unwrap().client_id,
        },
        other => Response::Other(other),
    }
}

/// Driver under test plus a client-side view of its CnC regions.
pub struct Harness {
    pub clock: Arc<CachedClock>,
    pub epoch: Arc<CachedClock>,
    pub conductor: DriverConductor,
    to_driver: ManyToOneRingBuffer<'static>,
    receiver: CopyBroadcastReceiver<'static>,
    next_correlation_id: i64,
    pub dir: PathBuf,
}

impl Harness {
    pub fn new(name: &str, extra: &[(&str, &str)]) -> Self {
        let config = config(name, extra);
        let dir = config.aeron_dir.clone();
        let clock = Arc::new(CachedClock::new());
        let epoch = Arc::new(CachedClock::new());
        clock.update(1_000_000_000);
        // Start at wall-clock time so heartbeats look current to real-time liveness checks.
        epoch.update(aeron_agrona::EpochClock::time(
            &aeron_agrona::SystemEpochClock,
        ));
        let conductor = DriverConductor::with_clocks(config, clock.clone(), epoch.clone()).unwrap();
        let view = conductor.cnc().view();
        let to_driver = ManyToOneRingBuffer::new(view.to_driver_buffer().unwrap()).unwrap();
        let receiver = CopyBroadcastReceiver::new(
            BroadcastReceiver::new(view.to_clients_buffer().unwrap()).unwrap(),
        );
        Self {
            clock,
            epoch,
            conductor,
            to_driver,
            receiver,
            next_correlation_id: 100,
            dir,
        }
    }

    pub fn next_id(&mut self) -> i64 {
        self.next_correlation_id += 1;
        self.next_correlation_id
    }

    pub fn send<'m, M: ControlMessage<'m>>(&self, msg_type_id: i32, msg: &M) {
        assert!(self.to_driver.write(msg_type_id, &msg.to_vec()).unwrap());
    }

    /// Runs a duty cycle and returns all responses broadcast so far.
    pub fn work(&mut self) -> Vec<Response> {
        let now = self.clock.get();
        self.conductor.do_work_at(now);
        self.responses()
    }

    pub fn responses(&mut self) -> Vec<Response> {
        let mut out = Vec::new();
        while self
            .receiver
            .receive(|t, m| out.push(decode(t, m)))
            .unwrap()
            > 0
        {}
        out
    }

    /// Advances both clocks by `ms` and runs a duty cycle.
    pub fn advance_ms(&mut self, ms: i64) -> Vec<Response> {
        self.clock.advance(ms * 1_000_000);
        self.epoch.advance(ms);
        self.work()
    }

    pub fn add_publication(
        &mut self,
        channel: &str,
        stream_id: i32,
        exclusive: bool,
    ) -> (i64, Vec<Response>) {
        let correlation_id = self.next_id();
        self.send(
            if exclusive {
                event::ADD_EXCLUSIVE_PUBLICATION
            } else {
                event::ADD_PUBLICATION
            },
            &PublicationMessage {
                client_id: CLIENT_ID,
                correlation_id,
                stream_id,
                channel,
            },
        );
        (correlation_id, self.work())
    }

    pub fn add_subscription(&mut self, channel: &str, stream_id: i32) -> (i64, Vec<Response>) {
        let correlation_id = self.next_id();
        self.send(
            event::ADD_SUBSCRIPTION,
            &SubscriptionMessage {
                client_id: CLIENT_ID,
                correlation_id,
                registration_correlation_id: -1,
                stream_id,
                channel,
            },
        );
        (correlation_id, self.work())
    }

    pub fn remove(&mut self, msg_type_id: i32, registration_id: i64) -> (i64, Vec<Response>) {
        let correlation_id = self.next_id();
        self.send(
            msg_type_id,
            &RemoveMessage {
                client_id: CLIENT_ID,
                correlation_id,
                registration_id,
                flags: None,
            },
        );
        (correlation_id, self.work())
    }

    pub fn keepalive(&mut self) {
        self.send(
            event::CLIENT_KEEPALIVE,
            &CorrelatedMessage {
                client_id: CLIENT_ID,
                correlation_id: 0,
            },
        );
    }

    pub fn counters(&self) -> aeron_agrona::CountersReader<'static> {
        *self.conductor.cnc().counters_ref().reader()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
