//! [`Aeron`]: the client entry point (`io.aeron.Aeron`), Req 8.2-8.5.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use aeron_agrona::{
    Agent, AgentError, AgentResult, AgentRunner, AtomicCounter, CountersReader,
    SleepingIdleStrategy,
};
use aeron_protocol::command::*;

use crate::conductor::{ClientConductor, CommandResponse};
use crate::context::Context;
use crate::error::{AeronError, AeronResult};
use crate::publication::{ExclusivePublication, Publication, PublicationInner};
use crate::subscription::{ImageHandler, SubscriptionState};
use crate::Subscription;

/// Conductor shared by the client facade, its agent thread and resource handles.
pub(crate) type SharedConductor = Arc<Mutex<ClientConductor>>;

pub(crate) fn lock(conductor: &SharedConductor) -> MutexGuard<'_, ClientConductor> {
    conductor.lock().unwrap_or_else(|e| e.into_inner())
}

/// Agent running the conductor duty cycle on the client conductor thread.
struct ConductorAgent {
    conductor: SharedConductor,
}

impl Agent for ConductorAgent {
    fn do_work(&mut self) -> AgentResult<i32> {
        let mut conductor = lock(&self.conductor);
        if conductor.is_closed() {
            return Err(AgentError::Terminated);
        }
        Ok(conductor.do_work() as i32)
    }

    fn role_name(&self) -> &str {
        "aeron-client-conductor"
    }
}

/// A connected Aeron client.
pub struct Aeron {
    conductor: SharedConductor,
    runner: Option<AgentRunner>,
    client_id: i64,
}

impl std::fmt::Debug for Aeron {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Aeron")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl Aeron {
    /// Connects to the media driver described by `ctx`: maps the CnC file, validates its
    /// version (Req 8.4) and starts the conductor thread unless the invoker is requested.
    pub fn connect(ctx: Context) -> AeronResult<Self> {
        let use_invoker = ctx.use_conductor_agent_invoker;
        let idle_sleep = ctx.idle_sleep;
        let error_handler = ctx.error_handler.clone();
        let conductor = ClientConductor::connect(ctx)?;
        let client_id = conductor.client_id();
        let conductor = Arc::new(Mutex::new(conductor));
        let runner = if use_invoker {
            None
        } else {
            Some(
                AgentRunner::start(
                    ConductorAgent {
                        conductor: Arc::clone(&conductor),
                    },
                    SleepingIdleStrategy::new(idle_sleep.min(Duration::from_millis(1))),
                    Box::new(move |e| error_handler(&AeronError::Conductor(e.to_string()))),
                )
                .map_err(|e| AeronError::Conductor(e.to_string()))?,
            )
        };
        Ok(Self {
            conductor,
            runner,
            client_id,
        })
    }

    /// Client id assigned at connect.
    pub fn client_id(&self) -> i64 {
        self.client_id
    }

    /// Next unique correlation id.
    pub fn next_correlation_id(&self) -> i64 {
        lock(&self.conductor).next_correlation_id()
    }

    /// Counters reader over the driver's CnC counters.
    pub fn counters_reader(&self) -> CountersReader<'static> {
        lock(&self.conductor).counters()
    }

    /// `true` once closed, or after the driver timed out or the client was timed out.
    pub fn is_closed(&self) -> bool {
        lock(&self.conductor).is_closed()
    }

    /// Runs one conductor duty cycle inline (invoker mode).
    pub fn conductor_invoke(&self) -> usize {
        lock(&self.conductor).do_work()
    }

    /// Sends `msg` and waits (servicing the conductor) for the driver's response.
    fn await_response<'m, M: ControlMessage<'m>>(
        conductor: &mut ClientConductor,
        correlation_id: i64,
        msg_type_id: i32,
        msg: &M,
    ) -> AeronResult<CommandResponse> {
        conductor.expect_response(correlation_id);
        if let Err(e) = conductor.send(msg_type_id, msg) {
            conductor.abandon_response(correlation_id);
            return Err(e);
        }
        let deadline = Instant::now() + conductor.context().driver_timeout;
        let driver_invoker = conductor.context().driver_agent_invoker.clone();
        loop {
            if let Some(invoke_driver) = &driver_invoker {
                invoke_driver();
            }
            conductor.do_work();
            if let Some(response) = conductor.take_response(correlation_id) {
                return match response {
                    CommandResponse::Error { code, message } => {
                        Err(AeronError::Registration { code, message })
                    }
                    other => Ok(other),
                };
            }
            if conductor.is_closed() {
                conductor.abandon_response(correlation_id);
                return Err(conductor.closed_error());
            }
            if Instant::now() > deadline {
                conductor.abandon_response(correlation_id);
                return Err(AeronError::DriverTimeout(format!(
                    "no response from MediaDriver within {:?}: correlationId={correlation_id}",
                    conductor.context().driver_timeout
                )));
            }
            if driver_invoker.is_none() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    fn add_publication_inner(
        &self,
        channel: &str,
        stream_id: i32,
        exclusive: bool,
    ) -> AeronResult<PublicationInner> {
        let mut conductor = lock(&self.conductor);
        let correlation_id = conductor.next_correlation_id();
        let msg = PublicationMessage {
            client_id: self.client_id,
            correlation_id,
            stream_id,
            channel,
        };
        let msg_type_id = if exclusive {
            event::ADD_EXCLUSIVE_PUBLICATION
        } else {
            event::ADD_PUBLICATION
        };
        match Self::await_response(&mut conductor, correlation_id, msg_type_id, &msg)? {
            CommandResponse::PublicationReady {
                registration_id,
                session_id,
                stream_id,
                publication_limit_counter_id,
                channel_status_indicator_id,
                log_file_name,
                ..
            } => {
                let log_buffers = conductor.log_buffers(&log_file_name)?;
                let publication_limit = AtomicCounter::new(
                    conductor.counters().values_buffer(),
                    publication_limit_counter_id,
                )
                .map_err(|e| AeronError::Conductor(e.to_string()))?;
                Ok(PublicationInner::new(
                    Arc::clone(&self.conductor),
                    conductor.closed_flag(),
                    channel.to_string(),
                    correlation_id,
                    registration_id,
                    stream_id,
                    session_id,
                    publication_limit,
                    channel_status_indicator_id,
                    log_buffers,
                    Arc::clone(conductor.cnc()),
                ))
            }
            other => Err(AeronError::Conductor(format!(
                "unexpected response {other:?}"
            ))),
        }
    }

    /// Adds a concurrent publication (blocks until the driver responds).
    pub fn add_publication(&self, channel: &str, stream_id: i32) -> AeronResult<Publication> {
        self.add_publication_inner(channel, stream_id, false)
            .map(Publication::new)
    }

    /// Adds an exclusive publication (blocks until the driver responds).
    pub fn add_exclusive_publication(
        &self,
        channel: &str,
        stream_id: i32,
    ) -> AeronResult<ExclusivePublication> {
        self.add_publication_inner(channel, stream_id, true)
            .map(ExclusivePublication::new)
    }

    /// Adds a subscription using the context's default image handlers.
    pub fn add_subscription(&self, channel: &str, stream_id: i32) -> AeronResult<Subscription> {
        self.add_subscription_with_handlers(channel, stream_id, None, None)
    }

    /// Adds a subscription with its own available/unavailable image handlers (Req 15.5).
    pub fn add_subscription_with_handlers(
        &self,
        channel: &str,
        stream_id: i32,
        available_image_handler: Option<ImageHandler>,
        unavailable_image_handler: Option<ImageHandler>,
    ) -> AeronResult<Subscription> {
        let mut conductor = lock(&self.conductor);
        let correlation_id = conductor.next_correlation_id();
        let state = Arc::new(SubscriptionState::new(
            correlation_id,
            stream_id,
            channel.to_string(),
            available_image_handler,
            unavailable_image_handler,
        ));
        // Register first so images announced right after SUBSCRIPTION_READY are routed.
        conductor.register_subscription(Arc::clone(&state));
        let msg = SubscriptionMessage {
            client_id: self.client_id,
            correlation_id,
            registration_correlation_id: -1,
            stream_id,
            channel,
        };
        match Self::await_response(
            &mut conductor,
            correlation_id,
            event::ADD_SUBSCRIPTION,
            &msg,
        ) {
            Ok(_) => Ok(Subscription::new(Arc::clone(&self.conductor), state)),
            Err(e) => {
                conductor.unregister_subscription(correlation_id);
                Err(e)
            }
        }
    }

    fn receive_destination(
        &self,
        subscription: &Subscription,
        channel: &str,
        msg_type_id: i32,
    ) -> AeronResult<()> {
        self.destination(subscription.registration_id(), channel, msg_type_id)
    }

    /// Adds a send destination to a `control-mode=manual` (multi-destination-cast)
    /// publication, given its registration id (`Publication.addDestination`).
    pub fn add_destination(
        &self,
        publication_registration_id: i64,
        channel: &str,
    ) -> AeronResult<()> {
        self.destination(publication_registration_id, channel, event::ADD_DESTINATION)
    }

    /// Removes a send destination from a manual multi-destination-cast publication
    /// (`Publication.removeDestination`).
    pub fn remove_destination(
        &self,
        publication_registration_id: i64,
        channel: &str,
    ) -> AeronResult<()> {
        self.destination(
            publication_registration_id,
            channel,
            event::REMOVE_DESTINATION,
        )
    }

    fn destination(
        &self,
        registration_id: i64,
        channel: &str,
        msg_type_id: i32,
    ) -> AeronResult<()> {
        let mut conductor = lock(&self.conductor);
        let correlation_id = conductor.next_correlation_id();
        let msg = DestinationMessage {
            client_id: self.client_id,
            correlation_id,
            registration_correlation_id: registration_id,
            channel,
        };
        Self::await_response(&mut conductor, correlation_id, msg_type_id, &msg).map(|_| ())
    }

    /// Adds a receive destination to a `control-mode=manual` (multi-destination)
    /// subscription (`Subscription.addDestination`).
    pub fn add_receive_destination(
        &self,
        subscription: &Subscription,
        channel: &str,
    ) -> AeronResult<()> {
        self.receive_destination(subscription, channel, event::ADD_RCV_DESTINATION)
    }

    /// Removes a receive destination from a multi-destination subscription
    /// (`Subscription.removeDestination`).
    pub fn remove_receive_destination(
        &self,
        subscription: &Subscription,
        channel: &str,
    ) -> AeronResult<()> {
        self.receive_destination(subscription, channel, event::REMOVE_RCV_DESTINATION)
    }

    /// Allocates a counter in the driver; returns `(registration_id, counter_id)`.
    pub fn add_counter(&self, type_id: i32, key: &[u8], label: &str) -> AeronResult<(i64, i32)> {
        let mut conductor = lock(&self.conductor);
        let correlation_id = conductor.next_correlation_id();
        let msg = CounterMessage {
            client_id: self.client_id,
            correlation_id,
            type_id,
            key,
            label: label.as_bytes(),
        };
        match Self::await_response(&mut conductor, correlation_id, event::ADD_COUNTER, &msg)? {
            CommandResponse::CounterReady { counter_id } => Ok((correlation_id, counter_id)),
            other => Err(AeronError::Conductor(format!(
                "unexpected response {other:?}"
            ))),
        }
    }

    /// Frees a counter added with [`Aeron::add_counter`].
    pub fn remove_counter(&self, registration_id: i64) -> AeronResult<()> {
        let mut conductor = lock(&self.conductor);
        let correlation_id = conductor.next_correlation_id();
        let msg = RemoveMessage {
            client_id: self.client_id,
            correlation_id,
            registration_id,
            flags: None,
        };
        Self::await_response(&mut conductor, correlation_id, event::REMOVE_COUNTER, &msg)
            .map(|_| ())
    }

    /// Closes the client: notifies the driver and closes all resources.
    pub fn close(&mut self) {
        lock(&self.conductor).close();
        if let Some(mut runner) = self.runner.take() {
            runner.close();
        }
    }
}

impl Drop for Aeron {
    fn drop(&mut self) {
        self.close();
    }
}
