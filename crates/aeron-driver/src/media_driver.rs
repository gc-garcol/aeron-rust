//! Media driver launcher mapping agents to threads by threading mode
//! (`io.aeron.driver.MediaDriver` at 1.53.0), Req 9.1.
//!
//! | mode             | threads                                                     |
//! |------------------|-------------------------------------------------------------|
//! | `DEDICATED`      | conductor, sender and receiver each on their own thread     |
//! | `SHARED_NETWORK` | conductor on one thread, sender + receiver on another       |
//! | `SHARED`         | conductor, sender and receiver on one thread                |
//! | `INVOKER`        | no threads; the application calls [`MediaDriver::invoke`]   |

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use aeron_agrona::{Agent, AgentInvoker, AgentResult, AgentRunner, ErrorHandler};

use crate::conductor::{DriverConductor, TerminationHook};
use crate::config::{DriverConfig, ThreadingMode};
use crate::driver_cnc::DriverStartError;

/// Runs several agents in one duty cycle (Agrona `CompositeAgent`).
pub struct CompositeAgent {
    agents: Vec<Box<dyn Agent>>,
    role_name: String,
}

impl std::fmt::Debug for CompositeAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompositeAgent")
            .field("role_name", &self.role_name)
            .finish()
    }
}

impl CompositeAgent {
    pub fn new(agents: Vec<Box<dyn Agent>>) -> Self {
        let role_name = format!(
            "[{}]",
            agents
                .iter()
                .map(|a| a.role_name().to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        Self { agents, role_name }
    }
}

impl Agent for CompositeAgent {
    fn on_start(&mut self) -> AgentResult<()> {
        for agent in &mut self.agents {
            agent.on_start()?;
        }
        Ok(())
    }

    fn do_work(&mut self) -> AgentResult<i32> {
        let mut work = 0i32;
        for agent in &mut self.agents {
            work = work.saturating_add(agent.do_work()?);
        }
        Ok(work)
    }

    fn on_close(&mut self) {
        for agent in &mut self.agents {
            agent.on_close();
        }
    }

    fn role_name(&self) -> &str {
        &self.role_name
    }
}

/// Invoker shared with clients in INVOKER mode (see `aeron_client::Context::driver_agent_invoker`).
pub type SharedDriverInvoker = Arc<Mutex<AgentInvoker<Box<dyn Agent>>>>;

/// A launched media driver.
pub struct MediaDriver {
    threading_mode: ThreadingMode,
    aeron_dir: PathBuf,
    runners: Vec<AgentRunner>,
    invoker: Option<SharedDriverInvoker>,
}

impl std::fmt::Debug for MediaDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaDriver")
            .field("threading_mode", &self.threading_mode)
            .field("aeron_dir", &self.aeron_dir)
            .field(
                "threads",
                &self
                    .runners
                    .iter()
                    .map(AgentRunner::role_name)
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

fn io_start(e: std::io::Error) -> DriverStartError {
    DriverStartError::Io(e)
}

impl MediaDriver {
    /// Creates the driver resources and starts its agents per `config.threading_mode`.
    pub fn launch(config: DriverConfig) -> Result<Self, DriverStartError> {
        Self::launch_with_hook(config, None)
    }

    /// Like [`launch`](Self::launch) with a hook run when termination is accepted.
    pub fn launch_with_hook(
        config: DriverConfig,
        termination_hook: Option<TerminationHook>,
    ) -> Result<Self, DriverStartError> {
        let threading_mode = config.threading_mode;
        let aeron_dir = config.aeron_dir.clone();
        let conductor_idle = config.conductor_idle_strategy;
        let sender_idle = config.sender_idle_strategy;
        let receiver_idle = config.receiver_idle_strategy;
        let shared_idle = config.shared_idle_strategy;
        let shared_network_idle = config.shared_network_idle_strategy;

        let mut conductor = DriverConductor::new(config)?;
        if let Some(hook) = termination_hook {
            conductor.set_termination_hook(hook);
        }
        let mut handlers: Vec<ErrorHandler> =
            (0..3).map(|_| conductor.cnc().error_handler()).collect();
        let mut handler = move || handlers.pop().expect("one handler per agent");
        let mut runners = Vec::new();
        let mut invoker = None;
        match threading_mode {
            ThreadingMode::Dedicated => {
                let sender = conductor.take_sender().expect("sender present");
                let receiver = conductor.take_receiver().expect("receiver present");
                runners.push(
                    AgentRunner::start(sender, sender_idle.build(), handler()).map_err(io_start)?,
                );
                runners.push(
                    AgentRunner::start(receiver, receiver_idle.build(), handler())
                        .map_err(io_start)?,
                );
                runners.push(
                    AgentRunner::start(conductor, conductor_idle.build(), handler())
                        .map_err(io_start)?,
                );
            }
            ThreadingMode::SharedNetwork => {
                let sender = conductor.take_sender().expect("sender present");
                let receiver = conductor.take_receiver().expect("receiver present");
                let network = CompositeAgent::new(vec![Box::new(sender), Box::new(receiver)]);
                runners.push(
                    AgentRunner::start(network, shared_network_idle.build(), handler())
                        .map_err(io_start)?,
                );
                runners.push(
                    AgentRunner::start(conductor, conductor_idle.build(), handler())
                        .map_err(io_start)?,
                );
            }
            ThreadingMode::Shared => {
                // The conductor runs the sender and receiver inside its own duty cycle.
                runners.push(
                    AgentRunner::start(conductor, shared_idle.build(), handler())
                        .map_err(io_start)?,
                );
            }
            ThreadingMode::Invoker => {
                let agent: Box<dyn Agent> = Box::new(conductor);
                let mut i = AgentInvoker::new(agent, handler());
                i.start();
                invoker = Some(Arc::new(Mutex::new(i)));
            }
        }
        Ok(Self {
            threading_mode,
            aeron_dir,
            runners,
            invoker,
        })
    }

    /// Threading mode the driver was launched with.
    pub fn threading_mode(&self) -> ThreadingMode {
        self.threading_mode
    }

    /// `aeron.dir` of the driver.
    pub fn aeron_dir(&self) -> &Path {
        &self.aeron_dir
    }

    /// Names of the agent threads (empty in INVOKER mode).
    pub fn thread_names(&self) -> Vec<String> {
        self.runners
            .iter()
            .map(|r| r.role_name().to_string())
            .collect()
    }

    /// The shared invoker in INVOKER mode.
    pub fn invoker(&self) -> Option<&SharedDriverInvoker> {
        self.invoker.as_ref()
    }

    /// Runs one duty cycle of all agents in INVOKER mode; returns the work count (0 in the
    /// threaded modes).
    pub fn invoke(&self) -> i32 {
        match &self.invoker {
            Some(i) => i.lock().unwrap_or_else(|e| e.into_inner()).invoke(),
            None => 0,
        }
    }

    /// `true` once the conductor stopped (e.g. after an accepted terminate request).
    pub fn is_conductor_closed(&self) -> bool {
        match &self.invoker {
            Some(i) => i.lock().unwrap_or_else(|e| e.into_inner()).is_closed(),
            None => self
                .runners
                .iter()
                .find(|r| r.role_name() == "driver-conductor")
                .is_none_or(AgentRunner::is_closed),
        }
    }

    /// Stops all agents and joins their threads.
    pub fn close(&mut self) {
        for runner in self.runners.iter_mut().rev() {
            runner.close();
        }
        if let Some(i) = &self.invoker {
            i.lock().unwrap_or_else(|e| e.into_inner()).close();
        }
    }
}

impl Drop for MediaDriver {
    fn drop(&mut self) {
        self.close();
    }
}
