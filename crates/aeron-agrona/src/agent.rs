//! Agents and their runners (Agrona `Agent`, `AgentRunner`, `AgentInvoker`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

use crate::idle_strategy::IdleStrategy;

/// Error raised by an agent duty cycle.
#[derive(Debug, thiserror::Error)]
pub enum AgentError {
    /// The agent requests termination of its runner (Agrona `AgentTerminationException`).
    #[error("agent terminated")]
    Terminated,
    /// A recoverable failure; reported to the error handler and the duty cycle continues.
    #[error(transparent)]
    Failure(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl AgentError {
    /// Wraps any error as a [`AgentError::Failure`].
    pub fn failure<E: std::error::Error + Send + Sync + 'static>(error: E) -> Self {
        Self::Failure(Box::new(error))
    }
}

/// Result alias for agent callbacks.
pub type AgentResult<T> = Result<T, AgentError>;

/// Unit of work scheduled by an [`AgentRunner`] or [`AgentInvoker`].
pub trait Agent: Send {
    /// Called once on the agent's thread before the first duty cycle.
    fn on_start(&mut self) -> AgentResult<()> {
        Ok(())
    }

    /// One duty cycle; returns the amount of work done (0 means idle).
    fn do_work(&mut self) -> AgentResult<i32>;

    /// Called once on the agent's thread after the last duty cycle.
    fn on_close(&mut self) {}

    /// Name of the agent's role, used as the thread name.
    fn role_name(&self) -> &str;
}

impl Agent for Box<dyn Agent> {
    fn on_start(&mut self) -> AgentResult<()> {
        (**self).on_start()
    }

    fn do_work(&mut self) -> AgentResult<i32> {
        (**self).do_work()
    }

    fn on_close(&mut self) {
        (**self).on_close()
    }

    fn role_name(&self) -> &str {
        (**self).role_name()
    }
}

/// Handler for errors raised by agents.
pub type ErrorHandler = Box<dyn FnMut(&AgentError) + Send>;

/// Runs an [`Agent`] on a dedicated `std` thread with an [`IdleStrategy`].
#[derive(Debug)]
pub struct AgentRunner {
    running: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    role_name: String,
}

impl AgentRunner {
    /// Starts `agent` on a new thread named after its role.
    pub fn start<A, I>(
        mut agent: A,
        mut idle_strategy: I,
        mut error_handler: ErrorHandler,
    ) -> std::io::Result<Self>
    where
        A: Agent + 'static,
        I: IdleStrategy + 'static,
    {
        let running = Arc::new(AtomicBool::new(true));
        let role_name = agent.role_name().to_owned();
        let thread_running = Arc::clone(&running);
        let thread = std::thread::Builder::new()
            .name(role_name.clone())
            .spawn(move || {
                match agent.on_start() {
                    Ok(()) => {
                        while thread_running.load(Ordering::Acquire) {
                            match agent.do_work() {
                                Ok(work_count) => idle_strategy.idle_work(work_count),
                                Err(AgentError::Terminated) => {
                                    thread_running.store(false, Ordering::Release);
                                }
                                Err(error) => {
                                    error_handler(&error);
                                    idle_strategy.idle_work(0);
                                }
                            }
                        }
                    }
                    Err(AgentError::Terminated) => thread_running.store(false, Ordering::Release),
                    Err(error) => {
                        error_handler(&error);
                        thread_running.store(false, Ordering::Release);
                    }
                }
                agent.on_close();
            })?;
        Ok(Self {
            running,
            thread: Some(thread),
            role_name,
        })
    }

    /// Role name of the hosted agent.
    pub fn role_name(&self) -> &str {
        &self.role_name
    }

    /// `true` while the duty cycle loop is running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// `true` once the runner thread has finished.
    pub fn is_closed(&self) -> bool {
        self.thread.as_ref().map_or(true, JoinHandle::is_finished)
    }

    /// Stops the duty cycle, waits for `on_close` to run and joins the thread.
    pub fn close(&mut self) {
        self.running.store(false, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

impl Drop for AgentRunner {
    fn drop(&mut self) {
        self.close();
    }
}

/// Invokes an [`Agent`] inline on the caller's thread (used by INVOKER threading mode).
pub struct AgentInvoker<A: Agent> {
    agent: A,
    error_handler: ErrorHandler,
    is_started: bool,
    is_running: bool,
    is_closed: bool,
}

impl<A: Agent> std::fmt::Debug for AgentInvoker<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentInvoker")
            .field("role_name", &self.agent.role_name())
            .field("is_started", &self.is_started)
            .field("is_running", &self.is_running)
            .field("is_closed", &self.is_closed)
            .finish()
    }
}

impl<A: Agent> AgentInvoker<A> {
    /// Wraps `agent`; call [`start`](Self::start) before [`invoke`](Self::invoke).
    pub fn new(agent: A, error_handler: ErrorHandler) -> Self {
        Self {
            agent,
            error_handler,
            is_started: false,
            is_running: false,
            is_closed: false,
        }
    }

    /// Runs `on_start` once.
    pub fn start(&mut self) {
        if self.is_started {
            return;
        }
        self.is_started = true;
        match self.agent.on_start() {
            Ok(()) => self.is_running = true,
            Err(AgentError::Terminated) => self.close(),
            Err(error) => {
                (self.error_handler)(&error);
                self.close();
            }
        }
    }

    /// Runs one duty cycle and returns the work count (0 when not running).
    pub fn invoke(&mut self) -> i32 {
        if !self.is_running {
            return 0;
        }
        match self.agent.do_work() {
            Ok(work_count) => work_count,
            Err(AgentError::Terminated) => {
                self.close();
                0
            }
            Err(error) => {
                (self.error_handler)(&error);
                0
            }
        }
    }

    /// Runs `on_close` once.
    pub fn close(&mut self) {
        if self.is_closed {
            return;
        }
        self.is_running = false;
        self.is_closed = true;
        self.agent.on_close();
    }

    /// `true` after `start` and before `close`.
    pub fn is_running(&self) -> bool {
        self.is_running
    }

    /// `true` after `start`.
    pub fn is_started(&self) -> bool {
        self.is_started
    }

    /// `true` after `close`.
    pub fn is_closed(&self) -> bool {
        self.is_closed
    }

    /// Hosted agent.
    pub fn agent(&self) -> &A {
        &self.agent
    }

    /// Hosted agent (mutable).
    pub fn agent_mut(&mut self) -> &mut A {
        &mut self.agent
    }
}

impl<A: Agent> Drop for AgentInvoker<A> {
    fn drop(&mut self) {
        if self.is_started {
            self.close();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::idle_strategy::{SleepingIdleStrategy, YieldingIdleStrategy};
    use std::sync::atomic::AtomicI32;
    use std::sync::Mutex;
    use std::time::Duration;

    struct CountingAgent {
        work: Arc<AtomicI32>,
        events: Arc<Mutex<Vec<&'static str>>>,
        fail_at: i32,
        terminate_at: i32,
    }

    impl Agent for CountingAgent {
        fn on_start(&mut self) -> AgentResult<()> {
            self.events.lock().unwrap().push("start");
            Ok(())
        }

        fn do_work(&mut self) -> AgentResult<i32> {
            let n = self.work.fetch_add(1, Ordering::AcqRel) + 1;
            if n == self.fail_at {
                return Err(AgentError::failure(std::io::Error::other("boom")));
            }
            if n == self.terminate_at {
                return Err(AgentError::Terminated);
            }
            Ok(1)
        }

        fn on_close(&mut self) {
            self.events.lock().unwrap().push("close");
        }

        fn role_name(&self) -> &str {
            "counting-agent"
        }
    }

    fn agent(
        fail_at: i32,
        terminate_at: i32,
    ) -> (CountingAgent, Arc<AtomicI32>, Arc<Mutex<Vec<&'static str>>>) {
        let work = Arc::new(AtomicI32::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        (
            CountingAgent {
                work: Arc::clone(&work),
                events: Arc::clone(&events),
                fail_at,
                terminate_at,
            },
            work,
            events,
        )
    }

    #[test]
    fn runner_runs_until_closed_and_reports_errors() {
        let (agent, work, events) = agent(3, -1);
        let errors = Arc::new(AtomicI32::new(0));
        let handler_errors = Arc::clone(&errors);
        let mut runner = AgentRunner::start(
            agent,
            YieldingIdleStrategy,
            Box::new(move |_| {
                handler_errors.fetch_add(1, Ordering::AcqRel);
            }),
        )
        .unwrap();
        while work.load(Ordering::Acquire) < 10 {
            std::thread::yield_now();
        }
        assert!(runner.is_running());
        runner.close();
        assert!(runner.is_closed());
        assert_eq!(errors.load(Ordering::Acquire), 1);
        assert_eq!(*events.lock().unwrap(), vec!["start", "close"]);
    }

    #[test]
    fn runner_stops_on_termination() {
        let (agent, _, events) = agent(-1, 5);
        let runner = AgentRunner::start(
            agent,
            SleepingIdleStrategy::new(Duration::from_micros(10)),
            Box::new(|_| {}),
        )
        .unwrap();
        while !runner.is_closed() {
            std::thread::yield_now();
        }
        assert!(!runner.is_running());
        assert_eq!(*events.lock().unwrap(), vec!["start", "close"]);
    }

    #[test]
    fn invoker_runs_inline() {
        let (agent, work, events) = agent(2, 4);
        let mut invoker = AgentInvoker::new(agent, Box::new(|_| {}));
        assert_eq!(invoker.invoke(), 0); // not started
        invoker.start();
        assert_eq!(invoker.invoke(), 1);
        assert_eq!(invoker.invoke(), 0); // failure reported, continues
        assert_eq!(invoker.invoke(), 1);
        assert_eq!(invoker.invoke(), 0); // terminated
        assert!(invoker.is_closed());
        assert_eq!(invoker.invoke(), 0);
        assert_eq!(work.load(Ordering::Acquire), 4);
        assert_eq!(*events.lock().unwrap(), vec!["start", "close"]);
    }
}
