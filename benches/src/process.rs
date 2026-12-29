//! Processes of the `suite` benchmark. It starts its own executable again for each driver, echo
//! and cluster member, as they run in an application. A child stops when its standard input
//! closes, so none outlives the benchmark.

use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

use crate::cluster::{run_member, Profile};
use crate::transport;

/// First argument of a child process.
const CHILD: &str = "--child";
const READY: &str = "ready";

/// A child process, stopped on drop.
#[derive(Debug)]
pub struct Process(Child);

impl Process {
    pub fn start(args: &[&str]) -> Result<Self, String> {
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let child = Command::new(exe)
            .arg(CHILD)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("{}: {e}", args[0]))?;
        Ok(Self(child))
    }

    /// Starts a media driver in `dir`; returns once clients can connect.
    pub fn driver(dir: &Path, threading_mode: &str, idle_strategy: &str) -> Result<Self, String> {
        let mut driver = Self::start(&[
            "driver",
            &dir.to_string_lossy(),
            threading_mode,
            idle_strategy,
        ])?;
        driver.wait_ready()?;
        Ok(driver)
    }

    /// Waits until the child calls [`ready`].
    pub fn wait_ready(&mut self) -> Result<(), String> {
        let stdout = self.0.stdout.take().ok_or("waited already")?;
        let mut line = String::new();
        let read = BufReader::new(stdout).read_line(&mut line);
        match read {
            Ok(_) if line.trim() == READY => Ok(()),
            _ => Err("a benchmark process did not start".into()),
        }
    }

    /// CPU time used so far. `None` where `/proc` does not tell.
    pub fn cpu_seconds(&self) -> Option<f64> {
        const TICKS_PER_SECOND: f64 = 100.0;
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.0.id())).ok()?;
        // The fields after the name, which may contain spaces: state is the first.
        let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
        let ticks = fields.get(11)?.parse::<f64>().ok()? + fields.get(12)?.parse::<f64>().ok()?;
        Some(ticks / TICKS_PER_SECOND)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if !matches!(self.0.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Tells the parent that this process is up.
pub fn ready() {
    println!("{READY}");
}

/// Returns when the parent wants this process to stop, or is gone.
pub fn wait_for_stop() {
    let _ = std::io::stdin().read_to_end(&mut Vec::new());
}

/// Runs this process as a child if it was started as one. Call it first in `main`.
pub fn run_child() -> bool {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        [CHILD, "driver", dir, threading_mode, idle_strategy] => {
            let mut props = Properties::new();
            props
                .set(prop::AERON_DIR, dir)
                .set(prop::THREADING_MODE, threading_mode)
                .set(prop::CONDUCTOR_IDLE_STRATEGY, "backoff")
                .set(prop::SHARED_IDLE_STRATEGY, idle_strategy)
                .set(prop::SHARED_NETWORK_IDLE_STRATEGY, idle_strategy)
                .set(prop::SENDER_IDLE_STRATEGY, idle_strategy)
                .set(prop::RECEIVER_IDLE_STRATEGY, idle_strategy)
                .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
                .set(prop::TERM_BUFFER_LENGTH, "16m")
                .set(prop::IPC_TERM_BUFFER_LENGTH, "16m");
            let config = DriverConfig::from_properties(&props).expect("driver config");
            let mut driver = MediaDriver::launch(config).expect("driver starts");
            ready();
            wait_for_stop();
            driver.close();
        }
        [CHILD, "echo", dir, request, response] => transport::run_echo(dir, request, response),
        [CHILD, "sink", dir, request, response] => transport::run_sink(dir, request, response),
        [CHILD, "member", id, members, dir, profile] => run_member(
            id.parse().expect("member id"),
            members,
            Path::new(dir),
            Profile::parse(profile).expect("profile"),
        ),
        [CHILD, ..] => panic!("bad child arguments {args:?}"),
        _ => return false,
    }
    true
}
