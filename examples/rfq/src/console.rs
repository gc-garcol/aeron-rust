//! Commands typed into the terminal of a running example.

use std::io::BufRead;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

/// Reads lines from stdin on a thread of its own.
#[derive(Debug)]
pub struct Console(Receiver<String>);

impl Default for Console {
    fn default() -> Self {
        let (lines, input) = mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::stdin().lock().lines() {
                let Ok(line) = line else { break };
                if lines.send(line.trim().to_string()).is_err() {
                    break;
                }
            }
        });
        Self(input)
    }
}

impl Console {
    /// The next line, or `None` when none was typed within `timeout`.
    pub fn next(&self, timeout: Duration) -> Option<String> {
        match self.0.recv_timeout(timeout) {
            Ok(line) => Some(line),
            Err(RecvTimeoutError::Timeout) => None,
            // stdin closed (e.g. running in the background): keep going.
            Err(RecvTimeoutError::Disconnected) => {
                std::thread::sleep(timeout);
                None
            }
        }
    }
}
