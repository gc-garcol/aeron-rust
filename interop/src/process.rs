//! Launching and stopping upstream processes with their output captured to log files
//! (Req 28.2, 28.5). Logs go to `target/interop-logs/<scenario>/<name>.log`.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crate::upstream;

/// JVM options needed by Agrona on recent JDKs.
pub const JVM_OPTS: &[&str] = &[
    "--add-opens",
    "java.base/jdk.internal.misc=ALL-UNNAMED",
    "--add-opens",
    "java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens",
    "java.base/java.nio=ALL-UNNAMED",
    "-XX:+UseParallelGC",
];

/// Log directory of a scenario.
pub fn logs_dir(scenario: &str) -> PathBuf {
    let dir = upstream::workspace_root()
        .join("target")
        .join("interop-logs")
        .join(scenario);
    let _ = std::fs::create_dir_all(&dir);
    dir
}

/// Unique scratch directory (e.g. an `aeron.dir`) for a scenario.
pub fn scratch_dir(scenario: &str, name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "aeron-interop-{scenario}-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Where a Java program starts.
#[derive(Debug, Clone)]
pub enum JavaMain {
    /// A class in the `aeron-all` jar.
    Class(String),
    /// A single-file source program (JEP 330) under `interop/java/`.
    Source(PathBuf),
}

impl JavaMain {
    /// A helper program in `interop/java/`.
    pub fn helper(file: &str) -> Self {
        Self::Source(
            upstream::workspace_root()
                .join("interop")
                .join("java")
                .join(file),
        )
    }
}

/// A child process killed on drop.
#[derive(Debug)]
pub struct UpstreamProcess {
    name: String,
    child: Option<Child>,
    log_path: PathBuf,
}

impl UpstreamProcess {
    /// Spawns `cmd` with stdout and stderr appended to `<scenario>/<name>.log`.
    pub fn spawn(scenario: &str, name: &str, mut cmd: Command) -> io::Result<Self> {
        let log_path = logs_dir(scenario).join(format!("{name}.log"));
        let log = File::create(&log_path)?;
        cmd.stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        let child = cmd.spawn()?;
        Ok(Self {
            name: name.to_string(),
            child: Some(child),
            log_path,
        })
    }

    /// Spawns a Java program with system properties and arguments.
    pub fn java(
        scenario: &str,
        name: &str,
        main: &JavaMain,
        props: &[(&str, String)],
        args: &[String],
    ) -> io::Result<Self> {
        let jar = upstream::java_jar()?;
        let mut cmd = Command::new("java");
        cmd.args(JVM_OPTS).arg("-cp").arg(&jar);
        for (k, v) in props {
            cmd.arg(format!("-D{k}={v}"));
        }
        match main {
            JavaMain::Class(class) => cmd.arg(class),
            JavaMain::Source(path) => cmd.arg(path),
        };
        cmd.args(args);
        Self::spawn(scenario, name, cmd)
    }

    /// Spawns the Java media driver on `aeron_dir`.
    pub fn java_driver(
        scenario: &str,
        name: &str,
        aeron_dir: &Path,
        extra: &[(&str, String)],
    ) -> io::Result<Self> {
        let mut props = vec![
            ("aeron.dir", aeron_dir.display().to_string()),
            ("aeron.dir.delete.on.start", "true".to_string()),
            ("aeron.dir.delete.on.shutdown", "true".to_string()),
            ("aeron.threading.mode", "SHARED".to_string()),
            ("aeron.term.buffer.sparse.file", "true".to_string()),
            ("aeron.print.configuration", "false".to_string()),
        ];
        props.extend(extra.iter().cloned());
        let process = Self::java(
            scenario,
            name,
            &JavaMain::Class("io.aeron.driver.MediaDriver".into()),
            &props,
            &[],
        )?;
        wait_for_cnc(aeron_dir, Duration::from_secs(30))?;
        Ok(process)
    }

    /// Spawns the C media driver on `aeron_dir`.
    pub fn c_driver(
        scenario: &str,
        name: &str,
        aeron_dir: &Path,
        extra: &[(&str, String)],
    ) -> io::Result<Self> {
        let binary = upstream::c_driver()?;
        let mut cmd = Command::new(binary);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir.display()))
            .arg("-Daeron.dir.delete.on.start=true")
            .arg("-Daeron.dir.delete.on.shutdown=true")
            .arg("-Daeron.threading.mode=SHARED")
            .arg("-Daeron.term.buffer.sparse.file=true");
        for (k, v) in extra {
            cmd.arg(format!("-D{k}={v}"));
        }
        let process = Self::spawn(scenario, name, cmd)?;
        wait_for_cnc(aeron_dir, Duration::from_secs(30))?;
        Ok(process)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Path of the captured output.
    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    /// Captured output so far.
    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    /// Waits up to `timeout` for the process to exit.
    pub fn wait(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let child = self.child.as_mut()?;
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                return Some(status);
            }
            if Instant::now() > deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits for a successful exit, failing with the process log otherwise.
    pub fn expect_success(&mut self, timeout: Duration) {
        match self.wait(timeout) {
            Some(status) if status.success() => {}
            Some(status) => panic!(
                "{} exited with {status}; log {}:\n{}",
                self.name,
                self.log_path.display(),
                self.log()
            ),
            None => {
                self.kill();
                panic!(
                    "{} did not finish within {timeout:?}; log {}:\n{}",
                    self.name,
                    self.log_path.display(),
                    self.log()
                )
            }
        }
    }

    /// Kills the process and waits for it.
    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Asks the process to stop (SIGTERM on Unix) and waits up to `timeout` before killing.
    pub fn stop(&mut self, timeout: Duration) {
        if let Some(child) = self.child.as_ref() {
            #[cfg(unix)]
            {
                let _ = Command::new("kill")
                    .arg("-TERM")
                    .arg(child.id().to_string())
                    .status();
            }
            let _ = child;
        }
        if self.wait(timeout).is_none() {
            self.kill();
        }
        self.child = None;
    }
}

impl Drop for UpstreamProcess {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Waits until a driver in `aeron_dir` has published a ready CnC file.
pub fn wait_for_cnc(aeron_dir: &Path, timeout: Duration) -> io::Result<()> {
    let path = aeron_dir.join(aeron_protocol::cnc::CNC_FILE);
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(cnc) = aeron_protocol::cnc::CncFile::open(&path) {
            if cnc.view().cnc_version() > 0 {
                return Ok(());
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        format!("no CnC file in {} within {timeout:?}", aeron_dir.display()),
    ))
}
