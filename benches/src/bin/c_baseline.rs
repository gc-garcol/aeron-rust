//! Measures the upstream C baseline on this host and writes `benches/baseline/<host>.toml`
//! (Assumption A2). Requires the C build from the interop harness
//! (`target/upstream/c-build/binaries/{aeronmd,cping,cpong,streaming_exclusive_publisher,rate_subscriber}`).
//!
//! `cargo run --release -p aeron-benches --bin c_baseline`

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use aeron_benches::{baseline_path, host_name, workspace_root, Baseline};

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn binary(name: &str) -> PathBuf {
    let path = workspace_root()
        .join("target/upstream/c-build/binaries")
        .join(name);
    assert!(
        path.is_file(),
        "{} missing: build the C samples first (see the interop harness)",
        path.display()
    );
    path
}

fn driver(dir: &Path) -> Killed {
    let _ = std::fs::remove_dir_all(dir);
    let child = Command::new(binary("aeronmd"))
        .arg(format!("-Daeron.dir={}", dir.display()))
        .args([
            "-Daeron.threading.mode=DEDICATED",
            "-Daeron.conductor.idle.strategy=backoff",
            "-Daeron.sender.idle.strategy=noop",
            "-Daeron.receiver.idle.strategy=noop",
            "-Daeron.dir.delete.on.start=true",
            "-Daeron.dir.delete.on.shutdown=true",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("aeronmd");
    std::thread::sleep(Duration::from_secs(1));
    Killed(child)
}

/// p99 in ns from `cping`'s HdrHistogram percentile output (values in microseconds).
fn ping_pong_p99_ns(dir: &Path) -> u64 {
    let _driver = driver(dir);
    let _pong = Killed(
        Command::new(binary("cpong"))
            .arg("-p")
            .arg(dir)
            .args(["-c", "aeron:ipc", "-C", "aeron:ipc"])
            .stdout(Stdio::null())
            .spawn()
            .expect("cpong"),
    );
    std::thread::sleep(Duration::from_secs(1));
    let output = Command::new(binary("cping"))
        .arg("-p")
        .arg(dir)
        .args([
            "-c",
            "aeron:ipc",
            "-C",
            "aeron:ipc",
            "-m",
            "1000000",
            "-w",
            "100000",
            "-L",
            "32",
        ])
        .output()
        .expect("cping");
    let text = String::from_utf8_lossy(&output.stdout);
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() == 4 {
            if let (Ok(value_us), Ok(percentile)) = (cols[0].parse::<f64>(), cols[1].parse::<f64>())
            {
                if percentile >= 0.99 {
                    return (value_us * 1000.0) as u64;
                }
            }
        }
    }
    panic!("no p99 in cping output:\n{text}");
}

/// Messages per second from `streaming_exclusive_publisher` with a `rate_subscriber`.
fn throughput(dir: &Path) -> f64 {
    let _driver = driver(dir);
    let _subscriber = Killed(
        Command::new(binary("rate_subscriber"))
            .arg("-p")
            .arg(dir)
            .args(["-c", "aeron:ipc"])
            .stdout(Stdio::null())
            .spawn()
            .expect("rate_subscriber"),
    );
    std::thread::sleep(Duration::from_secs(1));
    let mut best = 0.0f64;
    for _ in 0..3 {
        let output = Command::new(binary("streaming_exclusive_publisher"))
            .arg("-p")
            .arg(dir)
            .args(["-c", "aeron:ipc", "-L", "32", "-m", "50000000"])
            .output()
            .expect("streaming_exclusive_publisher");
        let text = String::from_utf8_lossy(&output.stdout);
        let rate = text
            .lines()
            .find(|l| l.starts_with("Total:"))
            .and_then(|l| l.split(", ").nth(1))
            .and_then(|f| f.split_whitespace().next())
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or_else(|| panic!("no rate in output:\n{text}"));
        best = best.max(rate);
    }
    best
}

fn main() {
    let dir = std::env::temp_dir().join(format!("aeron-c-baseline-{}", std::process::id()));
    // Best of three runs on each measure, so the gate compares against C at its best.
    let baseline = Baseline {
        ping_pong_p99_ns: (0..3).map(|_| ping_pong_p99_ns(&dir)).min().expect("runs"),
        throughput_msgs_per_sec: throughput(&dir),
    };
    let host = host_name();
    let path = baseline_path(&host);
    std::fs::create_dir_all(path.parent().expect("baseline dir")).expect("baseline dir");
    std::fs::write(&path, baseline.to_toml(&host)).expect("write baseline");
    println!("{baseline:?} -> {}", path.display());
    let _ = std::fs::remove_dir_all(dir);
}
