//! The client starts first, on another address than the host, and gets every number.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use archive_multi_host_example::client::{self, ClientConfig};
use archive_multi_host_example::host::{self, HostConfig};

/// Linux answers on all of 127.0.0.0/8, so these are as good as two hosts.
const HOST: &str = address("127.0.0.2");
const CLIENT: &str = address("127.0.0.3");

const fn address(on_linux: &str) -> &str {
    if cfg!(target_os = "linux") {
        on_linux
    } else {
        "127.0.0.1"
    }
}

#[test]
fn client_replays_the_recording_of_another_host_and_follows_it() {
    let base = std::env::temp_dir().join(format!("archive-multi-host-{}", std::process::id()));
    let control_port = ports::free_port();
    let host = HostConfig {
        host: HOST.into(),
        control_port,
        dir: base.join("host"),
        interval: Duration::from_millis(20),
    };
    let client = ClientConfig {
        archive_host: HOST.into(),
        control_port,
        this_host: CLIENT.into(),
        dir: base.join("client"),
    };
    let running = AtomicBool::new(true);
    let received = Mutex::new(Vec::new());
    let (host_result, client_result) = std::thread::scope(|scope| {
        let client = scope.spawn(|| {
            client::run(&client, &running, |n| {
                received.lock().unwrap().push(n);
            })
        });
        std::thread::sleep(Duration::from_millis(200));
        let host = scope.spawn(|| host::run(&host, &running));
        let deadline = Instant::now() + Duration::from_secs(30);
        while received.lock().unwrap().len() < 100
            && Instant::now() < deadline
            && !client.is_finished()
            && !host.is_finished()
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        running.store(false, Ordering::Relaxed);
        (host.join().unwrap(), client.join().unwrap())
    });
    host_result.unwrap();
    // The host may stop before the client.
    if let Err(e) = client_result {
        assert_eq!(e.to_string(), "the replay ended");
    }
    let received = received.into_inner().unwrap();
    assert!(received.len() >= 100, "{}", received.len());
    let expected: Vec<i64> = (1..=received.len() as i64).collect();
    assert_eq!(received, expected);
    let _ = std::fs::remove_dir_all(&base);
}
