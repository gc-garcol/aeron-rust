//! A client that moves from the host to the backup gets every number once.

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use archive_multi_host_example::host::{self, HostConfig};
use archive_replication_example::backup::{self, BackupConfig};
use archive_replication_example::client::{self, ClientConfig, Source};

/// Linux answers on all of 127.0.0.0/8, so these are as good as three hosts.
const HOST: &str = address("127.0.0.2");
const BACKUP: &str = address("127.0.0.3");
const CLIENT: &str = address("127.0.0.4");

const fn address(on_linux: &str) -> &str {
    if cfg!(target_os = "linux") {
        on_linux
    } else {
        "127.0.0.1"
    }
}

#[test]
fn client_leaves_the_host_and_goes_on_from_the_backup() {
    let base = std::env::temp_dir().join(format!("archive-replication-{}", std::process::id()));
    let (host_port, backup_port) = (ports::free_port(), ports::free_port());
    let host = HostConfig {
        host: HOST.into(),
        control_port: host_port,
        dir: base.join("host"),
        interval: Duration::from_millis(20),
    };
    let backup = BackupConfig {
        archive_host: HOST.into(),
        archive_control_port: host_port,
        this_host: BACKUP.into(),
        control_port: backup_port,
        dir: base.join("backup"),
    };
    let client = ClientConfig {
        archive_host: HOST.into(),
        archive_control_port: host_port,
        backup_host: BACKUP.into(),
        backup_control_port: backup_port,
        this_host: CLIENT.into(),
        switch_after: 20,
        dir: base.join("client"),
    };
    let running = AtomicBool::new(true);
    let received = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        let host = scope.spawn(|| host::run(&host, &running));
        let backup = scope.spawn(|| backup::run(&backup, &running));
        let client = scope.spawn(|| {
            client::run(&client, &running, |source, number| {
                received.lock().unwrap().push((source, number));
            })
        });
        let deadline = Instant::now() + Duration::from_secs(40);
        while received.lock().unwrap().len() < 100
            && Instant::now() < deadline
            && !(host.is_finished() || backup.is_finished() || client.is_finished())
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        running.store(false, Ordering::Relaxed);
        host.join().unwrap().unwrap();
        backup.join().unwrap().unwrap();
        // The replay may end before the client stops.
        if let Err(e) = client.join().unwrap() {
            println!("client: {e}");
        }
    });
    let _ = std::fs::remove_dir_all(&base);
    let received = received.into_inner().unwrap();
    assert!(received.len() >= 100, "{received:?}");
    for (i, (source, number)) in received.iter().enumerate() {
        assert_eq!(*number, i as i64 + 1);
        let expected = if *number <= 20 {
            Source::Host
        } else {
            Source::Backup
        };
        assert_eq!(*source, expected, "{number}");
    }
}
