//! A cluster backup beside a running 3-member cluster (cluster-backup, tasks 2 and 3).

mod common;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aeron_client::Aeron;
use aeron_cluster::node::{
    BackupState, BackupStatus, BackupView, ClusterBackup, ClusterBackupConfig,
    ClusterBackupEventsListener, SourceType,
};
use aeron_cluster::recording_log::Snapshot;
use aeron_cluster::snapshot::decode_service_snapshot;
use aeron_cluster::ToggleState;
use aeron_sbe::cluster::Message;
use common::{connect, free_port, message, send, serial, Env, TestCluster, STEP_TIMEOUT};

/// What the backup's listener saw.
#[derive(Debug, Default)]
struct Seen {
    /// Payloads of the session messages in the copied log.
    messages: Vec<Vec<u8>>,
    read_to: i64,
    /// Log positions of the service snapshots copied.
    snapshots: Vec<i64>,
    failures: Vec<String>,
}

struct Listener(Arc<Mutex<Seen>>);

impl ClusterBackupEventsListener for Listener {
    fn on_possible_failure(&mut self, error: &str) {
        self.0.lock().unwrap().failures.push(error.to_string());
    }

    fn on_updated_recording_log(&mut self, backup: &mut BackupView<'_>, snapshots: &[Snapshot]) {
        for s in snapshots.iter().filter(|s| s.service_id == 0) {
            let fragments = backup.read_snapshot(s.recording_id).unwrap();
            let snapshot = decode_service_snapshot(&fragments).unwrap();
            assert_eq!(snapshot.log_position, s.log_position);
            self.0.lock().unwrap().snapshots.push(s.log_position);
        }
    }

    fn on_live_log_progress(&mut self, backup: &mut BackupView<'_>, log_position: i64) {
        let mut seen = self.0.lock().unwrap();
        for (end, bytes) in backup.read_log(seen.read_to, log_position).unwrap() {
            if let Ok(Message::SessionMessageHeader(_)) = Message::decode(&bytes) {
                seen.messages.push(bytes[32..].to_vec());
            }
            seen.read_to = end;
        }
    }
}

struct TestBackup {
    backup: ClusterBackup,
    seen: Arc<Mutex<Seen>>,
}

impl TestBackup {
    fn launch(cluster: &TestCluster, dir: &Path, source_type: SourceType) -> Self {
        let endpoints: Vec<&str> = cluster
            .spec
            .split('|')
            .map(|m| m.split(',').nth(2).unwrap())
            .collect();
        let mut config = ClusterBackupConfig::new(
            &endpoints.join(","),
            dir,
            "localhost:0",
            &format!("localhost:{}", free_port()),
        );
        config.source_type = source_type;
        config.backup_interval = Duration::from_millis(300);
        config.response_timeout = Duration::from_secs(1);
        config.progress_timeout = Duration::from_secs(3);
        config.cool_down_interval = Duration::from_millis(200);
        let seen = Arc::new(Mutex::new(Seen::default()));
        config.events_listener = Some(Box::new(Listener(Arc::clone(&seen))));
        Self {
            backup: ClusterBackup::launch(config),
            seen,
        }
    }

    fn await_status(&self, what: &str, done: impl Fn(&BackupStatus, &Seen) -> bool) {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let status = self.backup.status();
            let seen = self.seen.lock().unwrap();
            if done(&status, &seen) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "no {what}: {status:?}\nread to {} messages {} snapshots {:?} failures {:?}",
                seen.read_to,
                seen.messages.len(),
                seen.snapshots,
                seen.failures
            );
            drop(seen);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits until the backup's log holds exactly the messages `0..n`.
    fn await_messages(&self, n: usize) {
        self.await_status(&format!("{n} messages"), |_, seen| seen.messages.len() >= n);
        let expected: Vec<Vec<u8>> = (0..n).map(message).collect();
        assert_eq!(self.seen.lock().unwrap().messages, expected);
    }
}

fn send_messages(aeron: &Aeron, cluster: &TestCluster, range: std::ops::Range<usize>) {
    cluster.await_leader();
    let end = range.end;
    let mut client = connect(aeron, cluster);
    send(&mut client, cluster, range);
    let expected: Vec<Vec<u8>> = (0..end).map(message).collect();
    cluster.await_received(&expected, cluster.nodes.iter().flatten().count());
    client.close();
}

fn take_snapshot(cluster: &TestCluster) -> i64 {
    let leader = cluster.await_leader() as usize;
    let node = cluster.nodes[leader].as_ref().unwrap();
    let before = node.status().snapshots.len();
    node.set_control_toggle(ToggleState::Snapshot);
    let deadline = Instant::now() + STEP_TIMEOUT;
    loop {
        let snapshots = node.status().snapshots;
        if snapshots.len() > before {
            return snapshots[before].1;
        }
        assert!(
            Instant::now() < deadline,
            "no snapshot\n{}",
            cluster.describe()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn backup_copies_the_log_and_snapshots_and_follows_them() {
    let _serial = serial();
    let env = Env::new("backup-follow");
    let mut cluster = TestCluster::start(&env);
    let aeron = env.aeron();
    send_messages(&aeron, &cluster, 0..20);
    let first = take_snapshot(&cluster);
    send_messages(&aeron, &cluster, 20..40);

    let dir = env.base.join("backup");
    let mut b = TestBackup::launch(&cluster, &dir, SourceType::Any);
    b.await_messages(40);
    b.await_status("first snapshot", |_, seen| seen.snapshots == [first]);

    // A later query finds the next snapshot; the one held is not copied again.
    let second = take_snapshot(&cluster);
    send_messages(&aeron, &cluster, 40..60);
    b.await_messages(60);
    b.await_status("second snapshot", |_, s| s.snapshots == [first, second]);
    assert_eq!(b.backup.status().errors, Vec::<String>::new());

    // A backup that was stopped continues where its log ends.
    b.backup.close();
    assert_eq!(b.backup.status().state, BackupState::Closed);
    send_messages(&aeron, &cluster, 60..2_060);
    let mut b = TestBackup::launch(&cluster, &dir, SourceType::Any);
    b.await_messages(2_060);
    assert_eq!(b.backup.status().snapshots.len(), 2);
    assert!(b.seen.lock().unwrap().snapshots.is_empty());

    // It goes on with another member when its source stops, and learns the new term.
    let term = b.backup.status().leadership_term_id.unwrap();
    let leader = cluster.await_leader();
    let source = b.backup.status().source_member_id.unwrap();
    cluster.stop(source as usize);
    if source != leader {
        cluster.launch(source as usize, false);
        cluster.await_leader();
        cluster.stop(leader as usize);
    }
    send_messages(&aeron, &cluster, 2_060..2_080);
    b.await_messages(2_080);
    b.await_status("new term", |s, _| s.leadership_term_id > Some(term));
    b.backup.close();
}

#[test]
fn backup_copies_from_the_kind_of_member_it_is_told_to() {
    let _serial = serial();
    let env = Env::new("backup-source");
    let cluster = TestCluster::start(&env);
    send_messages(&env.aeron(), &cluster, 0..5);
    let leader = cluster.await_leader();
    for (name, source_type) in [
        ("leader", SourceType::Leader),
        ("follower", SourceType::Follower),
    ] {
        let mut b = TestBackup::launch(&cluster, &env.base.join(name), source_type);
        b.await_messages(5);
        let source = b.backup.status().source_member_id.unwrap();
        assert_eq!(source == leader, source_type == SourceType::Leader);
        b.backup.close();
    }
}

#[test]
fn a_catch_up_endpoint_without_a_port_is_refused() {
    let config = ClusterBackupConfig::new(
        "localhost:1",
        Path::new("unused"),
        "localhost:0",
        "localhost:0",
    );
    let status = ClusterBackup::launch(config).status();
    assert_eq!(status.state, BackupState::Closed);
    assert!(
        status.errors[0].contains("fixed port"),
        "{:?}",
        status.errors
    );
}
