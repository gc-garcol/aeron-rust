//! What a running member tells about itself for a dashboard (core-dashboard).

mod common;

use std::time::{Duration, Instant};

use aeron_cluster::node::NodeDetails;
use aeron_cluster::ToggleState;
use common::{connect, message, send, serial, Env, TestCluster};

fn await_details(
    cluster: &TestCluster,
    id: usize,
    what: &str,
    done: impl Fn(&NodeDetails) -> bool,
) -> NodeDetails {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let details = cluster.nodes[id].as_ref().unwrap().details();
        if done(&details) {
            return details;
        }
        assert!(Instant::now() < deadline, "{what}: {details:#?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn members_report_progress_sessions_terms_and_snapshots() {
    let _serial = serial();
    let env = Env::new("details");
    let mut cluster = TestCluster::start(&env);
    let aeron = env.aeron();
    let leader = cluster.await_leader() as usize;
    let mut client = connect(&aeron, &cluster);
    send(&mut client, &cluster, 0..20);
    let sent: Vec<Vec<u8>> = (0..20).map(message).collect();
    cluster.await_received(&sent, 3);

    let d = await_details(&cluster, leader, "followers have the log", |d| {
        d.sessions.len() == 1
            && d.members.len() == 3
            && d.members.iter().all(|m| {
                m.progress
                    .is_some_and(|p| p.behind == 0 && p.log_position > 0)
            })
    });
    assert_eq!(d.sessions[0].id, client.cluster_session_id());
    assert!(d.sessions[0].response_channel.starts_with("aeron:udp"));
    let term = d.terms.last().expect("a term");
    assert_eq!(term.end_log_position, None);
    assert!(d.started_ms <= d.updated_ms && d.started_ms > 0);
    assert!(d.max_cycle_ns > 0);
    assert_eq!(d.settings.service_count, 1);

    // Only the leader knows the progress of the others.
    let follower = (leader + 1) % 3;
    let of_follower = await_details(&cluster, follower, "a follower", |d| d.sessions.len() == 1);
    assert!(of_follower.members.iter().all(|m| m.progress.is_none()));
    assert_eq!(of_follower.sessions[0].id, d.sessions[0].id);

    let monitor = cluster.nodes[leader].as_ref().unwrap().monitor();
    monitor.set_control_toggle(ToggleState::Snapshot);
    for id in 0..3 {
        await_details(&cluster, id, "snapshot", |d| d.snapshots.len() == 1);
    }

    // A follower that is gone falls behind, and is not heard of any more.
    cluster.stop(follower);
    send(&mut client, &cluster, 20..40);
    let d = await_details(&cluster, leader, "one is behind", |d| {
        d.members[follower].progress.is_some_and(|p| p.behind > 0)
    });
    let heard = d.members[follower].progress.unwrap().last_heard_ms;
    assert!(heard > d.started_ms && heard <= d.updated_ms);

    // The monitor outlives the node.
    client.close();
    cluster.stop(leader);
    cluster.launch(follower, false);
    let last_member = 3 - leader - follower;
    await_details(&cluster, last_member, "a new term", |d| d.terms.len() == 2);

    // The next leader does not know how far the old one is.
    let new_leader = cluster.await_leader() as usize;
    let d = await_details(&cluster, new_leader, "progress of the other", |d| {
        d.members
            .iter()
            .filter(|m| m.id != leader as i32)
            .all(|m| m.progress.is_some())
    });
    assert_eq!(d.members[leader].progress, None);
    let last = monitor.details().updated_ms;
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(monitor.details().updated_ms, last);
}
