//! Members of a running 3-member cluster are stopped and started again, repeatedly, while a
//! client keeps sending (cluster-node-restart, Req 1, 5).

mod common;

use std::time::Duration;

use aeron_cluster_client::{AeronCluster, AeronClusterContext};
use common::{connect, message, send, serial, Env, TestCluster};

/// Restarts a member twice: messages are sent while it is down, after it is back and, with a
/// large backlog, while it catches up. Every service must end up with the same messages.
fn restart_twice(name: &str, victim: impl Fn(i32) -> usize) {
    /// Sent while the member is down: more than one duty cycle of the follower replicates.
    const BACKLOG: usize = 2_000;
    let _serial = serial();
    let env = Env::new(name);
    let mut cluster = TestCluster::start(&env);
    let aeron = env.aeron();
    let mut sent = 0;
    let mut send_more = |cluster: &TestCluster, n: usize| {
        cluster.await_leader();
        let mut client = connect(&aeron, cluster);
        send(&mut client, cluster, sent..sent + n);
        sent += n;
        let expected: Vec<Vec<u8>> = (0..sent).map(message).collect();
        let running = cluster.nodes.iter().flatten().count();
        cluster.await_received(&expected, running);
        client.close();
    };
    send_more(&cluster, 20);
    for _ in 0..2 {
        let id = victim(cluster.await_leader());
        cluster.stop(id);
        send_more(&cluster, BACKLOG);
        cluster.launch(id, false);
        send_more(&cluster, 20);
        // The restarted member rejoined at the first attempt.
        let errors = cluster.nodes[id].as_ref().unwrap().status().errors;
        assert_eq!(errors, Vec::<String>::new(), "{}", cluster.describe());
    }
}

#[test]
fn follower_restarts_while_the_cluster_runs() {
    restart_twice("follower", |leader| (leader as usize + 1) % 3);
}

#[test]
fn leader_restarts_while_the_cluster_runs() {
    restart_twice("leader", |leader| leader as usize);
}

/// A client that connects during an election is redirected by every member; it must ask again
/// and reach the new leader within one connect call.
#[test]
fn client_connects_during_an_election() {
    let _serial = serial();
    let env = Env::new("connect-election");
    let mut cluster = TestCluster::start(&env);
    let aeron = env.aeron();
    let old_leader = cluster.await_leader();
    cluster.stop(old_leader as usize);
    let ctx = AeronClusterContext {
        ingress_channel: "aeron:udp?term-length=64k".into(),
        ingress_endpoints: Some(cluster.ingress.clone()),
        egress_channel: "aeron:udp?endpoint=localhost:0".into(),
        message_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let client = AeronCluster::connect(&aeron, ctx)
        .unwrap_or_else(|e| panic!("connect failed: {e}\n{}", cluster.describe()));
    assert_ne!(client.leader_member_id(), old_leader);
    // Asking again must not leave a second session behind.
    std::thread::sleep(Duration::from_millis(500));
    let leader = cluster.await_leader() as usize;
    let status = cluster.nodes[leader].as_ref().unwrap().status();
    assert_eq!(status.sessions, 1, "{}", cluster.describe());
}
