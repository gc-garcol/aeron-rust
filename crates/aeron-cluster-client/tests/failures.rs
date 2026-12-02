//! `AeronCluster` connect timeout, authentication rejection and leader switch
//! (Req 26.1, 26.3, 26.6).

mod common;

use std::time::{Duration, Instant};

use aeron_cluster_client::{AeronCluster, AeronClusterContext, ClusterClientError, EgressListener};
use common::{Env, TestCluster, INGRESS_CHANNEL};

#[derive(Default)]
struct Listener {
    messages: Vec<Vec<u8>>,
    new_leaders: Vec<(i64, i32)>,
}

impl EgressListener for Listener {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        self.messages.push(payload.to_vec());
    }
    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        self.new_leaders.push((term, leader));
    }
}

fn context(endpoints: String, timeout: Duration) -> AeronClusterContext {
    AeronClusterContext {
        ingress_channel: INGRESS_CHANNEL.into(),
        ingress_endpoints: Some(endpoints),
        egress_channel: "aeron:udp?endpoint=localhost:0".into(),
        message_timeout: timeout,
        keep_alive_interval: Duration::from_millis(200),
        ..Default::default()
    }
}

#[test]
fn connect_times_out_without_a_cluster() {
    let env = Env::new("timeout");
    let aeron = env.client();
    let start = Instant::now();
    let result = AeronCluster::connect(
        &aeron,
        context(
            "0=localhost:20410,1=localhost:20411".into(),
            Duration::from_millis(500),
        ),
    );
    let elapsed = start.elapsed();
    match result {
        Err(ClusterClientError::Timeout(m)) => assert!(m.contains("connect timeout"), "{m}"),
        other => panic!("{other:?}"),
    }
    assert!(elapsed >= Duration::from_millis(500));
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

#[test]
fn rejected_credentials_return_the_cluster_message() {
    let env = Env::new("reject");
    let cluster = TestCluster::start(&env, 20420, true);
    let aeron = env.client();
    let result = AeronCluster::connect(
        &aeron,
        context(cluster.ingress_endpoints(), Duration::from_secs(10)),
    )
    .map(|c| c.cluster_session_id());
    match result {
        Err(ClusterClientError::AuthenticationRejected(m)) => {
            assert_eq!(m, aeron_cluster::consensus_module::SESSION_REJECTED_MSG)
        }
        other => panic!("{other:?}"),
    }
}

/// Offers `payload` until its echo arrives.
fn echo(client: &mut AeronCluster<'_>, listener: &mut Listener, payload: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last_offer = Instant::now() - Duration::from_secs(1);
    while !listener.messages.iter().any(|m| m == payload) {
        assert!(Instant::now() < deadline, "no echo of {payload:?}");
        if last_offer.elapsed() > Duration::from_millis(250) {
            let _ = client.offer(payload);
            last_offer = Instant::now();
        }
        client.poll_egress(listener);
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn switches_ingress_to_a_new_leader() {
    let env = Env::new("leader-switch");
    let cluster = TestCluster::start(&env, 20430, false);
    let aeron = env.client();
    let mut client = AeronCluster::connect(
        &aeron,
        context(cluster.ingress_endpoints(), Duration::from_secs(10)),
    )
    .unwrap();
    let mut listener = Listener::default();
    echo(&mut client, &mut listener, b"before");
    let old_leader = client.leader_member_id();
    let old_term = client.leadership_term_id();

    cluster.crash_leader();
    let deadline = Instant::now() + Duration::from_secs(30);
    while listener.new_leaders.is_empty() {
        assert!(Instant::now() < deadline, "no NewLeaderEvent");
        client.poll_egress(&mut listener);
        std::thread::sleep(Duration::from_millis(1));
    }
    let (term, leader) = listener.new_leaders[0];
    assert_ne!(leader, old_leader);
    assert!(term > old_term);
    assert_eq!(client.leader_member_id(), leader);
    assert_eq!(client.leadership_term_id(), term);
    let endpoint = &client.ingress_endpoints()[&leader];
    assert!(client
        .ingress_publication()
        .channel()
        .contains(endpoint.as_str()));

    // Ingress now reaches the new leader, in the new term.
    echo(&mut client, &mut listener, b"after");
}
