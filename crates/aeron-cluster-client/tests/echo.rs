//! `AeronCluster` connect, offer / try_claim, egress and keepalive against a running cluster
//! (Req 26.1, 26.2, 26.4).

mod common;

use std::time::{Duration, Instant};

use aeron_cluster_client::{
    AeronCluster, AeronClusterContext, EgressListener, TryClaim, SESSION_HEADER_LENGTH,
};
use common::{Env, TestCluster, INGRESS_CHANNEL};

#[derive(Default)]
struct Collect {
    messages: Vec<Vec<u8>>,
}

impl EgressListener for Collect {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        self.messages.push(payload.to_vec());
    }
}

pub fn context(cluster: &TestCluster) -> AeronClusterContext {
    AeronClusterContext {
        ingress_channel: INGRESS_CHANNEL.into(),
        ingress_endpoints: Some(cluster.ingress_endpoints()),
        egress_channel: "aeron:udp?endpoint=localhost:0".into(),
        message_timeout: Duration::from_secs(10),
        ..Default::default()
    }
}

#[test]
fn connects_and_echoes_through_the_cluster() {
    let env = Env::new("echo");
    let cluster = TestCluster::start(&env, 20310, false);
    let aeron = env.client();
    let mut client = AeronCluster::connect(&aeron, context(&cluster)).unwrap();
    assert!(client.cluster_session_id() > 0);
    assert_eq!(client.leader_member_id(), cluster.leader());
    assert!(client.leadership_term_id() >= 0);
    assert_eq!(client.ingress_endpoints().len(), 3);

    let mut egress = Collect::default();
    let mut expected = Vec::new();
    for i in 0..50u32 {
        let payload = format!("hello-{i}").into_bytes();
        if i % 2 == 0 {
            while !client.offer(&payload).unwrap().is_success() {
                client.poll_egress(&mut egress);
            }
        } else {
            loop {
                match client.try_claim(payload.len()).unwrap() {
                    TryClaim::Claimed { mut claim, .. } => {
                        claim.put_bytes(SESSION_HEADER_LENGTH, &payload);
                        claim.commit();
                        break;
                    }
                    TryClaim::NotClaimed(_) => {
                        client.poll_egress(&mut egress);
                    }
                }
            }
        }
        expected.push(payload);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    while egress.messages.len() < expected.len() {
        assert!(
            Instant::now() < deadline,
            "echoes: {}",
            egress.messages.len()
        );
        client.poll_egress(&mut egress);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(egress.messages, expected);

    // SessionKeepAlive is sent while open; nothing is sent once closed.
    assert!(client.send_keep_alive());
    client.close();
    assert!(client.is_closed());
    assert!(client.offer(b"x").is_err());
    assert!(!client.send_keep_alive());
}
