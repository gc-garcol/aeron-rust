//! Consensus messages between three members over UDP through a Rust driver (Req 22.2).

use std::net::UdpSocket;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster::consensus::{
    AeronConsensusAdapter, AeronConsensusTransport, CONSENSUS_STREAM_ID_DEFAULT,
};
use aeron_cluster::{ClusterMember, ConsensusMessage, ConsensusPublisher};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn members_exchange_consensus_messages() {
    let dir = std::env::temp_dir().join(format!("aeron-consensus-udp-{}", std::process::id()));
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, dir.to_str().unwrap())
        .set(prop::THREADING_MODE, "SHARED")
        .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
        .set(prop::TERM_BUFFER_SPARSE_FILE, "true");
    let mut driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
    let mut ctx = Context::new(&dir);
    ctx.idle_sleep = Duration::from_millis(1);
    let aeron = Aeron::connect(ctx).unwrap();

    let config = (0..3)
        .map(|id| {
            format!(
                "{id},localhost:{},localhost:{},localhost:{},localhost:{},localhost:{}",
                free_port(),
                free_port(),
                free_port(),
                free_port(),
                free_port()
            )
        })
        .collect::<Vec<_>>()
        .join("|");
    let mut members = ClusterMember::parse(&config).unwrap();
    let template = "aeron:udp?term-length=64k";
    let adapters: Vec<AeronConsensusAdapter> = members
        .iter()
        .map(|m| {
            AeronConsensusAdapter::subscribe(&aeron, m, template, CONSENSUS_STREAM_ID_DEFAULT)
                .unwrap()
        })
        .collect();
    let mut transport = AeronConsensusTransport::connect(
        &aeron,
        &mut members,
        0,
        template,
        CONSENSUS_STREAM_ID_DEFAULT,
        true,
    )
    .unwrap();
    assert!(members[1]
        .consensus_channel
        .as_deref()
        .unwrap()
        .contains(&members[1].consensus_endpoint));
    let deadline = Instant::now() + Duration::from_secs(10);
    while ![1, 2]
        .iter()
        .all(|id| transport.publication(*id).unwrap().is_connected())
    {
        assert!(
            Instant::now() < deadline,
            "consensus publications not connected"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    let publisher = ConsensusPublisher;
    for to in [1, 2] {
        assert!(publisher.request_vote(&mut transport, to, 3, 4096, 4, 0));
        assert!(publisher.commit_position(&mut transport, to, 4, 8192, 0));
    }
    for adapter in &adapters[1..] {
        let mut received = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.len() < 2 {
            assert!(Instant::now() < deadline, "received {received:?}");
            adapter.poll(10, |m| received.push(m));
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(&received[0], ConsensusMessage::RequestVote(r)
            if r.candidate_term_id == 4 && r.log_position == 4096 && r.candidate_member_id == 0));
        assert!(matches!(&received[1], ConsensusMessage::CommitPosition(c)
            if c.log_position == 8192 && c.leader_member_id == 0));
    }
    drop(transport);
    drop(adapters);
    drop(aeron);
    driver.close();
    let _ = std::fs::remove_dir_all(&dir);
}
