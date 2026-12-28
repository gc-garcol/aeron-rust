//! End-to-end: the RFQ service on a real 3-member `ClusterNode` cluster (own media drivers and
//! archives, localhost UDP) with real `AeronCluster` clients (task 8; Req 18.4-18.6).

#[path = "../../../test-support/free_port.rs"]
mod ports;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aeron_client::{Aeron, Context};
use aeron_cluster::election::{ElectionConfig, Role};
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};
use aeron_cluster::{ClusteredService, RecordingLog, ToggleState};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use ports::free_port;
use rfq_example::admin::{self, AdminCommand, CorrelationIds};
use rfq_example::protocol::*;
use rfq_example::service::RfqService;

/// The tests start whole clusters; run them one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const ELECTION_TIMEOUT: Duration = Duration::from_millis(500);
const STEP_TIMEOUT: Duration = Duration::from_secs(20);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// The clients' embedded media driver.
struct Env {
    driver: MediaDriver,
    base: PathBuf,
}

impl Env {
    fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!("rfq-e2e-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let aeron_dir = base.join("client-driver");
        let mut props = Properties::new();
        props
            .set(prop::AERON_DIR, aeron_dir.to_str().unwrap())
            .set(prop::THREADING_MODE, "SHARED")
            .set(prop::SHARED_IDLE_STRATEGY, "sleep-ns")
            .set(prop::TERM_BUFFER_LENGTH, "64k")
            .set(prop::IPC_TERM_BUFFER_LENGTH, "64k")
            .set(prop::TERM_BUFFER_SPARSE_FILE, "true")
            .set(prop::PUBLICATION_LINGER_TIMEOUT, "100ms");
        let driver = MediaDriver::launch(DriverConfig::from_properties(&props).unwrap()).unwrap();
        Self { driver, base }
    }

    fn aeron(&self) -> Aeron {
        let mut ctx = Context::new(self.base.join("client-driver"));
        ctx.idle_sleep = Duration::from_millis(1);
        Aeron::connect(ctx).unwrap()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        self.driver.close();
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

/// Three RFQ cluster members on free localhost ports.
struct RfqCluster {
    spec: String,
    ingress: String,
    dirs: Vec<PathBuf>,
    nodes: Vec<Option<ClusterNode>>,
}

impl RfqCluster {
    fn start(env: &Env) -> Self {
        let mut specs = Vec::new();
        let mut ingress = Vec::new();
        for id in 0..3 {
            let p: Vec<u16> = (0..5).map(|_| free_port()).collect();
            specs.push(format!(
                "{id},localhost:{},localhost:{},localhost:{},localhost:{},localhost:{}",
                p[0], p[1], p[2], p[3], p[4]
            ));
            ingress.push(format!("{id}=localhost:{}", p[0]));
        }
        let mut cluster = Self {
            spec: specs.join("|"),
            ingress: ingress.join(","),
            dirs: (0..3)
                .map(|i| env.base.join(format!("member-{i}")))
                .collect(),
            nodes: vec![None, None, None],
        };
        for id in 0..3 {
            cluster.launch(id, true);
        }
        cluster
    }

    fn launch(&mut self, id: usize, fresh: bool) {
        let mut config = ClusterNodeConfig::new(
            id as i32,
            &self.spec,
            &self.dirs[id],
            Arc::new(|member, _| Box::new(RfqService::new(member)) as Box<dyn ClusteredService>),
        );
        config.fresh = fresh;
        let timeout = ELECTION_TIMEOUT.as_nanos() as i64;
        config.election = ElectionConfig {
            election_timeout_ns: timeout,
            election_status_interval_ns: 20_000_000,
            leader_heartbeat_timeout_ns: timeout,
            leader_heartbeat_interval_ns: 50_000_000,
            startup_canvass_timeout_ns: 2 * timeout,
            ..ElectionConfig::default()
        };
        let node = ClusterNode::launch(config);
        self.nodes[id] = Some(node);
    }

    fn stop(&mut self, id: usize) {
        self.nodes[id] = None;
    }

    fn node(&self, id: i32) -> &ClusterNode {
        self.nodes[id as usize].as_ref().expect("running")
    }

    /// Takes a snapshot through the leader's control toggle and waits until every running
    /// member recorded one more snapshot.
    fn snapshot(&self) {
        let before: Vec<usize> = self
            .nodes
            .iter()
            .flatten()
            .map(|n| n.status().snapshots.len())
            .collect();
        self.node(self.await_leader())
            .set_control_toggle(ToggleState::Snapshot);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self
            .nodes
            .iter()
            .flatten()
            .zip(&before)
            .all(|(n, b)| n.status().snapshots.len() > *b)
        {
            assert!(
                Instant::now() < deadline,
                "no snapshot\n{}",
                self.describe()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn leader(&self) -> Option<i32> {
        let leaders: Vec<i32> = self
            .nodes
            .iter()
            .flatten()
            .filter(|n| {
                let s = n.status();
                s.role == Some(Role::Leader) && s.election_state.is_none()
            })
            .map(ClusterNode::member_id)
            .collect();
        (leaders.len() == 1).then(|| leaders[0])
    }

    fn await_leader(&self) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(l) = self.leader() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader\n{}", self.describe());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn describe(&self) -> String {
        self.nodes
            .iter()
            .flatten()
            .map(|n| {
                let s = n.status();
                let mut errors = s.errors.clone();
                errors.dedup();
                format!(
                    "member {}: {:?} {:?} term={} commit={} sessions={} snapshots={} errors={:?}",
                    n.member_id(),
                    s.role,
                    s.election_state,
                    s.leadership_term_id,
                    s.commit_position,
                    s.sessions,
                    s.snapshots.len(),
                    errors.into_iter().take(10).collect::<Vec<_>>()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Drop for RfqCluster {
    fn drop(&mut self) {
        for n in self.nodes.iter_mut() {
            *n = None;
        }
    }
}

/// Everything a client received.
#[derive(Default)]
struct Inbox {
    messages: Vec<Message>,
    new_leaders: Vec<i32>,
}

impl EgressListener for Inbox {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        self.messages
            .push(Message::decode(payload).expect("egress decodes"));
    }

    fn on_new_leader(&mut self, _session: i64, _term: i64, leader: i32, _endpoints: &str) {
        self.new_leaders.push(leader);
    }
}

/// One user at an admin client: parses REPL lines exactly as `rfq_admin` does.
struct User<'a> {
    id: i32,
    client: AeronCluster<'a>,
    inbox: Inbox,
    ids: CorrelationIds,
    /// Correlations of the commands this user sent.
    sent: Vec<Correlation>,
}

impl<'a> User<'a> {
    fn connect(aeron: &'a Aeron, cluster: &RfqCluster, id: i32) -> Self {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ctx = AeronClusterContext {
                ingress_channel: "aeron:udp?term-length=64k".into(),
                ingress_endpoints: Some(cluster.ingress.clone()),
                egress_channel: "aeron:udp?endpoint=localhost:0".into(),
                message_timeout: Duration::from_secs(5),
                keep_alive_interval: Duration::from_millis(200),
                ..Default::default()
            };
            match AeronCluster::connect(aeron, ctx) {
                Ok(client) => {
                    return Self {
                        id,
                        client,
                        inbox: Inbox::default(),
                        ids: CorrelationIds::with_seed(id as u32, 0),
                        sent: Vec::new(),
                    }
                }
                Err(e) => {
                    assert!(
                        Instant::now() < deadline,
                        "connect failed: {e}\n{}",
                        cluster.describe()
                    );
                    std::thread::sleep(Duration::from_millis(200));
                }
            }
        }
    }

    /// Sends a REPL line; returns its correlation.
    fn send(&mut self, line: &str) -> Correlation {
        let correlation = self.ids.next_id();
        let AdminCommand::Send(m) =
            admin::parse_line(line, self.id, now_ms(), correlation.clone()).unwrap()
        else {
            panic!("{line} is not a command")
        };
        let bytes = m.to_bytes().unwrap();
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            match self.client.offer(&bytes) {
                Ok(r) if r.is_success() => break,
                _ => {
                    assert!(Instant::now() < deadline, "cannot send {line}");
                    self.poll();
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        self.sent.push(correlation.clone());
        correlation
    }

    fn poll(&mut self) -> usize {
        self.client.poll_egress(&mut self.inbox)
    }

    /// Polls until a message matching `f` arrives (searching everything received so far).
    fn wait_for(&mut self, what: &str, f: impl Fn(&Message) -> bool) -> Message {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            if let Some(m) = self.inbox.messages.iter().find(|m| f(m)) {
                return m.clone();
            }
            assert!(
                Instant::now() < deadline,
                "user {} never received {what}; got {:#?}",
                self.id,
                self.inbox.messages
            );
            if self.poll() == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// Sends `line` and returns the `(rfq id, result name)` of its confirm, or the result of a
    /// `*Result` reply.
    fn command(&mut self, line: &str) -> (i32, &'static str) {
        let c = self.send(line);
        let m = self.wait_for(&format!("the reply to '{line}'"), |m| {
            correlation_of(m) == Some(&c) && is_reply(m)
        });
        reply_result(&m)
    }

    fn broadcasts(&self) -> Vec<Message> {
        self.inbox
            .messages
            .iter()
            .filter(|m| !is_reply(m))
            .cloned()
            .collect()
    }
}

fn is_reply(m: &Message) -> bool {
    matches!(
        m,
        Message::AddInstrumentResult(_)
            | Message::SetInstrumentEnabledFlagResult(_)
            | Message::InstrumentsList(_)
            | Message::CreateRfqConfirmEvent(_)
            | Message::QuoteRfqConfirmEvent(_)
            | Message::CounterRfqConfirmEvent(_)
            | Message::AcceptRfqConfirmEvent(_)
            | Message::RejectRfqConfirmEvent(_)
            | Message::CancelRfqConfirmEvent(_)
    )
}

fn correlation_of(m: &Message) -> Option<&Correlation> {
    Some(match m {
        Message::AddInstrumentResult(x) => &x.correlation,
        Message::SetInstrumentEnabledFlagResult(x) => &x.correlation,
        Message::InstrumentsList(x) => &x.correlation,
        Message::CreateRfqConfirmEvent(x) => &x.correlation,
        Message::QuoteRfqConfirmEvent(x) => &x.correlation,
        Message::CounterRfqConfirmEvent(x) => &x.correlation,
        Message::AcceptRfqConfirmEvent(x) => &x.correlation,
        Message::RejectRfqConfirmEvent(x) => &x.correlation,
        Message::CancelRfqConfirmEvent(x) => &x.correlation,
        _ => return None,
    })
}

fn reply_result(m: &Message) -> (i32, &'static str) {
    match m {
        Message::AddInstrumentResult(x) => (0, x.result.name()),
        Message::SetInstrumentEnabledFlagResult(x) => (0, x.result.name()),
        Message::InstrumentsList(x) => (x.values.len() as i32, "SUCCESS"),
        Message::CreateRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        Message::QuoteRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        Message::CounterRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        Message::AcceptRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        Message::RejectRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        Message::CancelRfqConfirmEvent(x) => (x.rfq_id, x.result.name()),
        other => panic!("not a reply: {other:?}"),
    }
}

/// Polls both users until each has `n` broadcasts.
fn await_broadcasts(users: &mut [&mut User<'_>], n: usize) {
    let deadline = Instant::now() + STEP_TIMEOUT;
    for u in users.iter_mut() {
        while u.broadcasts().len() < n {
            assert!(
                Instant::now() < deadline,
                "user {} has {:#?}",
                u.id,
                u.broadcasts()
            );
            if u.poll() == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

#[test]
fn happy_path() {
    let _serial = serial();
    let env = Env::new("happy");
    let cluster = RfqCluster::start(&env);
    cluster.await_leader();
    let aeron = env.aeron();
    let mut a = User::connect(&aeron, &cluster, 500);
    let mut b = User::connect(&aeron, &cluster, 501);

    assert_eq!(a.command("instrument-add AAA 10"), (0, "SUCCESS"));
    let list = a.send("instrument-list");
    let reply = a.wait_for("the instrument list", |m| correlation_of(m) == Some(&list));
    let Message::InstrumentsList(l) = reply else {
        panic!("{reply:?}")
    };
    assert_eq!(l.values.len(), 1);
    assert_eq!(l.values[0].cusip.as_str(), "AAA");
    assert_eq!(l.values[0].enabled, BooleanType::True);
    assert_eq!(l.values[0].min_size, 10);

    assert_eq!(a.command("rfq-create AAA 100 buy 60"), (1, "SUCCESS"));
    assert_eq!(b.command("rfq-quote 1 99"), (1, "SUCCESS"));
    assert_eq!(a.command("rfq-counter 1 98"), (1, "SUCCESS"));
    // The price setter cannot accept their own price.
    assert_eq!(a.command("rfq-accept 1"), (-1, "CANNOT_ACCEPT_OWN_PRICE"));
    assert_eq!(b.command("rfq-accept 1"), (1, "SUCCESS"));

    await_broadcasts(&mut [&mut a, &mut b], 4);
    let expected: Vec<Message> = vec![
        RfqCreatedEvent {
            cusip: Cusip::new("AAA").unwrap(),
            expire_time_ms: match &a.broadcasts()[0] {
                Message::RfqCreatedEvent(e) => e.expire_time_ms,
                other => panic!("{other:?}"),
            },
            quantity: 100,
            requester_side: Side::Buy,
            rfq_id: 1,
        }
        .into(),
        RfqQuotedEvent {
            correlation: b.sent[0].clone(),
            rfq_id: 1,
            price: 99,
            requester_user_id: 500,
            responder_user_id: 501,
        }
        .into(),
        RfqCounteredEvent {
            rfq_id: 1,
            price: 98,
        }
        .into(),
        RfqAcceptedEvent {
            rfq_id: 1,
            accepted_by_user_id: 501,
            requester_user_id: 500,
            responder_user_id: 501,
            price: 98,
        }
        .into(),
    ];
    // Both clients see every broadcast, in the same order.
    assert_eq!(a.broadcasts(), expected);
    assert_eq!(b.broadcasts(), expected);
    // Replies go only to the sender.
    for (u, other) in [(&a, &b), (&b, &a)] {
        for m in u.inbox.messages.iter().filter(|m| is_reply(m)) {
            let c = correlation_of(m).unwrap();
            assert!(
                u.sent.contains(c),
                "user {} got a foreign reply {m:?}",
                u.id
            );
            assert!(!other.sent.contains(c));
        }
    }
    a.client.close();
    b.client.close();
}

#[test]
fn expiry_via_cluster_timer() {
    let _serial = serial();
    let env = Env::new("expiry");
    let cluster = RfqCluster::start(&env);
    cluster.await_leader();
    let aeron = env.aeron();
    let mut a = User::connect(&aeron, &cluster, 500);
    let mut b = User::connect(&aeron, &cluster, 501);

    assert_eq!(a.command("instrument-add AAA 10"), (0, "SUCCESS"));
    let created_at = Instant::now();
    assert_eq!(a.command("rfq-create AAA 100 sell 2"), (1, "SUCCESS"));
    let expired: Message = RfqExpiredEvent {
        rfq_id: 1,
        requester_user_id: 500,
        responder_user_id: i32::MIN,
    }
    .into();
    for u in [&mut a, &mut b] {
        u.wait_for("RfqExpiredEvent", |m| *m == expired);
    }
    // Fired by the timer at the deadline, not before.
    assert!(created_at.elapsed() >= Duration::from_millis(1_500));
    assert_eq!(b.command("rfq-quote 1 99"), (-1, "INVALID_TRANSITION"));
    assert_eq!(a.command("rfq-cancel 1"), (-1, "INVALID_TRANSITION"));
    a.client.close();
    b.client.close();
}

#[test]
fn snapshot_and_full_restart() {
    let _serial = serial();
    let env = Env::new("restart");
    let mut cluster = RfqCluster::start(&env);
    cluster.await_leader();
    let aeron = env.aeron();
    let expiry_deadline;
    {
        let mut a = User::connect(&aeron, &cluster, 500);
        let mut b = User::connect(&aeron, &cluster, 501);
        assert_eq!(a.command("instrument-add AAA 10"), (0, "SUCCESS"));
        assert_eq!(a.command("instrument-add BBB 5 false"), (0, "SUCCESS"));
        assert_eq!(a.command("rfq-create AAA 100 buy 120"), (1, "SUCCESS"));
        expiry_deadline = Instant::now() + Duration::from_secs(4);
        assert_eq!(a.command("rfq-create AAA 200 sell 4"), (2, "SUCCESS"));
        assert_eq!(b.command("rfq-quote 1 99"), (1, "SUCCESS"));

        cluster.snapshot();
        a.client.close();
        b.client.close();
    }

    // Stop every member, then restart all of them from their directories.
    for id in 0..3 {
        cluster.stop(id);
    }
    for id in 0..3 {
        cluster.launch(id, false);
    }
    cluster.await_leader();
    // `status().snapshots` lists only this run's snapshots; the persisted ones are in the
    // recording log, which the restart recovered from.
    for dir in &cluster.dirs {
        let log = RecordingLog::open(&dir.join("cluster"), false).unwrap();
        assert!(
            log.get_latest_snapshot(0).is_some(),
            "{} has no service snapshot\n{}",
            dir.display(),
            cluster.describe()
        );
    }

    let mut c = User::connect(&aeron, &cluster, 502);
    let list = c.send("instrument-list");
    let reply = c.wait_for("the instrument list", |m| correlation_of(m) == Some(&list));
    let Message::InstrumentsList(l) = reply else {
        panic!("{reply:?}")
    };
    let got: Vec<(&str, BooleanType, i32)> = l
        .values
        .iter()
        .map(|v| (v.cusip.as_str(), v.enabled, v.min_size))
        .collect();
    assert_eq!(
        got,
        [
            ("AAA", BooleanType::True, 10),
            ("BBB", BooleanType::False, 5)
        ]
    );
    // RFQ 1 kept its responder; the id counter continues.
    assert_eq!(c.command("rfq-quote 1 98"), (-1, "ANOTHER_USER_RESPONDED"));
    let mut a = User::connect(&aeron, &cluster, 500);
    assert_eq!(a.command("rfq-create AAA 100 buy 60"), (3, "SUCCESS"));
    assert_eq!(a.command("rfq-counter 1 97"), (1, "SUCCESS"));

    // RFQ 2's timer was pending at the snapshot; it still expires after the restart.
    while Instant::now() < expiry_deadline + Duration::from_millis(500) {
        a.poll();
        c.poll();
        std::thread::sleep(Duration::from_millis(5));
    }
    let deadline = Instant::now() + STEP_TIMEOUT;
    loop {
        match c.command("rfq-quote 2 50") {
            (-1, "INVALID_TRANSITION") => break,
            other => {
                assert_ne!(other.1, "SUCCESS", "RFQ 2 did not expire");
                assert!(Instant::now() < deadline, "{other:?}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
    a.client.close();
    c.client.close();
}

impl User<'_> {
    /// Polls until the client has been told about `leader`.
    fn await_new_leader(&mut self, leader: i32, cluster: &RfqCluster) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.inbox.new_leaders.contains(&leader) {
            assert!(
                Instant::now() < deadline,
                "user {} not told about leader {leader}: {:?}\n{}",
                self.id,
                self.inbox.new_leaders,
                cluster.describe()
            );
            if self.poll() == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

#[test]
fn leader_failover_keeps_state() {
    let _serial = serial();
    let env = Env::new("failover");
    let mut cluster = RfqCluster::start(&env);
    let leader = cluster.await_leader();
    let aeron = env.aeron();
    let mut a = User::connect(&aeron, &cluster, 500);
    let mut b = User::connect(&aeron, &cluster, 501);

    assert_eq!(a.command("instrument-add AAA 10"), (0, "SUCCESS"));
    assert_eq!(a.command("rfq-create AAA 100 buy 120"), (1, "SUCCESS"));
    assert_eq!(b.command("rfq-quote 1 99"), (1, "SUCCESS"));
    await_broadcasts(&mut [&mut a, &mut b], 2);

    // Stop the leader mid-negotiation.
    cluster.stop(leader as usize);
    let new_leader = cluster.await_leader();
    assert_ne!(new_leader, leader);
    a.await_new_leader(new_leader, &cluster);
    b.await_new_leader(new_leader, &cluster);

    // The new leader has the replicated state: same responder, same price setter.
    assert_eq!(a.command("rfq-accept 1"), (1, "SUCCESS"));
    // Quote checks the responder before the state, so it still sees 501 as the responder...
    assert_eq!(b.command("rfq-quote 1 1"), (-1, "ANOTHER_USER_RESPONDED"));
    // ...and the RFQ is ACCEPTED, so negotiation is over.
    assert_eq!(b.command("rfq-counter 1 1"), (-1, "INVALID_TRANSITION"));
    // The id counter survived too.
    assert_eq!(b.command("rfq-create AAA 10 sell 60"), (2, "SUCCESS"));

    await_broadcasts(&mut [&mut a, &mut b], 4);
    let tail: Vec<Message> = vec![RfqAcceptedEvent {
        rfq_id: 1,
        accepted_by_user_id: 500,
        requester_user_id: 500,
        responder_user_id: 501,
        price: 99,
    }
    .into()];
    for u in [&a, &b] {
        let got = u.broadcasts();
        assert_eq!(got[2..3], tail[..], "user {}: {got:#?}", u.id);
        assert!(matches!(&got[3], Message::RfqCreatedEvent(e) if e.rfq_id == 2));
    }
    assert_eq!(a.broadcasts(), b.broadcasts());
    a.client.close();
    b.client.close();
}

/// What `curl` gets: the status code and the body.
fn curl(address: std::net::SocketAddr, request: &str, body: &str) -> (String, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    let request = format!(
        "{request} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head[9..12].to_string(), body.trim_end().to_string())
}

#[test]
fn commands_over_http() {
    let _serial = serial();
    let env = Env::new("http");
    let cluster = RfqCluster::start(&env);
    cluster.await_leader();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (ingress, stopped) = (cluster.ingress.clone(), Arc::clone(&stop));
    let client =
        std::thread::spawn(move || rfq_example::http_client::run(listener, &ingress, &stopped));
    // The client takes requests once it is connected.
    let events = Instant::now() + STEP_TIMEOUT;
    while curl(address, "GET /events", "").0 != "200" {
        assert!(Instant::now() < events, "not connected");
    }

    for (user, line, code, answer) in [
        (
            500,
            "instrument-add AAA 10",
            "200",
            "add instrument: SUCCESS",
        ),
        (
            500,
            "instrument-list",
            "200",
            "instruments: AAA (enabled, min 10)",
        ),
        (500, "rfq-create AAA 100 buy", "200", "create RFQ 1: ok"),
        (
            500,
            "rfq-create AAA 5 buy",
            "409",
            "create RFQ failed: INSTRUMENT_MIN_SIZE_NOT_MET",
        ),
        (501, "rfq-quote 1 99", "200", "quote RFQ 1: ok"),
        (500, "rfq-accept 1", "200", "accept RFQ 1: ok"),
        (
            500,
            "rfq-accept",
            "400",
            "missing <rfq-id>\nusage: rfq-accept <rfq-id>",
        ),
    ] {
        let got = curl(address, &format!("POST /commands?user={user}"), line);
        assert_eq!(got, (code.into(), answer.into()), "{line}");
    }
    let last = "RFQ 1 accepted at 99 by user 500 (requester 500, responder 501)";
    let deadline = Instant::now() + STEP_TIMEOUT;
    while !curl(address, "GET /events", "").1.ends_with(last) {
        assert!(Instant::now() < deadline, "no event");
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Release);
    client.join().unwrap().unwrap();
}
