//! Election state machine on in-memory members (Req 22.1, 22.3, 22.4, 22.6): a small
//! lock-step harness delivering every message in order.

use std::collections::VecDeque;

use aeron_cluster::cluster_member::{ClusterMember, NULL_POSITION};
use aeron_cluster::consensus::{ConsensusMessage, ConsensusTransport};
use aeron_cluster::election::{
    is_leader_heartbeat_timeout, Election, ElectionConfig, ElectionHost, ElectionIo, ElectionState,
    FollowerJoin, ReplicationStatus, Role, TermEntry,
};

/// Messages in flight: `(to, bytes)`; members listed in `down` drop everything.
#[derive(Default)]
struct Net {
    queue: VecDeque<(i32, i32, Vec<u8>)>,
    down: Vec<i32>,
}

struct Outbox<'a> {
    from: i32,
    net: &'a mut Net,
}

impl ConsensusTransport for Outbox<'_> {
    fn send(&mut self, member_id: i32, bytes: &[u8]) -> bool {
        if !self.net.down.contains(&self.from) {
            self.net
                .queue
                .push_back((self.from, member_id, bytes.to_vec()));
        }
        true
    }
}

/// A consensus module stub with an empty log at position 0.
struct Host {
    role: Role,
    candidate_term_id: i64,
    log_session_id: i32,
    next_session_id: i32,
    time_of_last_leader_update_ns: i64,
    completed: Option<(i64, i32)>,
    has_subscription: bool,
    terms: Vec<i64>,
    seed: u64,
}

impl Host {
    fn new(seed: u64) -> Self {
        Self {
            role: Role::Follower,
            candidate_term_id: -1,
            log_session_id: -1,
            next_session_id: 100 + seed as i32 * 10,
            time_of_last_leader_update_ns: 0,
            completed: None,
            has_subscription: false,
            terms: Vec::new(),
            seed,
        }
    }
}

impl ElectionHost for Host {
    fn role(&self) -> Role {
        self.role
    }
    fn set_role(&mut self, role: Role) {
        self.role = role;
    }
    fn time_of_last_leader_update_ns(&self) -> i64 {
        self.time_of_last_leader_update_ns
    }
    fn commit_position(&self) -> i64 {
        0
    }
    fn prepare_for_new_leadership(&mut self, _: i64, _: i64) -> i64 {
        self.has_subscription = false;
        NULL_POSITION
    }
    fn add_log_publication(&mut self, _: i64) -> i32 {
        self.next_session_id += 1;
        self.log_session_id = self.next_session_id;
        self.log_session_id
    }
    fn log_recording_id(&self) -> i64 {
        7
    }
    fn start_log_replay(&mut self, _: i64, _: i64) {}
    fn poll_log_replay(&mut self) -> (usize, Option<i64>) {
        (1, Some(0))
    }
    fn stop_log_replay(&mut self) {}
    fn join_log_as_leader(&mut self, _: i64, _: i64, _: i32, _: bool) {}
    fn update_leader_position(
        &mut self,
        _: &mut [ClusterMember],
        _: &mut dyn ConsensusTransport,
        _: i64,
        _: i64,
        _: i64,
        _: i64,
    ) -> usize {
        0
    }
    fn append_new_leadership_term_event(&mut self, _: i64) -> bool {
        true
    }
    fn election_complete(&mut self, term: i64, _: i64, leader: i32, _: i32, now_ns: i64) {
        self.completed = Some((term, leader));
        self.time_of_last_leader_update_ns = now_ns;
    }
    fn start_log_replication(&mut self, _: &ClusterMember, _: i64, _: i64, _: i64) {}
    fn poll_log_replication(&mut self, _: i64) -> ReplicationStatus {
        ReplicationStatus {
            work: 0,
            position: 0,
            done: true,
        }
    }
    fn stop_log_replication(&mut self) {}
    fn add_follower_log_subscription(&mut self, _: i32, _: bool, _: &ClusterMember, _: i64) {
        self.has_subscription = true;
    }
    fn has_follower_log_subscription(&self) -> bool {
        self.has_subscription
    }
    fn close_follower_log_subscription(&mut self) {
        self.has_subscription = false;
    }
    fn resolved_catchup_endpoint(&mut self, configured: &str) -> Option<String> {
        Some(configured.to_string())
    }
    fn catchup_initiated(&mut self, _: i64) {}
    fn try_join_log_as_follower(&mut self, _: i32, _: bool, _: i64) -> FollowerJoin {
        FollowerJoin::Joined { join_position: 0 }
    }
    fn catchup_poll(
        &mut self,
        _: &mut dyn ConsensusTransport,
        _: i32,
        _: i64,
        _: i64,
        _: i64,
    ) -> Result<usize, String> {
        Ok(0)
    }
    fn is_catchup_near_live(&self, _: i64) -> bool {
        true
    }
    fn has_live_log_destination(&self) -> bool {
        false
    }
    fn add_live_log_destination(&mut self) {}
    fn has_catchup_log_destination(&self) -> bool {
        false
    }
    fn is_taking_snapshot(&self) -> bool {
        false
    }
    fn stop_all_catchups(&mut self) {}
    fn truncate_log_entry(&mut self, _: i64, _: i64) {}
    fn track_catchup_completion(
        &mut self,
        _: &mut ClusterMember,
        _: &mut dyn ConsensusTransport,
        _: i64,
        _: u8,
    ) {
    }
    fn candidate_term_id(&self) -> i64 {
        self.candidate_term_id
    }
    fn propose_max_candidate_term_id(&mut self, id: i64, _: i64) -> i64 {
        self.candidate_term_id = self.candidate_term_id.max(id);
        self.candidate_term_id
    }
    fn update_candidate_term_id(&mut self, id: i64, _: i64) {
        self.candidate_term_id = id;
    }
    fn ensure_recording_log_coherent(
        &mut self,
        _: i64,
        _: i64,
        _: i64,
        term: i64,
        _: i64,
        _: i64,
        _: i64,
    ) -> Result<(), String> {
        if !self.terms.contains(&term) {
            self.terms.push(term);
        }
        Ok(())
    }
    fn find_term_entry(&self, term: i64) -> Option<TermEntry> {
        self.terms.contains(&term).then_some(TermEntry {
            leadership_term_id: term,
            term_base_log_position: 0,
            log_position: NULL_POSITION,
        })
    }
    fn random(&mut self) -> f64 {
        // Distinct nomination delays per member keep the test deterministic.
        (self.seed as f64 * 0.3) % 1.0
    }
}

struct Node {
    election: Election,
    members: Vec<ClusterMember>,
    host: Host,
}

fn members(n: usize) -> Vec<ClusterMember> {
    let config = (0..n)
        .map(|i| format!("{i},in:{i},con:{i},log:{i},catch:{i},arc:{i}"))
        .collect::<Vec<_>>()
        .join("|");
    ClusterMember::parse(&config).unwrap()
}

fn config() -> ElectionConfig {
    ElectionConfig {
        startup_canvass_timeout_ns: 2_000_000_000,
        ..ElectionConfig::default()
    }
}

fn nodes(n: usize, leadership_term_id: i64) -> Vec<Node> {
    (0..n)
        .map(|i| Node {
            election: Election::new(config(), true, -1, leadership_term_id, 0, 0, 0, i as i32, 0),
            members: members(n),
            host: Host::new(i as u64),
        })
        .collect()
}

/// Runs every node and delivers all messages each 10 ms step until all elections closed.
fn run(nodes: &mut [Node], net: &mut Net, start_ns: i64, max_steps: usize) -> i64 {
    let mut now = start_ns;
    for _ in 0..max_steps {
        for node in nodes.iter_mut() {
            if net.down.contains(&node.election.this_member_id()) {
                continue;
            }
            let id = node.election.this_member_id();
            let mut out = Outbox { from: id, net };
            let mut io = ElectionIo {
                members: &mut node.members,
                transport: &mut out,
                host: &mut node.host,
            };
            let _ = node.election.do_work(&mut io, now);
        }
        while let Some((from, to, bytes)) = net.queue.pop_front() {
            if net.down.contains(&to) || net.down.contains(&from) {
                continue;
            }
            let node = nodes
                .iter_mut()
                .find(|n| n.election.this_member_id() == to)
                .unwrap();
            let message = ConsensusMessage::decode(&bytes).unwrap();
            let mut pending = VecDeque::new();
            {
                let mut out_net = Net {
                    queue: VecDeque::new(),
                    down: net.down.clone(),
                };
                let mut out = Outbox {
                    from: to,
                    net: &mut out_net,
                };
                let mut io = ElectionIo {
                    members: &mut node.members,
                    transport: &mut out,
                    host: &mut node.host,
                };
                let _ = node.election.on_message(&mut io, &message, now);
                pending.append(&mut out_net.queue);
            }
            net.queue.append(&mut pending);
        }
        if nodes
            .iter()
            .filter(|n| !net.down.contains(&n.election.this_member_id()))
            .all(|n| n.election.state() == ElectionState::Closed)
        {
            return now;
        }
        now += 10_000_000;
    }
    panic!(
        "elections did not complete: {:?}",
        nodes
            .iter()
            .map(|n| (n.election.state(), n.election.transitions.last().cloned()))
            .collect::<Vec<_>>()
    );
}

fn leaders(nodes: &[Node]) -> Vec<(i32, i64)> {
    nodes
        .iter()
        .filter(|n| n.host.role == Role::Leader)
        .map(|n| (n.election.this_member_id(), n.election.leadership_term_id()))
        .collect()
}

#[test]
fn three_members_elect_one_leader() {
    let mut nodes = nodes(3, -1);
    let mut net = Net::default();
    run(&mut nodes, &mut net, 0, 1_000);
    let leaders = leaders(&nodes);
    assert_eq!(leaders.len(), 1, "{leaders:?}");
    let (leader_id, term) = leaders[0];
    assert_eq!(term, 0, "first term after -1");
    for node in &nodes {
        assert_eq!(node.host.completed, Some((term, leader_id)));
        assert_eq!(node.election.leader_member_id(), Some(leader_id));
    }
    // The leader went through the upstream leader states, followers through the follower states.
    let leader = nodes
        .iter()
        .find(|n| n.election.this_member_id() == leader_id)
        .unwrap();
    let states: Vec<ElectionState> = leader.election.transitions.iter().map(|t| t.1).collect();
    assert_eq!(
        states,
        vec![
            ElectionState::Canvass,
            ElectionState::Nominate,
            ElectionState::CandidateBallot,
            ElectionState::LeaderLogReplication,
            ElectionState::LeaderReplay,
            ElectionState::LeaderInit,
            ElectionState::LeaderReady,
            ElectionState::Closed
        ]
    );
    let follower = nodes
        .iter()
        .find(|n| n.election.this_member_id() != leader_id)
        .unwrap();
    let states: Vec<ElectionState> = follower.election.transitions.iter().map(|t| t.1).collect();
    assert!(
        states.ends_with(&[
            ElectionState::FollowerReplay,
            ElectionState::FollowerLogInit,
            ElectionState::FollowerLogAwait,
            ElectionState::FollowerReady,
            ElectionState::Closed
        ]),
        "{states:?}"
    );
}

#[test]
fn leader_loss_triggers_a_new_election_with_a_higher_term() {
    let mut nodes = nodes(3, -1);
    let mut net = Net::default();
    let now = run(&mut nodes, &mut net, 0, 1_000);
    let (old_leader, old_term) = leaders(&nodes)[0];

    // The leader goes silent; followers notice after the heartbeat timeout (Req 22.3).
    net.down.push(old_leader);
    let timeout = config().leader_heartbeat_timeout_ns;
    let later = now + timeout;
    for node in nodes
        .iter_mut()
        .filter(|n| n.election.this_member_id() != old_leader)
    {
        let last = node.host.time_of_last_leader_update_ns;
        assert!(!is_leader_heartbeat_timeout(
            last,
            last + timeout - 1,
            timeout
        ));
        assert!(is_leader_heartbeat_timeout(last, last + timeout, timeout));
        assert!(is_leader_heartbeat_timeout(last, later, timeout));
        let id = node.election.this_member_id();
        node.election = Election::new(config(), false, -1, old_term, 0, 0, 0, id, later);
        node.host.completed = None;
    }
    run(&mut nodes, &mut net, later, 2_000);
    let live: Vec<&Node> = nodes
        .iter()
        .filter(|n| n.election.this_member_id() != old_leader)
        .collect();
    let new_leaders: Vec<(i32, i64)> = live
        .iter()
        .filter(|n| n.host.role == Role::Leader)
        .map(|n| (n.election.this_member_id(), n.election.leadership_term_id()))
        .collect();
    assert_eq!(new_leaders.len(), 1, "{new_leaders:?}");
    let (new_leader, new_term) = new_leaders[0];
    assert_ne!(new_leader, old_leader);
    assert!(
        new_term > old_term,
        "term {new_term} after {old_term} (Req 22.6)"
    );
    for node in live {
        assert_eq!(node.host.completed, Some((new_term, new_leader)));
    }
}

#[test]
fn single_member_becomes_leader_immediately() {
    let mut nodes = nodes(1, 4);
    let mut net = Net::default();
    run(&mut nodes, &mut net, 0, 100);
    assert_eq!(leaders(&nodes), vec![(0, 5)]);
    assert_eq!(
        nodes[0].election.transitions[0].1,
        ElectionState::LeaderLogReplication
    );
}

#[test]
fn votes_are_refused_for_stale_terms_and_less_recent_logs() {
    let mut nodes = nodes(3, 3);
    let mut net = Net::default();
    // Move member 1 into CANVASS.
    {
        let node = &mut nodes[1];
        let mut out = Outbox {
            from: 1,
            net: &mut net,
        };
        let mut io = ElectionIo {
            members: &mut node.members,
            transport: &mut out,
            host: &mut node.host,
        };
        node.election.do_work(&mut io, 0).unwrap();
        assert_eq!(node.election.state(), ElectionState::Canvass);
        net.queue.clear();
        let mut out = Outbox {
            from: 1,
            net: &mut net,
        };
        let mut io = ElectionIo {
            members: &mut node.members,
            transport: &mut out,
            host: &mut node.host,
        };
        // Candidate term not above ours: refused.
        node.election.on_request_vote(&mut io, 3, 0, 3, 0, 0);
        // A less recent log (older log term): refused even for a newer candidate term.
        node.election.on_request_vote(&mut io, 2, 0, 9, 2, 0);
        // A newer term with an equal log: granted, and we become a follower voter.
        node.election.on_request_vote(&mut io, 3, 0, 10, 0, 0);
        assert_eq!(node.election.state(), ElectionState::FollowerBallot);
        assert_eq!(node.election.candidate_term_id(), 10);
    }
    let votes: Vec<(i32, bool)> = net
        .queue
        .iter()
        .map(|(_, to, b)| match ConsensusMessage::decode(b).unwrap() {
            ConsensusMessage::Vote(v) => (*to, v.vote == aeron_sbe::cluster::BooleanType::True),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(votes, vec![(0, false), (2, false), (0, true)]);
}
