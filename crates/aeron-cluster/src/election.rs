//! Leader election (`io.aeron.cluster.Election` at 1.53.0), Req 22.1-22.6.
//!
//! The state machine follows upstream state by state. Everything the election asks of the
//! consensus module (log publication and subscription, replay, replication, catch-up, the
//! recording log, the node state file and the commit position) goes through
//! [`ElectionHost`], so the same code runs against Aeron and the archive in a cluster node and
//! against in-memory logs in the deterministic simulation (task 21.2).

use crate::cluster_member::{
    self, compare_log, has_quorum_at_position, is_quorum_candidate, is_quorum_leader,
    is_unanimous_candidate, is_unanimous_leader, quorum_position_in_term, ClusterMember,
    NULL_POSITION, NULL_VALUE,
};
use crate::consensus::{ConsensusPublisher, ConsensusTransport, APPEND_POSITION_FLAG_NONE};
use aeron_sbe::cluster::{BooleanType, NewLeadershipTerm};

/// `CommonContext.NULL_SESSION_ID`.
pub const NULL_SESSION_ID: i32 = -1;

/// Election states with upstream counter codes (`ElectionState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum ElectionState {
    Init = 0,
    Canvass = 1,
    Nominate = 2,
    CandidateBallot = 3,
    FollowerBallot = 4,
    LeaderLogReplication = 5,
    LeaderReplay = 6,
    LeaderInit = 7,
    LeaderReady = 8,
    FollowerLogReplication = 9,
    FollowerReplay = 10,
    FollowerCatchupInit = 11,
    FollowerCatchupAwait = 12,
    FollowerCatchup = 13,
    FollowerLogInit = 14,
    FollowerLogAwait = 15,
    FollowerReady = 16,
    Closed = 17,
}

impl ElectionState {
    /// Value stored in the election state counter.
    pub fn code(self) -> i32 {
        self as i32
    }
}

/// Member role (`Cluster.Role`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Role {
    Follower = 0,
    Candidate = 1,
    Leader = 2,
}

/// Election timing and identity (`ConsensusModule.Context` subset).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElectionConfig {
    pub election_timeout_ns: i64,
    pub election_status_interval_ns: i64,
    pub leader_heartbeat_timeout_ns: i64,
    pub leader_heartbeat_interval_ns: i64,
    pub startup_canvass_timeout_ns: i64,
    /// Only this member may nominate itself (`appointedLeaderId`), or -1.
    pub appointed_leader_id: i32,
    pub app_version: i32,
}

impl Default for ElectionConfig {
    /// Upstream defaults.
    fn default() -> Self {
        Self {
            election_timeout_ns: 1_000_000_000,
            election_status_interval_ns: 100_000_000,
            leader_heartbeat_timeout_ns: 10_000_000_000,
            leader_heartbeat_interval_ns: 200_000_000,
            startup_canvass_timeout_ns: 60_000_000_000,
            appointed_leader_id: -1,
            app_version: 0,
        }
    }
}

/// An election failure; the election restarts from INIT (`handleError`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ElectionError(pub String);

type Step = Result<usize, ElectionError>;

fn fail<T>(message: impl Into<String>) -> Result<T, ElectionError> {
    Err(ElectionError(message.into()))
}

/// Progress of a log replication from the leader's archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationStatus {
    pub work: usize,
    /// Replicated position.
    pub position: i64,
    /// Replication ended and the recording stopped.
    pub done: bool,
}

/// Outcome of trying to join the leader's log as a follower.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowerJoin {
    /// No image of the log session yet.
    NoImage,
    /// The image exists with this join position but the log could not be joined yet.
    Pending { join_position: i64 },
    /// Joined at this position.
    Joined { join_position: i64 },
}

/// A NewLeadershipTermEvent read back from the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayedTermEvent {
    pub leadership_term_id: i64,
    pub log_position: i64,
    pub timestamp: i64,
    pub term_base_log_position: i64,
}

/// The recording log's view of a term (`RecordingLog.Entry` subset).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TermEntry {
    pub leadership_term_id: i64,
    pub term_base_log_position: i64,
    pub log_position: i64,
}

/// What the election needs from the consensus module (`ConsensusModuleAgent`).
pub trait ElectionHost {
    fn role(&self) -> Role;
    fn set_role(&mut self, role: Role);
    fn time_of_last_leader_update_ns(&self) -> i64;
    /// The commit position counter.
    fn commit_position(&self) -> i64;
    /// Tears down the previous term; returns the last append position or -1.
    fn prepare_for_new_leadership(&mut self, log_position: i64, now_ns: i64) -> i64;
    /// Creates the leader's log publication at `append_position`; returns its session id.
    fn add_log_publication(&mut self, append_position: i64) -> i32;
    fn log_recording_id(&self) -> i64;
    fn start_log_replay(&mut self, from_position: i64, to_position: i64);
    /// Replays; returns the work done and the reached position once done.
    fn poll_log_replay(&mut self) -> (usize, Option<i64>);
    fn stop_log_replay(&mut self);
    fn join_log_as_leader(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
        log_session_id: i32,
        is_startup: bool,
    );
    /// Leader duty while the election completes (`updateLeaderPosition`).
    fn update_leader_position(
        &mut self,
        members: &mut [ClusterMember],
        transport: &mut dyn ConsensusTransport,
        leadership_term_id: i64,
        now_ns: i64,
        append_position: i64,
        quorum_position: i64,
    ) -> usize;
    /// Appends the NewLeadershipTermEvent to the log; `false` to retry.
    fn append_new_leadership_term_event(&mut self, now_ns: i64) -> bool;
    fn election_complete(
        &mut self,
        leadership_term_id: i64,
        log_position: i64,
        leader_member_id: i32,
        log_session_id: i32,
        now_ns: i64,
    );
    fn start_log_replication(
        &mut self,
        leader: &ClusterMember,
        leader_recording_id: i64,
        stop_position: i64,
        now_ns: i64,
    );
    fn poll_log_replication(&mut self, now_ns: i64) -> ReplicationStatus;
    fn stop_log_replication(&mut self);
    /// Creates the follower log subscription for `log_session_id` (with the catch-up
    /// destination when `catchup`).
    /// Follower: subscribes to the log of `leader`, whose log recording is
    /// `leader_recording_id`.
    fn add_follower_log_subscription(
        &mut self,
        log_session_id: i32,
        catchup: bool,
        leader: &ClusterMember,
        leader_recording_id: i64,
    );
    fn has_follower_log_subscription(&self) -> bool;
    fn close_follower_log_subscription(&mut self);
    /// The catch-up endpoint to announce, with a wildcard port resolved.
    fn resolved_catchup_endpoint(&mut self, configured: &str) -> Option<String>;
    fn catchup_initiated(&mut self, now_ns: i64);
    fn try_join_log_as_follower(
        &mut self,
        log_session_id: i32,
        is_leader_startup: bool,
        now_ns: i64,
    ) -> FollowerJoin;
    /// Polls the catch-up log and reports progress to the leader with the CATCHUP flag; an
    /// error ends the election (`no catchup progress`, image closed).
    fn catchup_poll(
        &mut self,
        transport: &mut dyn ConsensusTransport,
        leader_member_id: i32,
        leadership_term_id: i64,
        limit_position: i64,
        now_ns: i64,
    ) -> Result<usize, String>;
    fn is_catchup_near_live(&self, position: i64) -> bool;
    fn has_live_log_destination(&self) -> bool;
    fn add_live_log_destination(&mut self);
    fn has_catchup_log_destination(&self) -> bool;
    fn is_taking_snapshot(&self) -> bool;
    fn stop_all_catchups(&mut self);
    fn truncate_log_entry(&mut self, leadership_term_id: i64, log_position: i64);
    fn track_catchup_completion(
        &mut self,
        member: &mut ClusterMember,
        transport: &mut dyn ConsensusTransport,
        leadership_term_id: i64,
        flags: u8,
    );
    /// Node state file: the persisted candidate term id.
    fn candidate_term_id(&self) -> i64;
    /// Persists `max(candidate_term_id, current)` and returns it.
    fn propose_max_candidate_term_id(&mut self, candidate_term_id: i64, log_position: i64) -> i64;
    fn update_candidate_term_id(&mut self, candidate_term_id: i64, log_position: i64);
    #[allow(clippy::too_many_arguments)]
    fn ensure_recording_log_coherent(
        &mut self,
        recording_id: i64,
        initial_log_leadership_term_id: i64,
        initial_term_base_log_position: i64,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        now_ns: i64,
    ) -> Result<(), String>;
    fn find_term_entry(&self, leadership_term_id: i64) -> Option<TermEntry>;
    /// NewLeadershipTermEvents met in the log by replay or catch-up since the last call
    /// (`ConsensusModuleAgent.onReplayNewLeadershipTermEvent`).
    fn take_replayed_term_events(&mut self) -> Vec<ReplayedTermEvent> {
        Vec::new()
    }
    /// Uniform in `[0, 1)` for the nomination delay.
    fn random(&mut self) -> f64;
    /// Cluster time from nanoseconds (default unit milliseconds).
    fn timestamp(&self, now_ns: i64) -> i64 {
        now_ns / 1_000_000
    }
    fn timestamp_to_ns(&self, timestamp: i64) -> i64 {
        timestamp * 1_000_000
    }
}

/// Members, transport and host for one election call.
pub struct ElectionIo<'a> {
    pub members: &'a mut [ClusterMember],
    pub transport: &'a mut dyn ConsensusTransport,
    pub host: &'a mut dyn ElectionHost,
}

/// A NewLeadershipTerm as handled by [`Election::on_new_leadership_term`].
pub type NewLeadershipTermMessage = NewLeadershipTerm;

/// The election of one member.
#[derive(Debug, Clone)]
pub struct Election {
    config: ElectionConfig,
    this_member_id: i32,
    initial_log_leadership_term_id: i64,
    initial_time_of_last_update_ns: i64,
    initial_term_base_log_position: i64,
    is_node_startup: bool,
    time_of_last_state_change_ns: i64,
    time_of_last_update_ns: i64,
    time_of_last_commit_position_update_ns: i64,
    nomination_deadline_ns: i64,
    log_position: i64,
    append_position: i64,
    notified_commit_position: i64,
    catchup_join_position: i64,
    replication_leadership_term_id: i64,
    replication_stop_position: i64,
    replication_deadline_ns: i64,
    replication_term_base_log_position: i64,
    leader_recording_id: i64,
    leadership_term_id: i64,
    log_leadership_term_id: i64,
    candidate_term_id: i64,
    last_published_commit_position: i64,
    last_published_append_position: i64,
    log_session_id: i32,
    graceful_closed_leader_id: i32,
    is_first_init: bool,
    is_leader_startup: bool,
    is_extended_canvass: bool,
    leader_member_id: Option<i32>,
    state: ElectionState,
    replaying: bool,
    replicating: bool,
    /// State transitions as `(from, to, reason)`, for diagnostics and tests.
    pub transitions: Vec<(ElectionState, ElectionState, String)>,
}

impl Election {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: ElectionConfig,
        is_node_startup: bool,
        graceful_closed_leader_id: i32,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        append_position: i64,
        this_member_id: i32,
        now_ns: i64,
    ) -> Self {
        let initial = now_ns - 86_400_000_000_000;
        Self {
            config,
            this_member_id,
            initial_log_leadership_term_id: leadership_term_id,
            initial_time_of_last_update_ns: initial,
            initial_term_base_log_position: term_base_log_position,
            is_node_startup,
            time_of_last_state_change_ns: now_ns,
            time_of_last_update_ns: initial,
            time_of_last_commit_position_update_ns: initial,
            nomination_deadline_ns: 0,
            log_position,
            append_position,
            notified_commit_position: 0,
            catchup_join_position: NULL_POSITION,
            replication_leadership_term_id: NULL_VALUE,
            replication_stop_position: NULL_POSITION,
            replication_deadline_ns: 0,
            replication_term_base_log_position: 0,
            leader_recording_id: NULL_VALUE,
            leadership_term_id,
            log_leadership_term_id: leadership_term_id,
            candidate_term_id: leadership_term_id,
            last_published_commit_position: 0,
            last_published_append_position: 0,
            log_session_id: NULL_SESSION_ID,
            graceful_closed_leader_id,
            is_first_init: true,
            is_leader_startup: false,
            is_extended_canvass: is_node_startup,
            leader_member_id: None,
            state: ElectionState::Init,
            replaying: false,
            replicating: false,
            transitions: Vec::new(),
        }
    }

    pub fn state(&self) -> ElectionState {
        self.state
    }
    pub fn leader_member_id(&self) -> Option<i32> {
        self.leader_member_id
    }
    pub fn log_session_id(&self) -> i32 {
        self.log_session_id
    }
    pub fn leadership_term_id(&self) -> i64 {
        self.leadership_term_id
    }
    pub fn candidate_term_id(&self) -> i64 {
        self.candidate_term_id
    }
    pub fn log_position(&self) -> i64 {
        self.log_position
    }
    pub fn append_position(&self) -> i64 {
        self.append_position
    }
    pub fn is_leader_startup(&self) -> bool {
        self.is_leader_startup
    }
    pub fn notified_commit_position(&self) -> i64 {
        self.notified_commit_position
    }
    pub fn this_member_id(&self) -> i32 {
        self.this_member_id
    }

    fn index_of(members: &[ClusterMember], id: i32) -> Option<usize> {
        members.iter().position(|m| m.id == id)
    }

    fn this_index(&self, members: &[ClusterMember]) -> usize {
        Self::index_of(members, self.this_member_id).expect("this member is a cluster member")
    }

    /// One duty cycle (`doWork`). An error restarts the election from INIT and is returned for
    /// logging.
    pub fn do_work(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let result = match self.state {
            ElectionState::Init => self.init(io, now_ns),
            ElectionState::Canvass => self.canvass(io, now_ns),
            ElectionState::Nominate => self.nominate(io, now_ns),
            ElectionState::CandidateBallot => self.candidate_ballot(io, now_ns),
            ElectionState::FollowerBallot => self.follower_ballot(io, now_ns),
            ElectionState::LeaderLogReplication => self.leader_log_replication(io, now_ns),
            ElectionState::LeaderReplay => self.leader_replay(io, now_ns),
            ElectionState::LeaderInit => self.leader_init(io, now_ns),
            ElectionState::LeaderReady => self.leader_ready(io, now_ns),
            ElectionState::FollowerLogReplication => self.follower_log_replication(io, now_ns),
            ElectionState::FollowerReplay => self.follower_replay(io, now_ns),
            ElectionState::FollowerCatchupInit => self.follower_catchup_init(io, now_ns),
            ElectionState::FollowerCatchupAwait => self.follower_catchup_await(io, now_ns),
            ElectionState::FollowerCatchup => self.follower_catchup(io, now_ns),
            ElectionState::FollowerLogInit => self.follower_log_init(io, now_ns),
            ElectionState::FollowerLogAwait => self.follower_log_await(io, now_ns),
            ElectionState::FollowerReady => self.follower_ready(io, now_ns),
            ElectionState::Closed => Ok(0),
        };
        if let Err(e) = &result {
            self.handle_error(io, now_ns, &e.0);
        }
        result
    }

    /// Restarts from INIT at the commit position (`handleError`).
    pub fn handle_error(&mut self, io: &mut ElectionIo<'_>, now_ns: i64, reason: &str) {
        self.log_position = io.host.commit_position();
        self.set_state(io, ElectionState::Init, now_ns, reason);
    }

    // --- inbound consensus messages ---------------------------------------------------------

    /// Dispatches a consensus message to the matching handler (`ConsensusAdapter` routing to
    /// the election while one is running).
    pub fn on_message(
        &mut self,
        io: &mut ElectionIo<'_>,
        message: &crate::consensus::ConsensusMessage,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        use crate::consensus::ConsensusMessage as M;
        match message {
            M::CanvassPosition(m) => self.on_canvass_position(
                io,
                m.log_leadership_term_id,
                m.log_position,
                m.leadership_term_id,
                m.follower_member_id,
                now_ns,
            ),
            M::RequestVote(m) => {
                self.on_request_vote(
                    io,
                    m.log_leadership_term_id,
                    m.log_position,
                    m.candidate_term_id,
                    m.candidate_member_id,
                    now_ns,
                );
                Ok(())
            }
            M::Vote(m) => {
                self.on_vote(
                    io,
                    m.candidate_term_id,
                    m.log_leadership_term_id,
                    m.log_position,
                    m.candidate_member_id,
                    m.follower_member_id,
                    m.vote == BooleanType::True,
                    now_ns,
                );
                Ok(())
            }
            M::NewLeadershipTerm(m) => self.on_new_leadership_term(io, m, now_ns),
            M::AppendPosition(m) => {
                self.on_append_position(
                    io,
                    m.leadership_term_id,
                    m.log_position,
                    m.follower_member_id,
                    m.flags,
                    now_ns,
                );
                Ok(())
            }
            M::CommitPosition(m) => self.on_commit_position(
                io,
                m.leadership_term_id,
                m.log_position,
                m.leader_member_id,
                now_ns,
            ),
            M::CatchupPosition(_)
            | M::StopCatchup(_)
            | M::TerminationPosition(_)
            | M::TerminationAck(_)
            | M::BackupQuery(_)
            | M::ChallengeResponse(_)
            | M::HeartbeatRequest(_) => Ok(()),
        }
    }

    pub fn on_canvass_position(
        &mut self,
        io: &mut ElectionIo<'_>,
        log_leadership_term_id: i64,
        log_position: i64,
        leadership_term_id: i64,
        follower_member_id: i32,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        if self.state == ElectionState::Init {
            return Ok(());
        }
        if follower_member_id == self.graceful_closed_leader_id {
            self.graceful_closed_leader_id = NULL_VALUE as i32;
        }
        let Some(index) = Self::index_of(io.members, follower_member_id) else {
            return Ok(());
        };
        if follower_member_id == self.this_member_id {
            return Ok(());
        }
        Self::update_member_log_position(
            &mut io.members[index],
            log_leadership_term_id,
            log_position,
            now_ns,
        );
        if log_leadership_term_id < self.leadership_term_id {
            if io.host.role() == Role::Leader {
                let quorum = self.quorum_position_bounded_by_leader_log(io.members, now_ns);
                let timestamp = io.host.timestamp(now_ns);
                self.publish_new_leadership_term_to(
                    io,
                    follower_member_id,
                    log_leadership_term_id,
                    quorum,
                    timestamp,
                );
            }
        } else if (log_leadership_term_id > self.leadership_term_id
            || leadership_term_id > self.leadership_term_id)
            && matches!(
                self.state,
                ElectionState::LeaderLogReplication | ElectionState::LeaderReady
            )
        {
            let e = ElectionError("potential new election in progress".into());
            self.handle_error(io, now_ns, &e.0);
            return Err(e);
        }
        Ok(())
    }

    pub fn on_request_vote(
        &mut self,
        io: &mut ElectionIo<'_>,
        log_leadership_term_id: i64,
        log_position: i64,
        candidate_term_id: i64,
        candidate_id: i32,
        now_ns: i64,
    ) {
        if self.state == ElectionState::Init || candidate_id == self.this_member_id {
            return;
        }
        if candidate_term_id <= self.candidate_term_id {
            self.place_vote(io, candidate_term_id, candidate_id, false);
        } else if compare_log(
            self.log_leadership_term_id,
            self.append_position,
            log_leadership_term_id,
            log_position,
        ) > 0
        {
            self.candidate_term_id = io
                .host
                .propose_max_candidate_term_id(candidate_term_id, log_position);
            self.place_vote(io, candidate_term_id, candidate_id, false);
            if Self::index_of(io.members, candidate_id).is_some() && io.host.role() == Role::Leader
            {
                let quorum = self.quorum_position_bounded_by_leader_log(io.members, now_ns);
                let timestamp = io.host.timestamp(now_ns);
                self.publish_new_leadership_term_to(
                    io,
                    candidate_id,
                    log_leadership_term_id,
                    quorum,
                    timestamp,
                );
                // Deviation (with the CANVASS rule in `on_new_leadership_term`): members that
                // voted in a higher term no longer follow this older term, so the leader
                // restarts the election; with the most recent log it wins the higher term.
                if candidate_term_id > self.leadership_term_id {
                    self.handle_error(io, now_ns, "higher candidate term while leading");
                }
            }
        } else if matches!(
            self.state,
            ElectionState::Canvass
                | ElectionState::Nominate
                | ElectionState::CandidateBallot
                | ElectionState::FollowerBallot
        ) {
            self.candidate_term_id = io
                .host
                .propose_max_candidate_term_id(candidate_term_id, log_position);
            self.place_vote(io, candidate_term_id, candidate_id, true);
            self.set_state(io, ElectionState::FollowerBallot, now_ns, "");
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn on_vote(
        &mut self,
        io: &mut ElectionIo<'_>,
        candidate_term_id: i64,
        log_leadership_term_id: i64,
        log_position: i64,
        candidate_member_id: i32,
        follower_member_id: i32,
        vote: bool,
        now_ns: i64,
    ) {
        if self.state == ElectionState::CandidateBallot
            && candidate_term_id == self.candidate_term_id
            && candidate_member_id == self.this_member_id
        {
            if let Some(i) = Self::index_of(io.members, follower_member_id) {
                let follower = &mut io.members[i];
                follower.candidate_term_id = candidate_term_id;
                follower.vote = Some(vote);
                Self::update_member_log_position(
                    follower,
                    log_leadership_term_id,
                    log_position,
                    now_ns,
                );
            }
        }
    }

    /// Handles a NewLeadershipTerm (`onNewLeadershipTerm`).
    pub fn on_new_leadership_term(
        &mut self,
        io: &mut ElectionIo<'_>,
        m: &NewLeadershipTermMessage,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        if self.state == ElectionState::Init {
            return Ok(());
        }
        if Self::index_of(io.members, m.leader_member_id).is_none()
            || (m.leader_member_id == self.this_member_id
                && m.leadership_term_id == self.leadership_term_id)
        {
            return Ok(());
        }
        if m.leader_member_id == self.graceful_closed_leader_id {
            self.graceful_closed_leader_id = NULL_VALUE as i32;
        }
        let in_ballot = matches!(
            self.state,
            ElectionState::FollowerBallot | ElectionState::CandidateBallot
        ) && m.leadership_term_id == self.candidate_term_id;
        // Deviation from upstream, which accepts any NewLeadershipTerm in CANVASS: after voting
        // in candidate term T, following a leader of an older term would let that leader count
        // this member towards commits a term-T leader never sees (found by the simulation).
        let canvass =
            self.state == ElectionState::Canvass && m.leadership_term_id >= self.candidate_term_id;
        if in_ballot || canvass {
            if m.log_leadership_term_id == self.log_leadership_term_id {
                if m.next_term_base_log_position != NULL_POSITION
                    && m.next_term_base_log_position < self.append_position
                {
                    return self.on_truncate_log_entry(
                        io,
                        m.log_leadership_term_id,
                        m.next_term_base_log_position,
                        now_ns,
                    );
                }
                self.leader_member_id = Some(m.leader_member_id);
                self.is_leader_startup = m.is_startup == BooleanType::True;
                self.leadership_term_id = m.leadership_term_id;
                self.candidate_term_id = m.leadership_term_id.max(self.candidate_term_id);
                self.log_session_id = m.log_session_id;
                self.leader_recording_id = m.leader_recording_id;
                self.catchup_join_position = if self.append_position < m.log_position {
                    m.log_position
                } else {
                    NULL_POSITION
                };
                self.notified_commit_position =
                    self.notified_commit_position.max(m.commit_position);
                if self.append_position < m.term_base_log_position {
                    if m.next_leadership_term_id != NULL_VALUE {
                        if self.append_position < m.next_term_base_log_position {
                            self.replication_leadership_term_id = m.log_leadership_term_id;
                            self.replication_stop_position = m.next_term_base_log_position;
                            self.replication_term_base_log_position = NULL_VALUE;
                            self.set_state(io, ElectionState::FollowerLogReplication, now_ns, "");
                        } else if self.append_position == m.next_term_base_log_position
                            && m.next_log_position != NULL_POSITION
                        {
                            self.replication_leadership_term_id = m.next_leadership_term_id;
                            self.replication_stop_position = m.next_log_position;
                            self.replication_term_base_log_position = m.next_term_base_log_position;
                            self.set_state(io, ElectionState::FollowerLogReplication, now_ns, "");
                        }
                    } else {
                        let e = ElectionError(format!(
                            "invalid newLeadershipTerm - this.appendPosition={} < termBaseLogPosition={} and nextLeadershipTermId={}",
                            self.append_position, m.term_base_log_position, m.next_leadership_term_id
                        ));
                        self.handle_error(io, now_ns, &e.0);
                        return Err(e);
                    }
                } else {
                    self.set_state(io, ElectionState::FollowerReplay, now_ns, "");
                }
            } else {
                self.set_state(io, ElectionState::Canvass, now_ns, "");
            }
        }
        if self.state == ElectionState::FollowerLogReplication
            && m.log_leadership_term_id == self.log_leadership_term_id
            && self.leader_member_id == Some(m.leader_member_id)
        {
            self.replication_deadline_ns = now_ns + self.config.leader_heartbeat_timeout_ns;
        }
        Ok(())
    }

    pub fn on_append_position(
        &mut self,
        io: &mut ElectionIo<'_>,
        leadership_term_id: i64,
        log_position: i64,
        follower_member_id: i32,
        flags: u8,
        now_ns: i64,
    ) {
        if self.state == ElectionState::Init || leadership_term_id > self.leadership_term_id {
            return;
        }
        if let Some(i) = Self::index_of(io.members, follower_member_id) {
            let follower = &mut io.members[i];
            Self::update_member_log_position(follower, leadership_term_id, log_position, now_ns);
            io.host
                .track_catchup_completion(follower, io.transport, leadership_term_id, flags);
        }
    }

    pub fn on_commit_position(
        &mut self,
        io: &mut ElectionIo<'_>,
        leadership_term_id: i64,
        log_position: i64,
        leader_member_id: i32,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        if self.state == ElectionState::Init {
            return Ok(());
        }
        if self.leader_member_id == Some(leader_member_id) {
            self.notified_commit_position = self.notified_commit_position.max(log_position);
            if self.state == ElectionState::FollowerLogReplication {
                self.replication_deadline_ns = now_ns + self.config.leader_heartbeat_timeout_ns;
            }
        } else if leadership_term_id > self.leadership_term_id
            && matches!(
                self.state,
                ElectionState::LeaderLogReplication
                    | ElectionState::LeaderReplay
                    | ElectionState::LeaderInit
                    | ElectionState::LeaderReady
            )
        {
            // Upstream checks LEADER_READY only; a member stuck replicating as leader of an
            // older term would otherwise never notice the newer leader's heartbeats.
            let e = ElectionError(format!(
                "new leader detected due to commit position - memberId={} this.leadershipTermId={} newLeadershipTermId={leadership_term_id} newLeaderMemberId={leader_member_id}",
                self.this_member_id, self.leadership_term_id
            ));
            self.handle_error(io, now_ns, &e.0);
            return Err(e);
        }
        Ok(())
    }

    /// A NewLeadershipTermEvent met while replaying or catching up the log
    /// (`onReplayNewLeadershipTermEvent`).
    pub fn on_replay_new_leadership_term_event(
        &mut self,
        io: &mut ElectionIo<'_>,
        leadership_term_id: i64,
        log_position: i64,
        timestamp: i64,
        term_base_log_position: i64,
    ) -> Result<(), ElectionError> {
        if matches!(
            self.state,
            ElectionState::FollowerCatchup | ElectionState::FollowerReplay
        ) {
            let now_ns = io.host.timestamp_to_ns(timestamp);
            self.ensure_recording_log_coherent(
                io,
                leadership_term_id,
                term_base_log_position,
                NULL_VALUE,
                now_ns,
            )?;
            self.log_position = log_position;
            self.log_leadership_term_id = leadership_term_id;
        }
        Ok(())
    }

    /// Terms found in the recorded but uncommitted log become this member's log term before
    /// it canvasses or votes: a vote must compare the term of the last recorded entry (Raft
    /// election restriction), or a member holding a committed entry of a newer term could
    /// elect a candidate that lacks it.
    fn adopt_recorded_log_terms(
        &mut self,
        io: &mut ElectionIo<'_>,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        for e in io.host.take_replayed_term_events() {
            if e.leadership_term_id > self.log_leadership_term_id {
                self.ensure_recording_log_coherent(
                    io,
                    e.leadership_term_id,
                    e.term_base_log_position,
                    NULL_VALUE,
                    now_ns,
                )?;
                self.log_leadership_term_id = e.leadership_term_id;
                self.leadership_term_id = self.leadership_term_id.max(e.leadership_term_id);
            }
        }
        Ok(())
    }

    fn apply_replayed_term_events(&mut self, io: &mut ElectionIo<'_>) -> Result<(), ElectionError> {
        for e in io.host.take_replayed_term_events() {
            self.on_replay_new_leadership_term_event(
                io,
                e.leadership_term_id,
                e.log_position,
                e.timestamp,
                e.term_base_log_position,
            )?;
        }
        Ok(())
    }

    fn on_truncate_log_entry(
        &mut self,
        io: &mut ElectionIo<'_>,
        log_leadership_term_id: i64,
        new_position: i64,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        io.host
            .truncate_log_entry(log_leadership_term_id, new_position);
        let old = self.append_position;
        self.append_position = new_position;
        let e = ElectionError(format!(
            "Truncating Cluster Log - memberId={} logLeadershipTermId={log_leadership_term_id} oldPosition={old} newPosition={new_position}",
            self.this_member_id
        ));
        self.handle_error(io, now_ns, &e.0);
        Err(e)
    }

    // --- states -------------------------------------------------------------------------------

    fn init(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        if self.is_first_init {
            self.is_first_init = false;
            if !self.is_node_startup {
                self.prepare_for_new_leadership(io, now_ns);
                self.adopt_recorded_log_terms(io, now_ns)?;
            }
        } else {
            self.stop_log_replication(io);
            self.stop_catchup(io);
            self.prepare_for_new_leadership(io, now_ns);
            self.log_session_id = NULL_SESSION_ID;
            self.adopt_recorded_log_terms(io, now_ns)?;
            self.stop_replay(io);
            if io.host.has_follower_log_subscription() {
                io.host.close_follower_log_subscription();
            }
        }
        self.notified_commit_position = 0;
        self.candidate_term_id = io.host.candidate_term_id().max(self.leadership_term_id);
        if io.members.len() == 1 && io.members[0].id == self.this_member_id {
            self.candidate_term_id += 1;
            io.host
                .update_candidate_term_id(self.candidate_term_id, self.log_position);
            self.leader_member_id = Some(self.this_member_id);
            self.leadership_term_id = self.candidate_term_id;
            self.set_state(
                io,
                ElectionState::LeaderLogReplication,
                now_ns,
                "single-node cluster leader",
            );
        } else {
            self.set_state(io, ElectionState::Canvass, now_ns, "");
        }
        Ok(1)
    }

    fn canvass(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let mut work = 0;
        let deadline_ns = if self.is_extended_canvass {
            self.time_of_last_state_change_ns + self.config.startup_canvass_timeout_ns
        } else {
            io.host.time_of_last_leader_update_ns() + self.config.leader_heartbeat_timeout_ns
        };
        if self.has_update_interval_expired(now_ns, self.config.election_status_interval_ns) {
            self.time_of_last_update_ns = now_ns;
            self.publish_canvass_position(io);
            work += 1;
        }
        if self.config.appointed_leader_id != -1
            && self.config.appointed_leader_id != self.this_member_id
        {
            return Ok(work);
        }
        let this = io.members[self.this_index(io.members)].clone();
        if is_unanimous_candidate(io.members, &this, self.graceful_closed_leader_id)
            || (now_ns >= deadline_ns && is_quorum_candidate(io.members, &this))
        {
            let delay_ns =
                (io.host.random() * (self.config.election_timeout_ns >> 1) as f64) as i64;
            self.nomination_deadline_ns = now_ns + delay_ns;
            self.set_state(io, ElectionState::Nominate, now_ns, "");
            work += 1;
        }
        Ok(work)
    }

    fn nominate(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        if now_ns >= self.nomination_deadline_ns {
            self.candidate_term_id = io
                .host
                .propose_max_candidate_term_id(self.candidate_term_id + 1, self.log_position);
            cluster_member::become_candidate(
                io.members,
                self.candidate_term_id,
                self.this_member_id,
            );
            self.set_state(io, ElectionState::CandidateBallot, now_ns, "");
            return Ok(1);
        }
        if self.has_update_interval_expired(now_ns, self.config.election_status_interval_ns) {
            self.time_of_last_update_ns = now_ns;
            self.publish_canvass_position(io);
            return Ok(1);
        }
        Ok(0)
    }

    fn candidate_ballot(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let mut work = 0;
        if is_unanimous_leader(
            io.members,
            self.candidate_term_id,
            self.graceful_closed_leader_id,
        ) {
            self.leader_member_id = Some(self.this_member_id);
            self.leadership_term_id = self.candidate_term_id;
            self.set_state(
                io,
                ElectionState::LeaderLogReplication,
                now_ns,
                "unanimous leader",
            );
            work += 1;
        } else if now_ns >= self.time_of_last_state_change_ns + self.config.election_timeout_ns {
            if is_quorum_leader(io.members, self.candidate_term_id) {
                self.leader_member_id = Some(self.this_member_id);
                self.leadership_term_id = self.candidate_term_id;
                self.set_state(
                    io,
                    ElectionState::LeaderLogReplication,
                    now_ns,
                    "quorum leader",
                );
            } else {
                self.set_state(io, ElectionState::Canvass, now_ns, "");
            }
            work += 1;
        } else {
            let publisher = ConsensusPublisher;
            for member in io.members.iter_mut() {
                if !member.is_ballot_sent {
                    work += 1;
                    member.is_ballot_sent = publisher.request_vote(
                        io.transport,
                        member.id,
                        self.log_leadership_term_id,
                        self.append_position,
                        self.candidate_term_id,
                        self.this_member_id,
                    );
                }
            }
        }
        Ok(work)
    }

    fn follower_ballot(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        if now_ns >= self.time_of_last_state_change_ns + self.config.election_timeout_ns {
            self.set_state(io, ElectionState::Canvass, now_ns, "");
            return Ok(1);
        }
        Ok(0)
    }

    fn leader_log_replication(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let i = self.this_index(io.members);
        io.members[i].leadership_term_id = self.leadership_term_id;
        io.members[i].log_position = self.append_position;
        io.members[i].time_of_last_append_position_ns = now_ns;
        let quorum = self.quorum_position_bounded_by_leader_log(io.members, now_ns);
        let mut work = self.publish_new_leadership_term_on_interval(io, quorum, now_ns);
        work += self.publish_commit_position_on_interval(io, quorum, now_ns);
        if quorum >= self.append_position {
            work += 1;
            self.set_state(io, ElectionState::LeaderReplay, now_ns, "");
        }
        Ok(work)
    }

    fn leader_replay(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let mut work = 0;
        if !self.replaying {
            if self.log_position < self.append_position {
                io.host
                    .start_log_replay(self.log_position, self.append_position);
                self.replaying = true;
            } else {
                self.set_state(io, ElectionState::LeaderInit, now_ns, "");
            }
            work += 1;
            self.is_leader_startup = self.is_node_startup;
            let i = self.this_index(io.members);
            let this = &mut io.members[i];
            this.leadership_term_id = self.leadership_term_id;
            this.log_position = self.append_position;
            this.time_of_last_append_position_ns = now_ns;
        } else {
            let (w, done) = io.host.poll_log_replay();
            work += w;
            if done.is_some() {
                self.stop_replay(io);
                self.log_position = self.append_position;
                self.set_state(io, ElectionState::LeaderInit, now_ns, "");
            }
        }
        let quorum = self.quorum_position_bounded_by_leader_log(io.members, now_ns);
        work += self.publish_new_leadership_term_on_interval(io, quorum, now_ns);
        work += self.publish_commit_position_on_interval(io, quorum, now_ns);
        Ok(work)
    }

    fn leader_init(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        io.host.join_log_as_leader(
            self.leadership_term_id,
            self.log_position,
            self.log_session_id,
            self.is_leader_startup,
        );
        self.update_recording_log(io, now_ns)?;
        self.set_state(io, ElectionState::LeaderReady, now_ns, "");
        Ok(1)
    }

    fn leader_ready(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let quorum = self.quorum_position_bounded_by_leader_log(io.members, now_ns);
        let mut work = io.host.update_leader_position(
            io.members,
            io.transport,
            self.leadership_term_id,
            now_ns,
            self.append_position,
            quorum,
        );
        work += self.publish_new_leadership_term_on_interval(io, quorum, now_ns);
        if has_quorum_at_position(
            io.members,
            self.leadership_term_id,
            self.log_position,
            now_ns,
            self.config.leader_heartbeat_timeout_ns,
        ) && io.host.append_new_leadership_term_event(now_ns)
        {
            io.host.election_complete(
                self.leadership_term_id,
                self.log_position,
                self.this_member_id,
                self.log_session_id,
                now_ns,
            );
            self.set_state(io, ElectionState::Closed, now_ns, "");
            work += 1;
        }
        Ok(work)
    }

    fn follower_log_replication(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let mut work = 0;
        if !self.replicating {
            if self.append_position < self.replication_stop_position {
                let leader_id = self.leader_member_id.expect("leader known");
                let leader =
                    io.members[Self::index_of(io.members, leader_id).expect("leader")].clone();
                io.host.start_log_replication(
                    &leader,
                    self.leader_recording_id,
                    self.replication_stop_position,
                    now_ns,
                );
                self.replicating = true;
                self.replication_deadline_ns = now_ns + self.config.leader_heartbeat_timeout_ns;
                work += 1;
            } else {
                self.update_recording_log_for_replication(io, now_ns)?;
                self.set_state(io, ElectionState::Canvass, now_ns, "");
            }
        } else {
            let status = io.host.poll_log_replication(now_ns);
            work += status.work;
            work += self.publish_follower_replication_position(io, status.position, now_ns);
            if status.done {
                if self.notified_commit_position >= self.append_position {
                    self.append_position = status.position;
                    self.stop_log_replication(io);
                    self.update_recording_log_for_replication(io, now_ns)?;
                    self.set_state(io, ElectionState::Canvass, now_ns, "");
                    work += 1;
                } else if now_ns >= self.replication_deadline_ns {
                    return fail("timeout awaiting commit position");
                }
            }
        }
        Ok(work)
    }

    fn follower_replay(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let mut work = 0;
        if !self.replaying {
            if self.log_position < self.append_position {
                if self.notified_commit_position == 0 {
                    // Deviation from upstream, which waits here without a deadline: a
                    // NewLeadershipTerm from a member that stopped leading would leave this
                    // follower waiting forever, so give up after the leader heartbeat timeout
                    // (as FOLLOWER_LOG_REPLICATION does) and canvass again.
                    if now_ns
                        >= self.time_of_last_state_change_ns
                            + self.config.leader_heartbeat_timeout_ns
                    {
                        return fail("timeout awaiting commit position before replay");
                    }
                    return Ok(self.publish_follower_append_position(io, now_ns));
                } else if self.log_position >= self.notified_commit_position {
                    let reason = format!(
                        "log replay rejected: logPosition={} >= quorumPosition={}",
                        self.log_position, self.notified_commit_position
                    );
                    self.set_state(io, ElectionState::Canvass, now_ns, &reason);
                } else {
                    io.host.start_log_replay(
                        self.log_position,
                        self.append_position.min(self.notified_commit_position),
                    );
                    self.replaying = true;
                    work += 1;
                }
            } else {
                let next = if self.catchup_join_position != NULL_POSITION {
                    ElectionState::FollowerCatchupInit
                } else {
                    ElectionState::FollowerLogInit
                };
                self.set_state(io, next, now_ns, "nothing to replay");
                work += 1;
            }
        } else {
            let (w, done) = io.host.poll_log_replay();
            work += w;
            self.apply_replayed_term_events(io)?;
            if let Some(position) = done {
                self.log_position = position;
                self.stop_replay(io);
                if self.log_position == self.append_position {
                    let next = if self.catchup_join_position != NULL_POSITION {
                        ElectionState::FollowerCatchupInit
                    } else {
                        ElectionState::FollowerLogInit
                    };
                    self.set_state(io, next, now_ns, "log replay done");
                } else {
                    let reason = format!(
                        "incomplete log replay: logPosition={} appendPosition={}",
                        self.log_position, self.append_position
                    );
                    self.set_state(io, ElectionState::Canvass, now_ns, &reason);
                }
            }
        }
        Ok(work)
    }

    fn follower_catchup_init(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        if !io.host.has_follower_log_subscription() {
            let leader = self.leader_member(io.members);
            io.host.add_follower_log_subscription(
                self.log_session_id,
                true,
                &leader,
                self.leader_recording_id,
            );
        }
        let configured = io.members[self.this_index(io.members)]
            .catchup_endpoint
            .clone();
        let endpoint = io.host.resolved_catchup_endpoint(&configured);
        let leader_id = self.leader_member_id.expect("leader known");
        let sent = endpoint.is_some_and(|endpoint| {
            ConsensusPublisher.catchup_position(
                io.transport,
                leader_id,
                self.leadership_term_id,
                self.log_position,
                self.this_member_id,
                &endpoint,
            )
        });
        if sent {
            self.time_of_last_update_ns = now_ns;
            io.host.catchup_initiated(now_ns);
            self.set_state(io, ElectionState::FollowerCatchupAwait, now_ns, "");
        } else if now_ns
            >= self.time_of_last_state_change_ns + self.config.leader_heartbeat_timeout_ns
        {
            return fail("failed to send catchup position");
        }
        Ok(1)
    }

    fn follower_catchup_await(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let timed_out =
            now_ns >= self.time_of_last_state_change_ns + self.config.leader_heartbeat_timeout_ns;
        match io
            .host
            .try_join_log_as_follower(self.log_session_id, self.is_leader_startup, now_ns)
        {
            FollowerJoin::Joined { join_position } => {
                self.verify_log_join_position("followerCatchupAwait", join_position)?;
                self.set_state(io, ElectionState::FollowerCatchup, now_ns, "");
                Ok(1)
            }
            FollowerJoin::Pending { join_position } => {
                self.verify_log_join_position("followerCatchupAwait", join_position)?;
                if timed_out {
                    return fail("failed to join catchup log as follower");
                }
                Ok(0)
            }
            FollowerJoin::NoImage if timed_out => fail("failed to join catchup log"),
            FollowerJoin::NoImage => Ok(0),
        }
    }

    fn follower_catchup(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let leader_id = self.leader_member_id.expect("leader known");
        let mut work = io
            .host
            .catchup_poll(
                io.transport,
                leader_id,
                self.leadership_term_id,
                self.notified_commit_position,
                now_ns,
            )
            .map_err(ElectionError)?;
        self.apply_replayed_term_events(io)?;
        if !io.host.has_live_log_destination()
            && io.host.is_catchup_near_live(
                self.catchup_join_position
                    .max(self.notified_commit_position),
            )
        {
            io.host.add_live_log_destination();
            work += 1;
        }
        let position = io.host.commit_position();
        if position >= self.catchup_join_position
            && position >= self.notified_commit_position
            && !io.host.has_catchup_log_destination()
            && !io.host.is_taking_snapshot()
        {
            self.append_position = position;
            self.log_position = position;
            self.set_state(io, ElectionState::FollowerLogInit, now_ns, "");
            work += 1;
        }
        Ok(work)
    }

    fn follower_log_init(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        if !io.host.has_follower_log_subscription() {
            if self.log_session_id != NULL_SESSION_ID {
                let leader = self.leader_member(io.members);
                io.host.add_follower_log_subscription(
                    self.log_session_id,
                    false,
                    &leader,
                    self.leader_recording_id,
                );
                io.host.add_live_log_destination();
                self.set_state(io, ElectionState::FollowerLogAwait, now_ns, "");
            }
        } else {
            self.set_state(io, ElectionState::FollowerReady, now_ns, "");
        }
        Ok(1)
    }

    fn follower_log_await(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let timed_out =
            now_ns >= self.time_of_last_state_change_ns + self.config.leader_heartbeat_timeout_ns;
        match io
            .host
            .try_join_log_as_follower(self.log_session_id, self.is_leader_startup, now_ns)
        {
            FollowerJoin::Joined { join_position } => {
                self.verify_log_join_position("followerLogAwait", join_position)?;
                self.update_recording_log(io, now_ns)?;
                self.set_state(io, ElectionState::FollowerReady, now_ns, "");
                Ok(1)
            }
            FollowerJoin::Pending { join_position } => {
                self.verify_log_join_position("followerLogAwait", join_position)?;
                if timed_out {
                    return fail("failed to join live log as follower");
                }
                Ok(0)
            }
            FollowerJoin::NoImage if timed_out => fail("failed to join live log"),
            FollowerJoin::NoImage => Ok(0),
        }
    }

    fn follower_ready(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> Step {
        let leader_id = self.leader_member_id.expect("leader known");
        if ConsensusPublisher.append_position(
            io.transport,
            leader_id,
            self.leadership_term_id,
            self.log_position,
            self.this_member_id,
            APPEND_POSITION_FLAG_NONE,
        ) {
            io.host.election_complete(
                self.leadership_term_id,
                self.log_position,
                leader_id,
                self.log_session_id,
                now_ns,
            );
            self.set_state(io, ElectionState::Closed, now_ns, "");
        } else if now_ns
            >= self.time_of_last_state_change_ns + self.config.leader_heartbeat_timeout_ns
        {
            return fail("ready follower failed to notify leader");
        }
        Ok(1)
    }

    // --- helpers ------------------------------------------------------------------------------

    fn leader_member(&self, members: &[ClusterMember]) -> ClusterMember {
        let leader_id = self.leader_member_id.expect("leader known");
        members[Self::index_of(members, leader_id).expect("leader is a member")].clone()
    }

    fn update_member_log_position(
        member: &mut ClusterMember,
        leadership_term_id: i64,
        log_position: i64,
        now_ns: i64,
    ) {
        member.leadership_term_id = leadership_term_id;
        member.log_position = log_position;
        member.time_of_last_append_position_ns = now_ns;
    }

    fn quorum_position_bounded_by_leader_log(&self, members: &[ClusterMember], now_ns: i64) -> i64 {
        quorum_position_in_term(
            members,
            self.leadership_term_id,
            now_ns,
            self.config.leader_heartbeat_timeout_ns,
        )
        .min(self.append_position)
    }

    fn place_vote(
        &self,
        io: &mut ElectionIo<'_>,
        candidate_term_id: i64,
        candidate_id: i32,
        vote: bool,
    ) {
        if Self::index_of(io.members, candidate_id).is_some() {
            ConsensusPublisher.place_vote(
                io.transport,
                candidate_id,
                candidate_term_id,
                self.log_leadership_term_id,
                self.append_position,
                candidate_id,
                self.this_member_id,
                vote,
            );
        }
    }

    fn publish_canvass_position(&self, io: &mut ElectionIo<'_>) {
        // The `leadershipTermId` field carries the highest term this member has voted in
        // (upstream sends its current term; upstream receivers do not use the field), so a
        // leader of an older term learns it must step down (see `on_canvass_position`).
        let term = self.leadership_term_id.max(self.candidate_term_id);
        for member in io.members.iter() {
            if member.id != self.this_member_id {
                ConsensusPublisher.canvass_position(
                    io.transport,
                    member.id,
                    self.log_leadership_term_id,
                    self.append_position,
                    term,
                    self.this_member_id,
                );
            }
        }
    }

    fn publish_new_leadership_term_on_interval(
        &mut self,
        io: &mut ElectionIo<'_>,
        quorum_position: i64,
        now_ns: i64,
    ) -> usize {
        if self.has_update_interval_expired(now_ns, self.config.leader_heartbeat_interval_ns) {
            self.time_of_last_update_ns = now_ns;
            let timestamp = io.host.timestamp(now_ns);
            let ids: Vec<i32> = io.members.iter().map(|m| m.id).collect();
            for id in ids {
                self.publish_new_leadership_term_to(
                    io,
                    id,
                    self.log_leadership_term_id,
                    quorum_position,
                    timestamp,
                );
            }
            return 1;
        }
        0
    }

    fn publish_commit_position_on_interval(
        &mut self,
        io: &mut ElectionIo<'_>,
        quorum_position: i64,
        now_ns: i64,
    ) -> usize {
        if self.last_published_commit_position < quorum_position
            || (self.last_published_commit_position == quorum_position
                && now_ns - self.time_of_last_commit_position_update_ns
                    >= self.config.leader_heartbeat_interval_ns)
        {
            self.time_of_last_commit_position_update_ns = now_ns;
            self.last_published_commit_position = quorum_position;
            for member in io.members.iter() {
                if member.id != self.this_member_id {
                    ConsensusPublisher.commit_position(
                        io.transport,
                        member.id,
                        self.leadership_term_id,
                        quorum_position,
                        self.this_member_id,
                    );
                }
            }
            return 1;
        }
        0
    }

    fn publish_new_leadership_term_to(
        &self,
        io: &mut ElectionIo<'_>,
        member_id: i32,
        log_leadership_term_id: i64,
        quorum_position: i64,
        timestamp: i64,
    ) {
        if member_id == self.this_member_id || self.log_session_id == NULL_SESSION_ID {
            return;
        }
        let next = io.host.find_term_entry(log_leadership_term_id + 1);
        let next_leadership_term_id = next
            .map(|e| e.leadership_term_id)
            .unwrap_or(self.leadership_term_id);
        let next_term_base_log_position = next
            .map(|e| e.term_base_log_position)
            .unwrap_or(self.append_position);
        let next_log_position = match next {
            Some(e) if e.log_position != NULL_POSITION => e.log_position,
            Some(_) => self.append_position,
            None => NULL_POSITION,
        };
        ConsensusPublisher.new_leadership_term(
            io.transport,
            member_id,
            NewLeadershipTerm {
                log_leadership_term_id,
                next_leadership_term_id,
                next_term_base_log_position,
                next_log_position,
                leadership_term_id: self.leadership_term_id,
                term_base_log_position: self.append_position,
                log_position: self.append_position,
                leader_recording_id: io.host.log_recording_id(),
                timestamp,
                leader_member_id: self.this_member_id,
                log_session_id: self.log_session_id,
                app_version: self.config.app_version,
                is_startup: if self.is_leader_startup {
                    BooleanType::True
                } else {
                    BooleanType::False
                },
                commit_position: quorum_position,
            },
        );
    }

    fn publish_follower_replication_position(
        &mut self,
        io: &mut ElectionIo<'_>,
        position: i64,
        now_ns: i64,
    ) -> usize {
        if position > self.append_position
            || (position == self.append_position
                && self
                    .has_update_interval_expired(now_ns, self.config.leader_heartbeat_interval_ns))
        {
            let leader_id = self.leader_member_id.expect("leader known");
            if ConsensusPublisher.append_position(
                io.transport,
                leader_id,
                self.leadership_term_id,
                position,
                self.this_member_id,
                APPEND_POSITION_FLAG_NONE,
            ) {
                self.append_position = position;
                self.time_of_last_update_ns = now_ns;
                return 1;
            }
        }
        0
    }

    fn publish_follower_append_position(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) -> usize {
        if self.last_published_append_position != self.append_position
            || self.has_update_interval_expired(now_ns, self.config.leader_heartbeat_interval_ns)
        {
            let leader_id = self.leader_member_id.expect("leader known");
            if ConsensusPublisher.append_position(
                io.transport,
                leader_id,
                self.leadership_term_id,
                self.append_position,
                self.this_member_id,
                APPEND_POSITION_FLAG_NONE,
            ) {
                self.last_published_append_position = self.append_position;
                self.time_of_last_update_ns = now_ns;
                return 1;
            }
        }
        0
    }

    fn set_state(
        &mut self,
        io: &mut ElectionIo<'_>,
        new_state: ElectionState,
        now_ns: i64,
        reason: &str,
    ) {
        if new_state == self.state {
            return;
        }
        if self.state == ElectionState::Canvass {
            self.is_extended_canvass = false;
        }
        match new_state {
            ElectionState::Canvass => {
                self.reset_members(io);
                io.host.set_role(Role::Follower);
            }
            ElectionState::CandidateBallot => io.host.set_role(Role::Candidate),
            ElectionState::LeaderLogReplication => {
                io.host.set_role(Role::Leader);
                self.log_session_id = io.host.add_log_publication(self.append_position);
            }
            ElectionState::FollowerLogReplication | ElectionState::FollowerReplay => {
                io.host.set_role(Role::Follower)
            }
            _ => {}
        }
        self.transitions
            .push((self.state, new_state, reason.to_string()));
        self.state = new_state;
        self.time_of_last_state_change_ns = now_ns;
        self.time_of_last_update_ns = self.initial_time_of_last_update_ns;
        self.time_of_last_commit_position_update_ns = self.initial_time_of_last_update_ns;
    }

    fn stop_catchup(&mut self, io: &mut ElectionIo<'_>) {
        io.host.stop_all_catchups();
        self.catchup_join_position = NULL_POSITION;
    }

    fn reset_members(&mut self, io: &mut ElectionIo<'_>) {
        for m in io.members.iter_mut() {
            m.reset();
        }
        let i = self.this_index(io.members);
        io.members[i].leadership_term_id = self.leadership_term_id;
        io.members[i].log_position = self.append_position;
        self.leader_member_id = None;
    }

    fn stop_replay(&mut self, io: &mut ElectionIo<'_>) {
        if self.replaying {
            io.host.stop_log_replay();
            self.replaying = false;
        }
        self.last_published_append_position = 0;
    }

    fn stop_log_replication(&mut self, io: &mut ElectionIo<'_>) {
        if self.replicating {
            io.host.stop_log_replication();
            self.replicating = false;
        }
        self.replication_deadline_ns = 0;
        self.last_published_commit_position = 0;
    }

    fn ensure_recording_log_coherent(
        &self,
        io: &mut ElectionIo<'_>,
        leadership_term_id: i64,
        term_base_log_position: i64,
        log_position: i64,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        let recording_id = io.host.log_recording_id();
        if recording_id == NULL_VALUE {
            return Ok(());
        }
        let base = if term_base_log_position != NULL_VALUE {
            term_base_log_position
        } else {
            self.initial_term_base_log_position
        };
        io.host
            .ensure_recording_log_coherent(
                recording_id,
                self.initial_log_leadership_term_id,
                self.initial_term_base_log_position,
                leadership_term_id,
                base,
                log_position,
                now_ns,
            )
            .map_err(ElectionError)
    }

    fn update_recording_log(
        &mut self,
        io: &mut ElectionIo<'_>,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        self.ensure_recording_log_coherent(
            io,
            self.leadership_term_id,
            self.log_position,
            NULL_VALUE,
            now_ns,
        )?;
        self.log_leadership_term_id = self.leadership_term_id;
        Ok(())
    }

    fn update_recording_log_for_replication(
        &mut self,
        io: &mut ElectionIo<'_>,
        now_ns: i64,
    ) -> Result<(), ElectionError> {
        self.ensure_recording_log_coherent(
            io,
            self.replication_leadership_term_id,
            self.replication_term_base_log_position,
            self.replication_stop_position,
            now_ns,
        )?;
        self.log_leadership_term_id = self.replication_leadership_term_id;
        Ok(())
    }

    fn verify_log_join_position(
        &self,
        state: &str,
        join_position: i64,
    ) -> Result<(), ElectionError> {
        if join_position != self.log_position {
            let inequality = if join_position < self.log_position {
                "less"
            } else {
                "greater"
            };
            return fail(format!(
                "{state} - joinPosition={join_position} {inequality} than logPosition={}",
                self.log_position
            ));
        }
        Ok(())
    }

    fn has_update_interval_expired(&self, now_ns: i64, interval_ns: i64) -> bool {
        now_ns - self.time_of_last_update_ns >= interval_ns
    }

    fn prepare_for_new_leadership(&mut self, io: &mut ElectionIo<'_>, now_ns: i64) {
        let last = io
            .host
            .prepare_for_new_leadership(self.log_position, now_ns);
        if last != NULL_POSITION {
            self.append_position = last;
        }
    }
}

/// `true` when a follower has not heard from the leader within the heartbeat timeout and
/// must start an election (`ConsensusModuleAgent` slow tick, Req 22.3).
pub fn is_leader_heartbeat_timeout(
    time_of_last_leader_update_ns: i64,
    now_ns: i64,
    leader_heartbeat_timeout_ns: i64,
) -> bool {
    now_ns >= time_of_last_leader_update_ns + leader_heartbeat_timeout_ns
}
