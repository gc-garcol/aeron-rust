//! Cluster members (`io.aeron.cluster.ClusterMember` at 1.53.0): the static configuration
//! `id,ingress,consensus,log,catchup,archive[,archiveResponse[,egressResponse]]|...` and the
//! per-member election and replication state with the quorum helpers (Req 22.2).

use aeron_protocol::ChannelUri;

/// `Aeron.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;
/// `AeronArchive.NULL_POSITION`.
pub const NULL_POSITION: i64 = -1;

/// Invalid member configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ClusterMemberError(pub String);

/// A member of the cluster and what this node knows of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterMember {
    pub id: i32,
    pub ingress_endpoint: String,
    pub consensus_endpoint: String,
    pub log_endpoint: String,
    pub catchup_endpoint: String,
    pub archive_endpoint: String,
    pub archive_response_endpoint: Option<String>,
    pub egress_response_endpoint: Option<String>,
    /// The endpoints as configured (without the id).
    pub endpoints: String,

    pub is_ballot_sent: bool,
    pub is_leader: bool,
    pub has_terminated: bool,
    /// `None` until a vote is counted.
    pub vote: Option<bool>,
    pub candidate_term_id: i64,
    pub leadership_term_id: i64,
    pub log_position: i64,
    pub time_of_last_append_position_ns: i64,
    pub catchup_replay_session_id: i64,
    pub catchup_replay_correlation_id: i64,
    /// Consensus channel to this member, once publications are added.
    pub consensus_channel: Option<String>,
}

impl ClusterMember {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: i32,
        ingress_endpoint: &str,
        consensus_endpoint: &str,
        log_endpoint: &str,
        catchup_endpoint: &str,
        archive_endpoint: &str,
        archive_response_endpoint: Option<&str>,
        egress_response_endpoint: Option<&str>,
        endpoints: &str,
    ) -> Self {
        Self {
            id,
            ingress_endpoint: ingress_endpoint.to_string(),
            consensus_endpoint: consensus_endpoint.to_string(),
            log_endpoint: log_endpoint.to_string(),
            catchup_endpoint: catchup_endpoint.to_string(),
            archive_endpoint: archive_endpoint.to_string(),
            archive_response_endpoint: archive_response_endpoint.map(str::to_string),
            egress_response_endpoint: egress_response_endpoint.map(str::to_string),
            endpoints: endpoints.to_string(),
            is_ballot_sent: false,
            is_leader: false,
            has_terminated: false,
            vote: None,
            candidate_term_id: NULL_VALUE,
            leadership_term_id: NULL_VALUE,
            log_position: NULL_POSITION,
            time_of_last_append_position_ns: NULL_VALUE,
            catchup_replay_session_id: NULL_VALUE,
            catchup_replay_correlation_id: NULL_VALUE,
            consensus_channel: None,
        }
    }

    /// Parses `id,ingress,consensus,log,catchup,archive[,archiveResponse[,egressResponse]]`
    /// entries separated by `|` (`ClusterMember.parse`).
    pub fn parse(value: &str) -> Result<Vec<ClusterMember>, ClusterMemberError> {
        if value.is_empty() {
            return Ok(Vec::new());
        }
        value
            .split('|')
            .map(|member| {
                let a: Vec<&str> = member.split(',').collect();
                if a.len() < 6 || a.len() > 8 {
                    return Err(ClusterMemberError(format!(
                        "invalid member value: {member} within: {value}"
                    )));
                }
                let id = a[0].trim().parse::<i32>().map_err(|_| {
                    ClusterMemberError(
                        "invalid cluster member id, must be an integer value".to_string(),
                    )
                })?;
                Ok(ClusterMember::new(
                    id,
                    a[1],
                    a[2],
                    a[3],
                    a[4],
                    a[5],
                    a.get(6).copied(),
                    a.get(7).copied(),
                    &a[1..].join(","),
                ))
            })
            .collect()
    }

    /// Parses `ingress,consensus,log,catchup,archive` for member `id`
    /// (`ClusterMember.parseEndpoints`).
    pub fn parse_endpoints(id: i32, endpoints: &str) -> Result<ClusterMember, ClusterMemberError> {
        let a: Vec<&str> = endpoints.split(',').collect();
        if a.len() != 5 {
            return Err(ClusterMemberError(format!(
                "invalid member value: {endpoints}"
            )));
        }
        Ok(ClusterMember::new(
            id, a[0], a[1], a[2], a[3], a[4], None, None, endpoints,
        ))
    }

    /// The configuration string of `members` (`encodeAsString`), parseable by
    /// [`parse`](Self::parse).
    pub fn encode_as_string(members: &[ClusterMember]) -> String {
        members
            .iter()
            .map(|m| format!("{},{}", m.id, m.endpoints))
            .collect::<Vec<_>>()
            .join("|")
    }

    /// `id=ingress,...` (`ingressEndpoints`).
    pub fn ingress_endpoints(members: &[ClusterMember]) -> String {
        members
            .iter()
            .map(|m| format!("{}={}", m.id, m.ingress_endpoint))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Resets the election state (`reset`).
    pub fn reset(&mut self) {
        self.is_ballot_sent = false;
        self.is_leader = false;
        self.has_terminated = false;
        self.vote = None;
        self.candidate_term_id = NULL_VALUE;
        self.leadership_term_id = NULL_VALUE;
        self.log_position = NULL_POSITION;
    }

    /// Heard from within `timeout_ns` (`isActive`).
    pub fn is_active(&self, now_ns: i64, timeout_ns: i64) -> bool {
        self.time_of_last_append_position_ns + timeout_ns > now_ns
    }

    /// Would vote for `candidate`: its log is at least as recent (`willVoteFor`).
    pub fn will_vote_for(&self, candidate: &ClusterMember) -> bool {
        self.log_position != NULL_POSITION && compare_log_members(self, candidate) <= 0
    }

    /// Active and reached `position` in `leadership_term_id` (`hasReachedPosition`).
    pub fn has_reached_position(
        &self,
        leadership_term_id: i64,
        position: i64,
        now_ns: i64,
        timeout_ns: i64,
    ) -> bool {
        self.is_active(now_ns, timeout_ns)
            && leadership_term_id == self.leadership_term_id
            && self.log_position >= position
    }

    /// Consensus channel to this member from `this_member` (`addConsensusPublication`): the
    /// template with this member's consensus endpoint, plus a wildcard control endpoint when
    /// `bind_consensus_control`.
    pub fn consensus_channel_from(
        &self,
        this_member: &ClusterMember,
        channel_template: &str,
        bind_consensus_control: bool,
    ) -> Result<String, ClusterMemberError> {
        let mut uri = ChannelUri::parse(channel_template)
            .map_err(|e| ClusterMemberError(format!("invalid consensus channel: {e}")))?;
        uri.put("endpoint", self.consensus_endpoint.clone());
        if bind_consensus_control {
            if let Some(control) = replace_port_with_wildcard(&this_member.consensus_endpoint) {
                uri.put("control", control);
            }
        }
        Ok(uri.to_string())
    }
}

/// `host:port` -> `host:0` (`ChannelUri.replacePortWithWildcard`).
pub fn replace_port_with_wildcard(endpoint: &str) -> Option<String> {
    let i = endpoint.rfind(':')?;
    Some(format!("{}0", &endpoint[..=i]))
}

/// `(memberCount / 2) + 1`.
pub fn quorum_threshold(member_count: usize) -> usize {
    (member_count >> 1) + 1
}

/// A quorum of members is active (`hasActiveQuorum`).
pub fn has_active_quorum(members: &[ClusterMember], now_ns: i64, timeout_ns: i64) -> bool {
    members
        .iter()
        .filter(|m| m.is_active(now_ns, timeout_ns))
        .count()
        >= quorum_threshold(members.len())
}

/// The highest position reached by a quorum of active members (`quorumPosition`).
pub fn quorum_position(members: &[ClusterMember], now_ns: i64, timeout_ns: i64) -> i64 {
    let mut positions: Vec<i64> = members
        .iter()
        .map(|m| {
            if m.is_active(now_ns, timeout_ns) {
                m.log_position.max(0)
            } else {
                0
            }
        })
        .collect();
    positions.sort_unstable_by(|a, b| b.cmp(a));
    positions
        .get(quorum_threshold(members.len()) - 1)
        .copied()
        .unwrap_or(0)
}

/// The highest position reached by a quorum of active members counting only positions
/// acknowledged in `leadership_term_id` (Raft's commit rule; upstream's `quorumPosition`
/// ignores the term, which lets positions of divergent older-term entries reported by
/// canvassing members count towards a commit).
pub fn quorum_position_in_term(
    members: &[ClusterMember],
    leadership_term_id: i64,
    now_ns: i64,
    timeout_ns: i64,
) -> i64 {
    let mut positions: Vec<i64> = members
        .iter()
        .map(|m| {
            if m.is_active(now_ns, timeout_ns) && m.leadership_term_id == leadership_term_id {
                m.log_position.max(0)
            } else {
                0
            }
        })
        .collect();
    positions.sort_unstable_by(|a, b| b.cmp(a));
    positions
        .get(quorum_threshold(members.len()) - 1)
        .copied()
        .unwrap_or(0)
}

/// A quorum reached `position` in `leadership_term_id` (`hasQuorumAtPosition`).
pub fn has_quorum_at_position(
    members: &[ClusterMember],
    leadership_term_id: i64,
    position: i64,
    now_ns: i64,
    timeout_ns: i64,
) -> bool {
    members
        .iter()
        .filter(|m| m.has_reached_position(leadership_term_id, position, now_ns, timeout_ns))
        .count()
        >= quorum_threshold(members.len())
}

/// Votes for itself and clears the others (`becomeCandidate`).
pub fn become_candidate(
    members: &mut [ClusterMember],
    candidate_term_id: i64,
    candidate_member_id: i32,
) {
    for m in members {
        if m.id == candidate_member_id {
            m.vote = Some(true);
            m.candidate_term_id = candidate_term_id;
            m.is_ballot_sent = true;
        } else {
            m.vote = None;
            m.candidate_term_id = NULL_VALUE;
            m.is_ballot_sent = false;
        }
    }
}

/// Every member (except a gracefully closed leader) voted yes for `candidate_term_id`
/// (`isUnanimousLeader`).
pub fn is_unanimous_leader(
    members: &[ClusterMember],
    candidate_term_id: i64,
    graceful_closed_leader_id: i32,
) -> bool {
    let mut votes = 0;
    for m in members {
        if m.id == graceful_closed_leader_id {
            continue;
        }
        if m.candidate_term_id != candidate_term_id || m.vote != Some(true) {
            return false;
        }
        votes += 1;
    }
    votes >= quorum_threshold(members.len())
}

/// A quorum voted yes and nobody voted no for `candidate_term_id` (`isQuorumLeader`).
pub fn is_quorum_leader(members: &[ClusterMember], candidate_term_id: i64) -> bool {
    let mut votes = 0;
    for m in members {
        if m.candidate_term_id == candidate_term_id {
            match m.vote {
                Some(false) => return false,
                Some(true) => votes += 1,
                None => {}
            }
        }
    }
    votes >= quorum_threshold(members.len())
}

/// Every member (except a gracefully closed leader) would vote for `candidate`
/// (`isUnanimousCandidate`).
pub fn is_unanimous_candidate(
    members: &[ClusterMember],
    candidate: &ClusterMember,
    graceful_closed_leader_id: i32,
) -> bool {
    let mut possible = 0;
    for m in members {
        if m.id == graceful_closed_leader_id {
            continue;
        }
        if !m.will_vote_for(candidate) {
            return false;
        }
        possible += 1;
    }
    possible >= quorum_threshold(members.len())
}

/// A quorum would vote for `candidate` (`isQuorumCandidate`).
pub fn is_quorum_candidate(members: &[ClusterMember], candidate: &ClusterMember) -> bool {
    members
        .iter()
        .filter(|m| m.will_vote_for(candidate))
        .count()
        >= quorum_threshold(members.len())
}

/// Positive when the lhs log is more recent (`compareLog`).
pub fn compare_log(
    lhs_log_leadership_term_id: i64,
    lhs_log_position: i64,
    rhs_log_leadership_term_id: i64,
    rhs_log_position: i64,
) -> i32 {
    match (lhs_log_leadership_term_id, lhs_log_position)
        .cmp(&(rhs_log_leadership_term_id, rhs_log_position))
    {
        std::cmp::Ordering::Greater => 1,
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
    }
}

fn compare_log_members(lhs: &ClusterMember, rhs: &ClusterMember) -> i32 {
    compare_log(
        lhs.leadership_term_id,
        lhs.log_position,
        rhs.leadership_term_id,
        rhs.log_position,
    )
}

/// The member with `member_id`.
pub fn find_member(members: &[ClusterMember], member_id: i32) -> Option<&ClusterMember> {
    members.iter().find(|m| m.id == member_id)
}

/// Marks the leader (`setIsLeader`).
pub fn set_is_leader(members: &mut [ClusterMember], leader_member_id: i32) {
    for m in members {
        m.is_leader = m.id == leader_member_id;
    }
}

/// This node's member: by id in `members`, else parsed from `member_endpoints`; checks the
/// endpoints agree (`determineMember`).
pub fn determine_member(
    members: &[ClusterMember],
    member_id: i32,
    member_endpoints: &str,
) -> Result<ClusterMember, ClusterMemberError> {
    let found = if member_id as i64 != NULL_VALUE {
        find_member(members, member_id).cloned()
    } else {
        None
    };
    match found {
        None if members.is_empty() => {
            ClusterMember::parse_endpoints(NULL_VALUE as i32, member_endpoints)
        }
        None => Err(ClusterMemberError(format!(
            "memberId={member_id} not found in clusterMembers"
        ))),
        Some(member) => {
            if !member_endpoints.is_empty() {
                let e = ClusterMember::parse_endpoints(NULL_VALUE as i32, member_endpoints)?;
                let same = member.ingress_endpoint == e.ingress_endpoint
                    && member.consensus_endpoint == e.consensus_endpoint
                    && member.log_endpoint == e.log_endpoint
                    && member.catchup_endpoint == e.catchup_endpoint
                    && member.archive_endpoint == e.archive_endpoint;
                if !same {
                    return Err(ClusterMemberError(format!(
                        "clusterMembers and endpoints differ: {} != {member_endpoints}",
                        member.endpoints
                    )));
                }
            }
            Ok(member)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = "0,in:1,con:1,log:1,catch:1,arc:1|1,in:2,con:2,log:2,catch:2,arc:2,arcresp:2|2,in:3,con:3,log:3,catch:3,arc:3,arcresp:3,egr:3";

    #[test]
    fn parses_and_encodes_members() {
        let members = ClusterMember::parse(CONFIG).unwrap();
        assert_eq!(members.len(), 3);
        assert_eq!(members[1].consensus_endpoint, "con:2");
        assert_eq!(
            members[1].archive_response_endpoint.as_deref(),
            Some("arcresp:2")
        );
        assert_eq!(
            members[2].egress_response_endpoint.as_deref(),
            Some("egr:3")
        );
        assert_eq!(ClusterMember::encode_as_string(&members), CONFIG);
        assert_eq!(
            ClusterMember::ingress_endpoints(&members),
            "0=in:1,1=in:2,2=in:3"
        );
        assert!(ClusterMember::parse("0,a,b,c,d").is_err());
        assert!(ClusterMember::parse("x,a,b,c,d,e").is_err());
        assert!(ClusterMember::parse("").unwrap().is_empty());
        assert_eq!(
            determine_member(&members, 1, "in:2,con:2,log:2,catch:2,arc:2")
                .unwrap()
                .id,
            1
        );
        assert!(determine_member(&members, 1, "in:9,con:2,log:2,catch:2,arc:2").is_err());
        assert!(determine_member(&members, 7, "").is_err());
    }

    #[test]
    fn consensus_channel_binds_wildcard_control() {
        let members = ClusterMember::parse(
            "0,a:1,localhost:20110,c:1,d:1,e:1|1,a:2,localhost:20111,c:2,d:2,e:2",
        )
        .unwrap();
        let channel = members[1]
            .consensus_channel_from(&members[0], "aeron:udp?term-length=64k", true)
            .unwrap();
        let uri = ChannelUri::parse(&channel).unwrap();
        assert_eq!(uri.get("endpoint"), Some("localhost:20111"));
        assert_eq!(uri.get("control"), Some("localhost:0"));
        assert_eq!(uri.get("term-length"), Some("64k"));
    }

    #[test]
    fn quorum_and_votes() {
        let mut members = ClusterMember::parse(CONFIG).unwrap();
        assert_eq!(quorum_threshold(3), 2);
        assert_eq!(quorum_threshold(4), 3);
        for (m, (term, position)) in members.iter_mut().zip([(1, 100), (1, 300), (0, 900)]) {
            m.leadership_term_id = term;
            m.log_position = position;
            m.time_of_last_append_position_ns = 1_000;
        }
        assert_eq!(quorum_position(&members, 1_500, 1_000), 300);
        assert_eq!(quorum_position(&members, 5_000, 1_000), 0, "inactive");
        assert!(has_quorum_at_position(&members, 1, 100, 1_500, 1_000));
        assert!(!has_quorum_at_position(&members, 1, 200, 1_500, 1_000));
        assert!(has_active_quorum(&members, 1_500, 1_000));
        // Member 1 has the most recent log: a quorum (and all) would vote for it.
        let candidate = members[1].clone();
        assert!(is_quorum_candidate(&members, &candidate));
        assert!(is_unanimous_candidate(&members, &candidate, -1));
        // Member 0 (term 1, 100): member 2 (term 0) and itself would vote; member 1 would not.
        let candidate = members[0].clone();
        assert!(is_quorum_candidate(&members, &candidate));
        assert!(!is_unanimous_candidate(&members, &candidate, -1));
        // Member 2 (term 0, 900) is behind both others.
        let candidate = members[2].clone();
        assert!(!is_quorum_candidate(&members, &candidate));
        become_candidate(&mut members, 5, 1);
        assert!(!is_quorum_leader(&members, 5));
        members[0].vote = Some(true);
        members[0].candidate_term_id = 5;
        assert!(is_quorum_leader(&members, 5));
        assert!(!is_unanimous_leader(&members, 5, -1));
        assert!(is_unanimous_leader(&members, 5, 2));
        members[2].vote = Some(false);
        members[2].candidate_term_id = 5;
        assert!(!is_quorum_leader(&members, 5));
        assert_eq!(compare_log(1, 10, 0, 99), 1);
        assert_eq!(compare_log(1, 10, 1, 11), -1);
        assert_eq!(compare_log(1, 10, 1, 10), 0);
    }
}
