//! Consensus messaging between cluster members (`ConsensusPublisher` / `ConsensusAdapter` at
//! 1.53.0): SBE cluster codecs over a per-member transport (Req 22.2).
//!
//! The transport is a trait so the deterministic simulation harness can deliver messages in
//! memory; [`AeronConsensusTransport`] sends over exclusive publications to each member's
//! consensus channel and [`AeronConsensusAdapter`] polls the consensus subscription.

use std::collections::HashMap;

use aeron_client::{
    Aeron, AeronError, ExclusivePublication, FragmentAssembler, Header, Subscription,
};
use aeron_sbe::cluster::{
    AppendPosition, BackupQuery, BooleanType, CanvassPosition, CatchupPosition, ChallengeResponse,
    CommitPosition, HeartbeatRequest, Message, NewLeadershipTerm, RequestVote, StopCatchup,
    TerminationAck, TerminationPosition, Vote,
};

use crate::cluster_member::ClusterMember;

/// Consensus protocol version 1.0.0 (`ConsensusModule.Configuration.PROTOCOL_SEMANTIC_VERSION`).
pub const PROTOCOL_SEMANTIC_VERSION: i32 = 1 << 16;
/// Offer attempts per message (`ConsensusPublisher.SEND_ATTEMPTS`).
pub const SEND_ATTEMPTS: usize = 3;
/// `ConsensusModule.Configuration.CONSENSUS_STREAM_ID_DEFAULT`.
pub const CONSENSUS_STREAM_ID_DEFAULT: i32 = 108;
/// `AppendPosition` flag: the follower is gracefully closing.
pub const APPEND_POSITION_FLAG_NONE: u8 = 0;

/// Sends encoded consensus messages to members.
pub trait ConsensusTransport {
    /// One send attempt of `bytes` to `member_id`; `false` when not sent (back pressure, not
    /// connected or unknown member).
    fn send(&mut self, member_id: i32, bytes: &[u8]) -> bool;
}

/// Consensus messages (`ConsensusAdapter` dispatch targets).
#[derive(Debug, Clone, PartialEq)]
pub enum ConsensusMessage {
    CanvassPosition(CanvassPosition),
    RequestVote(RequestVote),
    Vote(Vote),
    NewLeadershipTerm(NewLeadershipTerm),
    AppendPosition(AppendPosition),
    CommitPosition(CommitPosition),
    CatchupPosition(CatchupPosition),
    StopCatchup(StopCatchup),
    TerminationPosition(TerminationPosition),
    TerminationAck(TerminationAck),
    /// From a cluster backup, not from a member.
    BackupQuery(BackupQuery),
    /// A cluster backup's answer to the authenticator's challenge.
    ChallengeResponse(ChallengeResponse),
    HeartbeatRequest(HeartbeatRequest),
}

impl ConsensusMessage {
    /// Encodes with the SBE message header.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(128);
        let result = match self {
            Self::CanvassPosition(m) => m.encode(&mut out),
            Self::RequestVote(m) => m.encode(&mut out),
            Self::Vote(m) => m.encode(&mut out),
            Self::NewLeadershipTerm(m) => m.encode(&mut out),
            Self::AppendPosition(m) => m.encode(&mut out),
            Self::CommitPosition(m) => m.encode(&mut out),
            Self::CatchupPosition(m) => m.encode(&mut out),
            Self::StopCatchup(m) => m.encode(&mut out),
            Self::TerminationPosition(m) => m.encode(&mut out),
            Self::TerminationAck(m) => m.encode(&mut out),
            Self::BackupQuery(m) => m.encode(&mut out),
            Self::ChallengeResponse(m) => m.encode(&mut out),
            Self::HeartbeatRequest(m) => m.encode(&mut out),
        };
        result.expect("consensus messages have bounded fields");
        out
    }

    /// Decodes a consensus message; other cluster messages and unknown templates give `None`.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        Some(match Message::decode(bytes).ok()? {
            Message::CanvassPosition(m) => Self::CanvassPosition(m),
            Message::RequestVote(m) => Self::RequestVote(m),
            Message::Vote(m) => Self::Vote(m),
            Message::NewLeadershipTerm(m) => Self::NewLeadershipTerm(m),
            Message::AppendPosition(m) => Self::AppendPosition(m),
            Message::CommitPosition(m) => Self::CommitPosition(m),
            Message::CatchupPosition(m) => Self::CatchupPosition(m),
            Message::StopCatchup(m) => Self::StopCatchup(m),
            Message::TerminationPosition(m) => Self::TerminationPosition(m),
            Message::TerminationAck(m) => Self::TerminationAck(m),
            Message::BackupQuery(m) => Self::BackupQuery(m),
            Message::ChallengeResponse(m) => Self::ChallengeResponse(m),
            Message::HeartbeatRequest(m) => Self::HeartbeatRequest(m),
            _ => return None,
        })
    }
}

/// Encodes and sends consensus messages with upstream's retry policy (`ConsensusPublisher`).
#[derive(Debug, Default)]
pub struct ConsensusPublisher;

impl ConsensusPublisher {
    /// Sends `message` to `member_id`, trying [`SEND_ATTEMPTS`] times.
    pub fn send(
        &self,
        transport: &mut dyn ConsensusTransport,
        member_id: i32,
        message: &ConsensusMessage,
    ) -> bool {
        let bytes = message.encode();
        (0..SEND_ATTEMPTS).any(|_| transport.send(member_id, &bytes))
    }

    pub fn canvass_position(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        log_leadership_term_id: i64,
        log_position: i64,
        leadership_term_id: i64,
        follower_member_id: i32,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::CanvassPosition(CanvassPosition {
                log_leadership_term_id,
                log_position,
                leadership_term_id,
                follower_member_id,
                protocol_version: PROTOCOL_SEMANTIC_VERSION,
            }),
        )
    }

    pub fn request_vote(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        log_leadership_term_id: i64,
        log_position: i64,
        candidate_term_id: i64,
        candidate_member_id: i32,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::RequestVote(RequestVote {
                log_leadership_term_id,
                log_position,
                candidate_term_id,
                candidate_member_id,
                protocol_version: PROTOCOL_SEMANTIC_VERSION,
            }),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn place_vote(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        candidate_term_id: i64,
        log_leadership_term_id: i64,
        log_position: i64,
        candidate_member_id: i32,
        follower_member_id: i32,
        vote: bool,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::Vote(Vote {
                candidate_term_id,
                log_leadership_term_id,
                log_position,
                candidate_member_id,
                follower_member_id,
                vote: if vote {
                    BooleanType::True
                } else {
                    BooleanType::False
                },
            }),
        )
    }

    pub fn new_leadership_term(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        message: NewLeadershipTerm,
    ) -> bool {
        self.send(transport, to, &ConsensusMessage::NewLeadershipTerm(message))
    }

    pub fn append_position(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        log_position: i64,
        follower_member_id: i32,
        flags: u8,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::AppendPosition(AppendPosition {
                leadership_term_id,
                log_position,
                follower_member_id,
                flags,
            }),
        )
    }

    pub fn commit_position(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        log_position: i64,
        leader_member_id: i32,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::CommitPosition(CommitPosition {
                leadership_term_id,
                log_position,
                leader_member_id,
            }),
        )
    }

    pub fn catchup_position(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        log_position: i64,
        follower_member_id: i32,
        catchup_endpoint: &str,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::CatchupPosition(CatchupPosition {
                leadership_term_id,
                log_position,
                follower_member_id,
                catchup_endpoint: catchup_endpoint.to_string(),
            }),
        )
    }

    pub fn stop_catchup(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        follower_member_id: i32,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::StopCatchup(StopCatchup {
                leadership_term_id,
                follower_member_id,
            }),
        )
    }

    pub fn termination_position(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        log_position: i64,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::TerminationPosition(TerminationPosition {
                leadership_term_id,
                log_position,
            }),
        )
    }

    pub fn termination_ack(
        &self,
        transport: &mut dyn ConsensusTransport,
        to: i32,
        leadership_term_id: i64,
        log_position: i64,
        member_id: i32,
    ) -> bool {
        self.send(
            transport,
            to,
            &ConsensusMessage::TerminationAck(TerminationAck {
                leadership_term_id,
                log_position,
                member_id,
            }),
        )
    }
}

/// Consensus transport over Aeron: one exclusive publication per other member, on the
/// member's consensus channel (`ClusterMember.addConsensusPublications`).
pub struct AeronConsensusTransport {
    publications: HashMap<i32, ExclusivePublication>,
}

impl std::fmt::Debug for AeronConsensusTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronConsensusTransport")
            .field("members", &self.publications.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl AeronConsensusTransport {
    /// Adds publications to every member other than `this_member`; the channel is recorded
    /// in each member's `consensus_channel`.
    pub fn connect(
        aeron: &Aeron,
        members: &mut [ClusterMember],
        this_member_id: i32,
        channel_template: &str,
        stream_id: i32,
        bind_consensus_control: bool,
    ) -> Result<Self, AeronError> {
        let this_member = members
            .iter()
            .find(|m| m.id == this_member_id)
            .cloned()
            .ok_or_else(|| AeronError::Conductor(format!("unknown member {this_member_id}")))?;
        let mut publications = HashMap::new();
        for member in members.iter_mut().filter(|m| m.id != this_member_id) {
            let channel = member
                .consensus_channel_from(&this_member, channel_template, bind_consensus_control)
                .map_err(|e| AeronError::Conductor(e.to_string()))?;
            let publication = aeron.add_exclusive_publication(&channel, stream_id)?;
            member.consensus_channel = Some(channel);
            publications.insert(member.id, publication);
        }
        Ok(Self { publications })
    }

    /// The publication to `member_id`.
    pub fn publication(&self, member_id: i32) -> Option<&ExclusivePublication> {
        self.publications.get(&member_id)
    }
}

impl ConsensusTransport for AeronConsensusTransport {
    fn send(&mut self, member_id: i32, bytes: &[u8]) -> bool {
        self.publications
            .get_mut(&member_id)
            .is_some_and(|p| matches!(p.offer(bytes), Ok(r) if r.is_success()))
    }
}

/// Polls the consensus subscription and hands decoded messages to a handler
/// (`ConsensusAdapter`).
pub struct AeronConsensusAdapter {
    subscription: Subscription,
}

impl std::fmt::Debug for AeronConsensusAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronConsensusAdapter")
            .finish_non_exhaustive()
    }
}

impl AeronConsensusAdapter {
    /// Subscribes to this member's consensus endpoint on `channel_template`.
    pub fn subscribe(
        aeron: &Aeron,
        this_member: &ClusterMember,
        channel_template: &str,
        stream_id: i32,
    ) -> Result<Self, AeronError> {
        let mut uri = aeron_protocol::ChannelUri::parse(channel_template)
            .map_err(|e| AeronError::Conductor(e.to_string()))?;
        uri.put("endpoint", this_member.consensus_endpoint.clone());
        let subscription = aeron.add_subscription(&uri.to_string(), stream_id)?;
        Ok(Self { subscription })
    }

    /// Polls up to `fragment_limit` fragments; returns fragments read.
    pub fn poll(&self, fragment_limit: usize, mut handler: impl FnMut(ConsensusMessage)) -> usize {
        let mut messages = Vec::new();
        let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
            if let Some(m) = ConsensusMessage::decode(b) {
                messages.push(m);
            }
        });
        let fragments = self
            .subscription
            .poll(|b, h| assembler.on_fragment(b, h), fragment_limit);
        drop(assembler);
        for m in messages {
            handler(m);
        }
        fragments
    }

    /// The consensus subscription.
    pub fn subscription(&self) -> &Subscription {
        &self.subscription
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records sends; fails the first `fail` attempts.
    struct Recorder {
        sent: Vec<(i32, Vec<u8>)>,
        fail: usize,
    }

    impl ConsensusTransport for Recorder {
        fn send(&mut self, member_id: i32, bytes: &[u8]) -> bool {
            if self.fail > 0 {
                self.fail -= 1;
                return false;
            }
            self.sent.push((member_id, bytes.to_vec()));
            true
        }
    }

    #[test]
    fn messages_round_trip_through_the_publisher() {
        let mut t = Recorder {
            sent: Vec::new(),
            fail: 0,
        };
        let p = ConsensusPublisher;
        assert!(p.canvass_position(&mut t, 1, 2, 3, 4, 5));
        assert!(p.request_vote(&mut t, 1, 2, 3, 4, 5));
        assert!(p.place_vote(&mut t, 2, 7, 6, 5, 4, 3, true));
        assert!(p.append_position(&mut t, 0, 9, 1024, 2, 0));
        assert!(p.commit_position(&mut t, 1, 9, 2048, 0));
        assert!(p.catchup_position(&mut t, 0, 9, 512, 2, "localhost:9999"));
        assert!(p.stop_catchup(&mut t, 2, 9, 2));
        assert!(p.termination_position(&mut t, 1, 9, 4096));
        assert!(p.termination_ack(&mut t, 0, 9, 4096, 1));
        let decoded: Vec<ConsensusMessage> = t
            .sent
            .iter()
            .map(|(_, b)| ConsensusMessage::decode(b).unwrap())
            .collect();
        assert_eq!(
            decoded[0],
            ConsensusMessage::CanvassPosition(CanvassPosition {
                log_leadership_term_id: 2,
                log_position: 3,
                leadership_term_id: 4,
                follower_member_id: 5,
                protocol_version: PROTOCOL_SEMANTIC_VERSION,
            })
        );
        assert!(
            matches!(&decoded[2], ConsensusMessage::Vote(v) if v.vote == BooleanType::True && v.candidate_term_id == 7)
        );
        assert!(
            matches!(&decoded[5], ConsensusMessage::CatchupPosition(c) if c.catchup_endpoint == "localhost:9999")
        );
        assert_eq!(
            t.sent.iter().map(|(m, _)| *m).collect::<Vec<_>>(),
            vec![1, 1, 2, 0, 1, 0, 2, 1, 0]
        );
    }

    #[test]
    fn publisher_retries_then_gives_up() {
        let p = ConsensusPublisher;
        let mut t = Recorder {
            sent: Vec::new(),
            fail: 2,
        };
        assert!(
            p.commit_position(&mut t, 1, 1, 1, 1),
            "third attempt succeeds"
        );
        let mut t = Recorder {
            sent: Vec::new(),
            fail: 3,
        };
        assert!(!p.commit_position(&mut t, 1, 1, 1, 1));
        assert!(t.sent.is_empty());
    }
}
