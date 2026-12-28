//! Aeron Cluster client (`io.aeron.cluster.client.AeronCluster` at 1.53.0, Req 26.1-26.4,
//! 26.6).
//!
//! [`AeronCluster::connect`] sends a SessionConnectRequest to the cluster's ingress (to every
//! member when ingress endpoints are configured), answers authenticator challenges, follows
//! REDIRECTs and waits for the SessionEvent OK that carries the cluster session id and the
//! leader. Messages go to the leader's ingress behind a SessionMessageHeader; egress is read
//! with [`AeronCluster::poll_egress`], which also switches the ingress publication to a new
//! leader on a NewLeaderEvent and sends SessionKeepAlives at the keepalive interval.

use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, FragmentAssembler, Header, OfferResult, Publication, Subscription};
use aeron_sbe::cluster::{
    ChallengeResponse, EventCode, Message, NewLeaderEvent, SessionCloseRequest,
    SessionConnectRequest, SessionEvent, SessionKeepAlive, SessionMessageHeader,
};

pub use aeron_client::TryClaim;

/// `Aeron.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;
/// Client protocol version 0.3.0 (`AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION`).
pub const PROTOCOL_SEMANTIC_VERSION: i32 = 3 << 8;
/// Length of the SessionMessageHeader (SBE header + body) in front of every message.
pub const SESSION_HEADER_LENGTH: usize = 32;
/// `AeronCluster.Configuration.INGRESS_STREAM_ID_DEFAULT`.
pub const INGRESS_STREAM_ID_DEFAULT: i32 = 101;
/// `AeronCluster.Configuration.EGRESS_STREAM_ID_DEFAULT`.
pub const EGRESS_STREAM_ID_DEFAULT: i32 = 102;

/// Errors of cluster client operations.
#[derive(Debug, thiserror::Error)]
pub enum ClusterClientError {
    #[error(transparent)]
    Aeron(#[from] aeron_client::AeronError),
    /// No SessionEvent within the message timeout (Req 26.1).
    #[error("{0}")]
    Timeout(String),
    /// The authenticator rejected the session; carries the cluster's message (Req 26.6).
    #[error("authentication rejected: {0}")]
    AuthenticationRejected(String),
    /// The cluster answered ERROR.
    #[error("cluster error: {0}")]
    Cluster(String),
    #[error("cluster client is closed")]
    Closed,
    #[error("protocol error: {0}")]
    Protocol(String),
}

pub type Result<T> = std::result::Result<T, ClusterClientError>;

/// Supplies credentials for the connect request and answers challenges
/// (`CredentialsSupplier`).
pub trait CredentialsSupplier: Send {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        Vec::new()
    }
    fn on_challenge(&mut self, _encoded_challenge: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

/// No credentials (`NullCredentialsSupplier`).
#[derive(Debug, Default)]
pub struct NullCredentialsSupplier;
impl CredentialsSupplier for NullCredentialsSupplier {}

/// Receives egress (`EgressListener`).
pub trait EgressListener {
    /// A message from a clustered service to this session.
    fn on_message(&mut self, cluster_session_id: i64, timestamp: i64, payload: &[u8]);
    /// A SessionEvent for this session (e.g. CLOSED, ERROR).
    fn on_session_event(
        &mut self,
        _correlation_id: i64,
        _cluster_session_id: i64,
        _leadership_term_id: i64,
        _leader_member_id: i32,
        _code: EventCode,
        _detail: &str,
    ) {
    }
    /// The cluster elected a new leader; ingress now goes to it.
    fn on_new_leader(
        &mut self,
        _cluster_session_id: i64,
        _leadership_term_id: i64,
        _leader_member_id: i32,
        _ingress_endpoints: &str,
    ) {
    }
}

/// Client configuration (`AeronCluster.Context`).
pub struct AeronClusterContext {
    /// Ingress channel; with [`ingress_endpoints`](Self::ingress_endpoints) each member's
    /// endpoint is substituted into it.
    pub ingress_channel: String,
    pub ingress_stream_id: i32,
    /// Member ingress endpoints, `id=host:port,...`; `None` for a single ingress channel.
    pub ingress_endpoints: Option<String>,
    /// Egress (response) channel; `endpoint=host:0` is resolved to the bound port.
    pub egress_channel: String,
    pub egress_stream_id: i32,
    /// Message timeout (default 5 s, `MESSAGE_TIMEOUT_DEFAULT_NS`).
    pub message_timeout: Duration,
    /// Interval between SessionKeepAlives sent from [`AeronCluster::poll_egress`] (Req 26.4).
    pub keep_alive_interval: Duration,
    pub client_info: String,
    pub credentials_supplier: Box<dyn CredentialsSupplier>,
}

impl std::fmt::Debug for AeronClusterContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronClusterContext")
            .field("ingress_channel", &self.ingress_channel)
            .field("ingress_stream_id", &self.ingress_stream_id)
            .field("ingress_endpoints", &self.ingress_endpoints)
            .field("egress_channel", &self.egress_channel)
            .field("egress_stream_id", &self.egress_stream_id)
            .field("message_timeout", &self.message_timeout)
            .finish_non_exhaustive()
    }
}

impl Default for AeronClusterContext {
    fn default() -> Self {
        Self {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_stream_id: INGRESS_STREAM_ID_DEFAULT,
            ingress_endpoints: None,
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            egress_stream_id: EGRESS_STREAM_ID_DEFAULT,
            message_timeout: Duration::from_secs(5),
            keep_alive_interval: Duration::from_secs(1),
            client_info: String::new(),
            credentials_supplier: Box::new(NullCredentialsSupplier),
        }
    }
}

/// Parses `id=endpoint,...` (`ClusterMember.ingressEndpoints`).
pub fn parse_ingress_endpoints(endpoints: &str) -> Result<BTreeMap<i32, String>> {
    endpoints
        .split(',')
        .filter(|e| !e.is_empty())
        .map(|e| {
            let (id, endpoint) = e
                .split_once('=')
                .ok_or_else(|| ClusterClientError::Protocol(format!("invalid endpoint: {e}")))?;
            let id = id
                .trim()
                .parse()
                .map_err(|_| ClusterClientError::Protocol(format!("invalid member id: {e}")))?;
            Ok((id, endpoint.trim().to_string()))
        })
        .collect()
}

/// `channel` with its `endpoint` parameter set to `endpoint`.
pub fn channel_with_endpoint(channel: &str, endpoint: &str) -> String {
    let (media, params) = channel.split_once('?').unwrap_or((channel, ""));
    let mut params: Vec<String> = params
        .split('|')
        .filter(|p| !p.is_empty() && !p.starts_with("endpoint="))
        .map(str::to_string)
        .collect();
    params.push(format!("endpoint={endpoint}"));
    format!("{media}?{}", params.join("|"))
}

/// A connected cluster session.
pub struct AeronCluster<'a> {
    aeron: &'a Aeron,
    ingress_channel: String,
    ingress_stream_id: i32,
    /// Member id -> ingress endpoint, when configured.
    endpoints: BTreeMap<i32, String>,
    ingress: Publication,
    egress: Subscription,
    cluster_session_id: i64,
    leadership_term_id: i64,
    leader_member_id: i32,
    keep_alive_interval: Duration,
    last_keep_alive: Instant,
    closed: bool,
}

impl std::fmt::Debug for AeronCluster<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeronCluster")
            .field("cluster_session_id", &self.cluster_session_id)
            .field("leadership_term_id", &self.leadership_term_id)
            .field("leader_member_id", &self.leader_member_id)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

fn encode(message: &Message) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    message
        .encode(&mut bytes)
        .map_err(|e| ClusterClientError::Protocol(e.to_string()))?;
    Ok(bytes)
}

/// Polls `subscription` once, decoding complete messages (with their raw bytes).
fn poll_messages(subscription: &Subscription, limit: usize) -> Vec<(Message, Vec<u8>)> {
    let mut got = Vec::new();
    let mut assembler = FragmentAssembler::new(|b: &[u8], _: &Header<'_>| {
        if let Ok(m) = Message::decode(b) {
            got.push((m, b.to_vec()));
        }
    });
    subscription.poll(|b, h| assembler.on_fragment(b, h), limit);
    drop(assembler);
    got
}

/// The host of `endpoint=<host>:0` in a channel, if its port is a wildcard.
fn wildcard_endpoint_host(channel: &str) -> Option<String> {
    let params = channel.split_once('?')?.1;
    params
        .split('|')
        .find_map(|p| p.strip_prefix("endpoint="))
        .and_then(|e| e.strip_suffix(":0"))
        .map(str::to_string)
}

/// Connect state: ingress publications by member id (`None` = the single ingress channel).
struct Connecting {
    publications: BTreeMap<Option<i32>, Publication>,
    /// Members the connect request was sent to.
    sent: Vec<Option<i32>>,
    /// Redirects received since the request was last sent to all members.
    redirects: usize,
    /// When to send the request again, once every member has redirected.
    resend_at: Option<Instant>,
}

/// Pause before asking again when no member was the leader, i.e. during an election.
const RESEND_INTERVAL: Duration = Duration::from_millis(100);

impl Connecting {
    /// Asks every member again once all of those asked have answered with a redirect: none of
    /// them was the leader, so no session was opened, but one may be the leader by now.
    /// (Upstream asks again after each redirect.)
    fn await_resend(&mut self) {
        // A member that went away will not answer.
        let publications = &self.publications;
        self.sent
            .retain(|m| publications.get(m).is_some_and(|p| p.is_connected()));
        if self.redirects == 0 || self.redirects < self.sent.len() {
            return;
        }
        let at = *self
            .resend_at
            .get_or_insert_with(|| Instant::now() + RESEND_INTERVAL);
        if Instant::now() >= at {
            self.sent.clear();
            self.redirects = 0;
            self.resend_at = None;
        }
    }
}

impl<'a> AeronCluster<'a> {
    /// Connects to the cluster (Req 26.1): waits for the SessionEvent OK with the cluster
    /// session id and leader member id within the message timeout.
    pub fn connect(aeron: &'a Aeron, mut ctx: AeronClusterContext) -> Result<Self> {
        let deadline = Instant::now() + ctx.message_timeout;
        let egress = aeron.add_subscription(&ctx.egress_channel, ctx.egress_stream_id)?;
        let response_channel = match wildcard_endpoint_host(&ctx.egress_channel) {
            Some(host) => loop {
                if let Some(resolved) = egress.resolved_endpoint() {
                    let port = resolved.rsplit(':').next().unwrap_or("0").to_string();
                    break ctx.egress_channel.replacen(
                        &format!("endpoint={host}:0"),
                        &format!("endpoint={host}:{port}"),
                        1,
                    );
                }
                if Instant::now() >= deadline {
                    return Err(ClusterClientError::Timeout(format!(
                        "cluster connect timeout: egress channel not bound: {}",
                        ctx.egress_channel
                    )));
                }
                thread::sleep(Duration::from_millis(1));
            },
            None => ctx.egress_channel.clone(),
        };
        let mut endpoints = match &ctx.ingress_endpoints {
            Some(e) => parse_ingress_endpoints(e)?,
            None => BTreeMap::new(),
        };
        let mut connecting = Connecting {
            publications: BTreeMap::new(),
            sent: Vec::new(),
            redirects: 0,
            resend_at: None,
        };
        if endpoints.is_empty() {
            connecting.publications.insert(
                None,
                aeron.add_publication(&ctx.ingress_channel, ctx.ingress_stream_id)?,
            );
        } else {
            for (id, endpoint) in &endpoints {
                let channel = channel_with_endpoint(&ctx.ingress_channel, endpoint);
                connecting.publications.insert(
                    Some(*id),
                    aeron.add_publication(&channel, ctx.ingress_stream_id)?,
                );
            }
        }
        let correlation_id = aeron.next_correlation_id();
        let connect_request = encode(&Message::SessionConnectRequest(SessionConnectRequest {
            correlation_id,
            response_stream_id: ctx.egress_stream_id,
            version: PROTOCOL_SEMANTIC_VERSION,
            response_channel,
            encoded_credentials: ctx.credentials_supplier.encoded_credentials(),
            client_info: ctx.client_info.clone(),
        }))?;

        let ok = loop {
            if Instant::now() >= deadline {
                return Err(ClusterClientError::Timeout(format!(
                    "cluster connect timeout: no SessionEvent within {:?} (correlationId={correlation_id})",
                    ctx.message_timeout
                )));
            }
            connecting.await_resend();
            // Send the connect request to every member whose publication is connected.
            for (member, publication) in &connecting.publications {
                if !connecting.sent.contains(member)
                    && publication.is_connected()
                    && matches!(publication.offer(&connect_request), Ok(r) if r.is_success())
                {
                    connecting.sent.push(*member);
                }
            }
            let mut ok = None;
            for (message, _) in poll_messages(&egress, 10) {
                match message {
                    Message::SessionEvent(e) if e.correlation_id == correlation_id => {
                        match e.code {
                            EventCode::Ok => ok = Some(e),
                            EventCode::Redirect => {
                                // Learn the members from the follower and connect to the leader.
                                if let Ok(learned) = parse_ingress_endpoints(&e.detail) {
                                    if !learned.is_empty() {
                                        endpoints = learned;
                                    }
                                }
                                let leader = Some(e.leader_member_id);
                                if e.leader_member_id >= 0
                                    && !connecting.publications.contains_key(&leader)
                                {
                                    if let Some(endpoint) = endpoints.get(&e.leader_member_id) {
                                        let channel =
                                            channel_with_endpoint(&ctx.ingress_channel, endpoint);
                                        connecting.publications.insert(
                                            leader,
                                            aeron
                                                .add_publication(&channel, ctx.ingress_stream_id)?,
                                        );
                                    }
                                }
                                connecting.redirects += 1;
                            }
                            EventCode::AuthenticationRejected => {
                                return Err(ClusterClientError::AuthenticationRejected(e.detail))
                            }
                            EventCode::Error => return Err(ClusterClientError::Cluster(e.detail)),
                            _ => {}
                        }
                    }
                    Message::Challenge(c) if c.correlation_id == correlation_id => {
                        let response = encode(&Message::ChallengeResponse(ChallengeResponse {
                            correlation_id,
                            cluster_session_id: c.cluster_session_id,
                            encoded_credentials: ctx
                                .credentials_supplier
                                .on_challenge(&c.encoded_challenge),
                        }))?;
                        for publication in connecting.publications.values() {
                            if publication.is_connected() {
                                let _ = publication.offer(&response);
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Some(ok) = ok {
                break ok;
            }
            thread::sleep(Duration::from_millis(1));
        };
        let SessionEvent {
            cluster_session_id,
            leadership_term_id,
            leader_member_id,
            ..
        } = ok;
        // Keep the leader's publication; close the others.
        let leader_key = if endpoints.is_empty()
            || !connecting
                .publications
                .contains_key(&Some(leader_member_id))
        {
            connecting.publications.keys().next().copied().flatten()
        } else {
            Some(leader_member_id)
        };
        let ingress = connecting
            .publications
            .remove(&leader_key)
            .or_else(|| connecting.publications.pop_first().map(|(_, p)| p))
            .ok_or_else(|| ClusterClientError::Protocol("no ingress publication".into()))?;
        for publication in connecting.publications.values() {
            publication.close();
        }
        Ok(Self {
            aeron,
            ingress_channel: ctx.ingress_channel,
            ingress_stream_id: ctx.ingress_stream_id,
            endpoints,
            ingress,
            egress,
            cluster_session_id,
            leadership_term_id,
            leader_member_id,
            keep_alive_interval: ctx.keep_alive_interval,
            last_keep_alive: Instant::now(),
            closed: false,
        })
    }

    pub fn cluster_session_id(&self) -> i64 {
        self.cluster_session_id
    }
    pub fn leadership_term_id(&self) -> i64 {
        self.leadership_term_id
    }
    pub fn leader_member_id(&self) -> i32 {
        self.leader_member_id
    }
    pub fn is_closed(&self) -> bool {
        self.closed
    }
    pub fn ingress_publication(&self) -> &Publication {
        &self.ingress
    }
    pub fn egress_subscription(&self) -> &Subscription {
        &self.egress
    }
    /// Member ingress endpoints as last learned from the cluster.
    pub fn ingress_endpoints(&self) -> &BTreeMap<i32, String> {
        &self.endpoints
    }

    fn session_header(&self) -> [u8; SESSION_HEADER_LENGTH] {
        let mut bytes = Vec::with_capacity(SESSION_HEADER_LENGTH);
        SessionMessageHeader {
            leadership_term_id: self.leadership_term_id,
            cluster_session_id: self.cluster_session_id,
            timestamp: 0,
        }
        .encode(&mut bytes)
        .expect("fixed length header encodes");
        bytes.try_into().expect("header is 32 bytes")
    }

    /// Sends `payload` to the clustered services behind a SessionMessageHeader (Req 26.2);
    /// returns the publication result (a position on success).
    pub fn offer(&mut self, payload: &[u8]) -> Result<OfferResult> {
        if self.closed {
            return Err(ClusterClientError::Closed);
        }
        let header = self.session_header();
        self.ingress
            .offer_vectored(&[&header, payload], None)
            .map_err(|e| ClusterClientError::Protocol(e.to_string()))
    }

    /// Claims `length` bytes for a zero-copy message (Req 26.2). The SessionMessageHeader is
    /// already written: the caller writes its payload at [`SESSION_HEADER_LENGTH`] and
    /// commits the claim.
    pub fn try_claim(&mut self, length: usize) -> Result<TryClaim<'static>> {
        if self.closed {
            return Err(ClusterClientError::Closed);
        }
        let header = self.session_header();
        let mut claim = self
            .ingress
            .try_claim(SESSION_HEADER_LENGTH + length)
            .map_err(|e| ClusterClientError::Protocol(e.to_string()))?;
        if let TryClaim::Claimed { claim, .. } = &mut claim {
            claim.put_bytes(0, &header);
        }
        Ok(claim)
    }

    /// Sends a SessionKeepAlive (Req 26.4); `false` when it could not be sent now.
    pub fn send_keep_alive(&mut self) -> bool {
        if self.closed {
            return false;
        }
        let Ok(bytes) = encode(&Message::SessionKeepAlive(SessionKeepAlive {
            leadership_term_id: self.leadership_term_id,
            cluster_session_id: self.cluster_session_id,
        })) else {
            return false;
        };
        let sent = matches!(self.ingress.offer(&bytes), Ok(r) if r.is_success());
        if sent {
            self.last_keep_alive = Instant::now();
        }
        sent
    }

    /// Polls egress, delivering messages and events to `listener`; switches ingress to a new
    /// leader (Req 26.3) and sends a keepalive when the interval elapsed (Req 26.4).
    pub fn poll_egress(&mut self, listener: &mut dyn EgressListener) -> usize {
        if self.closed {
            return 0;
        }
        let messages = poll_messages(&self.egress, 10);
        let work = messages.len();
        for (message, bytes) in messages {
            match message {
                Message::SessionMessageHeader(h)
                    if h.cluster_session_id == self.cluster_session_id =>
                {
                    let payload = &bytes[bytes.len().min(SESSION_HEADER_LENGTH)..];
                    listener.on_message(h.cluster_session_id, h.timestamp, payload);
                }
                Message::SessionEvent(e) if e.cluster_session_id == self.cluster_session_id => {
                    if e.code == EventCode::Closed {
                        self.closed = true;
                    }
                    listener.on_session_event(
                        e.correlation_id,
                        e.cluster_session_id,
                        e.leadership_term_id,
                        e.leader_member_id,
                        e.code,
                        &e.detail,
                    );
                }
                Message::NewLeaderEvent(e) if e.cluster_session_id == self.cluster_session_id => {
                    self.on_new_leader(&e);
                    listener.on_new_leader(
                        e.cluster_session_id,
                        e.leadership_term_id,
                        e.leader_member_id,
                        &e.ingress_endpoints,
                    );
                }
                _ => {}
            }
        }
        if !self.closed && self.last_keep_alive.elapsed() >= self.keep_alive_interval {
            self.send_keep_alive();
        }
        work
    }

    /// Switches the ingress publication to the new leader (`onNewLeader`).
    fn on_new_leader(&mut self, e: &NewLeaderEvent) {
        self.leadership_term_id = e.leadership_term_id;
        let leader_changed = e.leader_member_id != self.leader_member_id;
        self.leader_member_id = e.leader_member_id;
        if let Ok(learned) = parse_ingress_endpoints(&e.ingress_endpoints) {
            if !learned.is_empty() {
                self.endpoints = learned;
            }
        }
        if !leader_changed || self.ingress_channel.starts_with("aeron:ipc") {
            return;
        }
        if let Some(endpoint) = self.endpoints.get(&e.leader_member_id) {
            let channel = channel_with_endpoint(&self.ingress_channel, endpoint);
            if let Ok(publication) = self.aeron.add_publication(&channel, self.ingress_stream_id) {
                let old = std::mem::replace(&mut self.ingress, publication);
                old.close();
            }
        }
    }

    /// Closes the session (SessionCloseRequest) and the client's publication and subscription.
    pub fn close(&mut self) {
        if self.closed {
            self.ingress.close();
            self.egress.close();
            return;
        }
        self.closed = true;
        if let Ok(bytes) = encode(&Message::SessionCloseRequest(SessionCloseRequest {
            leadership_term_id: self.leadership_term_id,
            cluster_session_id: self.cluster_session_id,
        })) {
            let _ = self.ingress.offer(&bytes);
        }
        self.ingress.close();
        self.egress.close();
    }
}

impl Drop for AeronCluster<'_> {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_parse_and_substitute() {
        let e = parse_ingress_endpoints("0=localhost:20110,1=localhost:20111").unwrap();
        assert_eq!(e[&1], "localhost:20111");
        assert!(parse_ingress_endpoints("x").is_err());
        assert_eq!(
            channel_with_endpoint("aeron:udp?term-length=64k", "h:1"),
            "aeron:udp?term-length=64k|endpoint=h:1"
        );
        assert_eq!(
            channel_with_endpoint("aeron:udp?endpoint=a:2|mtu=1408", "h:1"),
            "aeron:udp?mtu=1408|endpoint=h:1"
        );
        assert_eq!(
            channel_with_endpoint("aeron:udp", "h:1"),
            "aeron:udp?endpoint=h:1"
        );
    }
}
