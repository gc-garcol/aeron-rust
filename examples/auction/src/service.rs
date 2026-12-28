//! The clustered service: runs the [`Engine`] on the cluster log, answers the sender and tells
//! every session about changes.
//!
//! The state depends on the log only. Telemetry is a side effect outside of it, and left out while
//! a member replays old log after a restart.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use aeron_cluster::election::Role;
use aeron_cluster::{ClientSession, Cluster, ClusteredService};
use aeron_sbe::cluster::CloseReason;
use opentelemetry::metrics::{Counter, Gauge, Histogram};
use opentelemetry::trace::{Span, SpanKind, Status as SpanStatus, TraceContextExt, Tracer};
use opentelemetry::{global::BoxedTracer, KeyValue};

use crate::domain::{Applied, Command, Engine, Event, Reject};
use crate::protocol::{Ask, Reply, Request, AUCTIONS_PER_PAGE, BIDS_PER_MESSAGE};
use crate::{snapshot, telemetry};

/// Messages older than this are a replay.
const REPLAY_MS: i64 = 5_000;

struct Instruments {
    tracer: BoxedTracer,
    commands: Counter<u64>,
    apply: Histogram<f64>,
    open: Gauge<u64>,
}

impl Instruments {
    fn new() -> Self {
        let meter = telemetry::meter();
        Self {
            tracer: telemetry::tracer(),
            commands: meter
                .u64_counter("auction.commands")
                .with_description("Commands applied by this member")
                .build(),
            apply: telemetry::latency(
                "auction.apply.duration",
                "Time to apply a command to the state, answers included",
                telemetry::APPLY_BUCKETS,
            ),
            open: meter
                .u64_gauge("auction.open")
                .with_description("Open auctions")
                .build(),
        }
    }
}

pub struct AuctionService {
    member: i32,
    /// Shared only by a standby, which shows its progress.
    engine: Arc<Mutex<Engine>>,
    is_standby: bool,
    instruments: Instruments,
}

impl std::fmt::Debug for AuctionService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuctionService")
            .field("member", &self.member)
            .finish_non_exhaustive()
    }
}

impl AuctionService {
    pub fn new(member: i32) -> Self {
        Self {
            member,
            engine: Arc::default(),
            is_standby: false,
            instruments: Instruments::new(),
        }
    }

    /// The service of a standby, with its state in reach of other threads.
    pub fn standby(member: i32, engine: Arc<Mutex<Engine>>) -> Self {
        Self {
            engine,
            is_standby: true,
            ..Self::new(member)
        }
    }

    fn role(&self, cluster: &dyn Cluster) -> &'static str {
        if self.is_standby {
            return "standby";
        }
        match cluster.role() {
            Role::Leader => "leader",
            Role::Candidate => "candidate",
            Role::Follower => "follower",
        }
    }

    fn command(
        &self,
        engine: &mut Engine,
        cluster: &mut dyn Cluster,
        session: Option<i64>,
        request: Request,
        command: Command,
    ) {
        let started = Instant::now();
        let name = command.name();
        let auction = match &command {
            Command::Create { .. } => None,
            Command::Bid { auction_id, .. } | Command::Cancel { auction_id, .. } => {
                Some(*auction_id)
            }
        };
        let parent = telemetry::from_wire(&request.trace);
        let traced = parent.span().span_context().is_sampled() && is_live(cluster);
        let mut span = traced.then(|| {
            self.instruments
                .tracer
                .span_builder(format!("apply {name}"))
                .with_kind(SpanKind::Consumer)
                .with_attributes([
                    KeyValue::new("cluster.member", i64::from(self.member)),
                    KeyValue::new("cluster.role", self.role(cluster)),
                    KeyValue::new("cluster.log_position", cluster.log_position()),
                    // From the leader's clock when it took the command into the log.
                    KeyValue::new("cluster.log_to_apply_ms", now_ms() - cluster.time()),
                ])
                .start_with_context(&self.instruments.tracer, &parent)
        });

        let result = engine.handle(command, cluster.time());
        let outcome = result.as_ref().map_or_else(|r| r.name(), |_| "ok");
        let reply = match &result {
            Ok(applied) => Reply::Done {
                correlation: request.correlation,
                auction_id: applied.auction_id,
            },
            Err(reject) => Reply::Refused {
                correlation: request.correlation,
                reject: *reject,
                min_next_bid: auction
                    .filter(|_| *reject == Reject::BidTooLow)
                    .and_then(|id| engine.auctions.get(id))
                    .map_or(0, |a| a.min_next_bid()),
            },
        };
        // The change first: who gets the answer already sees the new state.
        if let Ok(applied) = result {
            self.publish(engine, cluster, applied);
        }
        if let Some(session) = session {
            cluster.offer(session, &reply.encode());
        }

        if let Some(span) = &mut span {
            span.set_attribute(KeyValue::new("auction.outcome", outcome));
            if outcome != "ok" {
                span.set_status(SpanStatus::error(outcome));
            }
            span.end();
        }
        if is_live(cluster) {
            let labels = [
                KeyValue::new("command", name),
                KeyValue::new("outcome", outcome),
            ];
            self.instruments.commands.add(1, &labels);
            self.instruments
                .apply
                .record(started.elapsed().as_secs_f64(), &labels[..1]);
        }
    }

    /// Tells every session and sets the timer. Egress is best effort: receivers notice a gap in
    /// `seq` and ask for the state again.
    fn publish(&self, engine: &Engine, cluster: &mut dyn Cluster, applied: Applied) {
        if let Some(deadline) = applied.timer_ms {
            cluster.schedule_timer(applied.auction_id, deadline);
        }
        if let Event::Ended { auction_id, status } = &applied.event {
            cluster.cancel_timer(*auction_id);
            if is_live(cluster) && cluster.role() == Role::Leader {
                let winner = engine.auctions.get(*auction_id).and_then(|a| a.leading());
                tracing::info!(
                    member = self.member,
                    auction = auction_id,
                    winner = winner.map_or("", |b| &b.bidder),
                    amount = winner.map_or(0, |b| b.amount),
                    "auction ended: {status:?}"
                );
            }
        }
        if !matches!(applied.event, Event::Bid { .. }) {
            let open = engine.auctions.open() as u64;
            self.instruments.open.record(open, &[]);
        }
        let message = Reply::Event {
            seq: engine.seq,
            event: applied.event,
        }
        .encode();
        let sessions: Vec<i64> = cluster.client_sessions().iter().map(|s| s.id).collect();
        for session in sessions {
            cluster.offer(session, &message);
        }
    }

    fn sync(
        engine: &Engine,
        cluster: &mut dyn Cluster,
        session: i64,
        correlation: i64,
        after: i64,
    ) {
        let mut messages = 0;
        let mut last = after;
        let mut send = |reply: Reply| {
            cluster.offer(session, &reply.encode());
        };
        for a in engine.auctions.after(after).take(AUCTIONS_PER_PAGE) {
            last = a.id;
            let bids: Vec<_> = a.bids.iter().cloned().collect();
            let mut head = a.clone();
            head.bids.clear();
            send(Reply::Auction(head));
            messages += 1;
            for bids in bids.chunks(BIDS_PER_MESSAGE) {
                send(Reply::Bids {
                    auction_id: a.id,
                    bids: bids.to_vec(),
                });
                messages += 1;
            }
        }
        let more = engine.auctions.after(last).next().is_some();
        send(Reply::Page {
            correlation,
            seq: engine.seq,
            messages,
            next: if more { last } else { 0 },
        });
    }
}

impl ClusteredService for AuctionService {
    /// Going on with a part of the state would make this member differ from the others, so bad
    /// snapshot bytes stop it.
    fn on_start(&mut self, _cluster: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        if let Some(bytes) = snapshot {
            match snapshot::decode(bytes) {
                Ok(engine) => *lock(&self.engine) = engine,
                Err(e) => panic!("auction snapshot: {e}"),
            }
        }
    }

    fn on_session_open(&mut self, _c: &mut dyn Cluster, _s: &ClientSession, _t: i64) {}

    fn on_session_close(
        &mut self,
        _cluster: &mut dyn Cluster,
        _session: &ClientSession,
        _timestamp: i64,
        _reason: CloseReason,
    ) {
    }

    fn on_session_message(
        &mut self,
        cluster: &mut dyn Cluster,
        session: Option<&ClientSession>,
        _timestamp: i64,
        payload: &[u8],
    ) {
        let session = session.map(|s| s.id);
        let mut engine = lock(&self.engine);
        match Request::decode(payload) {
            Ok(request) => match (request.ask.clone(), session) {
                (Ask::Command(command), _) => {
                    self.command(&mut engine, cluster, session, request, command)
                }
                (Ask::Sync { after }, Some(session)) => {
                    Self::sync(&engine, cluster, session, request.correlation, after);
                }
                (Ask::Sync { .. }, None) => {}
            },
            Err(e) => tracing::warn!(member = self.member, "ignored a message: {e}"),
        }
    }

    fn on_timer_event(&mut self, cluster: &mut dyn Cluster, correlation_id: i64, _timestamp: i64) {
        let mut engine = lock(&self.engine);
        if let Some(applied) = engine.on_timer(correlation_id, cluster.time()) {
            self.publish(&engine, cluster, applied);
        }
    }

    fn on_take_snapshot(&mut self, _cluster: &mut dyn Cluster) -> Vec<u8> {
        tracing::info!(member = self.member, "snapshot");
        snapshot::encode(&lock(&self.engine))
    }

    fn on_role_change(&mut self, role: Role) {
        tracing::info!(member = self.member, "role: {role:?}");
    }

    fn on_terminate(&mut self, _cluster: &mut dyn Cluster) {}
}

fn lock(engine: &Mutex<Engine>) -> MutexGuard<'_, Engine> {
    engine.lock().expect("engine lock")
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Whether the message was logged just now. For telemetry only, never for the state.
fn is_live(cluster: &dyn Cluster) -> bool {
    now_ms() - cluster.time() < REPLAY_MS
}
