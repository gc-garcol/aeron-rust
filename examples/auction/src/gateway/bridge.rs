//! The thread that owns the cluster session: sends commands, matches replies to them and keeps
//! the auctions up to date.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};
use tokio::sync::oneshot;

use super::follower::{Step, CHECK};
use super::{Shared, Update};
use crate::domain::{Command, Reject};
use crate::protocol::{Ask, Reply, Request, TraceContext};

/// Commands sent before egress is polled again.
const BATCH: usize = 32;
/// A session whose leader cannot be reached for this long is given up. An election takes less.
/// When all members are gone, nobody is left to close the session.
const LOST: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Done { auction_id: i64 },
    Refused { reject: Reject, min_next_bid: i64 },
}

/// A command on its way to the cluster. When the answer is dropped, no reply came.
#[derive(Debug)]
pub struct Job {
    pub command: Command,
    pub trace: TraceContext,
    pub answer: oneshot::Sender<Answer>,
    pub deadline: Instant,
}

#[derive(Debug, Clone)]
pub struct BridgeConfig {
    /// `id=host:port,...`
    pub ingress_endpoints: String,
    /// The same for a standby, tried when the cluster does not answer. It answers only after it
    /// took over.
    pub standby_endpoints: Option<String>,
    /// The name or address by which the members reach this process.
    pub host: String,
}

struct Inbox<'a> {
    shared: &'a Shared,
    pending: HashMap<i64, (oneshot::Sender<Answer>, Instant)>,
    ask: Option<i64>,
    check: bool,
}

impl Inbox<'_> {
    fn step(&mut self, step: Step) {
        match step {
            Step::Ask { after } => self.ask = Some(after),
            Step::Check => self.check = true,
            Step::Nothing | Step::Changed | Step::Loaded => {}
        }
    }

    fn answer(&mut self, correlation: i64, answer: Answer) {
        if let Some((sender, _)) = self.pending.remove(&correlation) {
            let _ = sender.send(answer);
        }
    }
}

impl EgressListener for Inbox<'_> {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        let reply = match Reply::decode(payload) {
            Ok(reply) => reply,
            Err(e) => {
                tracing::warn!("ignored a message of the cluster: {e}");
                return;
            }
        };
        match reply {
            Reply::Done {
                correlation,
                auction_id,
            } => self.answer(correlation, Answer::Done { auction_id }),
            Reply::Refused {
                correlation,
                reject,
                min_next_bid,
            } => self.answer(
                correlation,
                Answer::Refused {
                    reject,
                    min_next_bid,
                },
            ),
            Reply::Event { seq, event } => {
                let mut follower = self.shared.follower();
                let step = follower.on_event(seq, &event);
                if step == Step::Changed {
                    // Under the lock, so that nobody subscribes in between.
                    self.shared.tell(Update::Event(super::event_json(&event)));
                }
                drop(follower);
                self.step(step);
            }
            Reply::Auction(a) => self.shared.follower().on_auction(a),
            Reply::Bids { auction_id, bids } => {
                self.shared.follower().on_bids(auction_id, bids);
            }
            Reply::Page {
                correlation,
                seq,
                messages,
                next,
            } => {
                let mut follower = self.shared.follower();
                let step = follower.on_page(correlation, seq, messages, next);
                if step == Step::Loaded {
                    tracing::info!("loaded {} auctions", follower.auctions().len());
                    self.shared.tell(Update::Reload);
                }
                drop(follower);
                self.step(step);
            }
        }
    }

    fn on_new_leader(&mut self, _session: i64, term: i64, leader: i32, _endpoints: &str) {
        tracing::info!(leader, term, "new leader");
        self.shared.set_leader_member(leader);
        // Messages of the old leader may be lost, also the last one, which leaves no gap.
        let step = self.shared.follower().restart();
        self.step(step);
    }
}

/// Runs until `stop` is set, with a media driver of its own.
pub fn run(
    config: &BridgeConfig,
    shared: &Arc<Shared>,
    jobs: &Receiver<Job>,
    stop: &AtomicBool,
) -> Result<(), String> {
    let name = format!("auction-gateway-{}", std::process::id());
    let aeron_dir = std::env::temp_dir().join(name);
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().ok_or("temp dir")?)
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED");
    let driver = DriverConfig::from_properties(&props).map_err(|e| e.to_string())?;
    let mut driver = MediaDriver::launch(driver).map_err(|e| e.to_string())?;
    let aeron = Aeron::connect(Context::new(&aeron_dir)).map_err(|e| e.to_string())?;
    let mut correlation = 0;
    let mut on_standby = false;
    while !stop.load(Ordering::Acquire) {
        let endpoints = match &config.standby_endpoints {
            Some(standby) if on_standby => standby,
            _ => &config.ingress_endpoints,
        };
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(endpoints.clone()),
            egress_channel: format!("aeron:udp?endpoint={}:0", config.host),
            message_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        match AeronCluster::connect(&aeron, ctx) {
            Ok(mut cluster) => {
                tracing::info!(
                    session = cluster.cluster_session_id(),
                    leader = cluster.leader_member_id(),
                    on_standby,
                    "connected to the cluster"
                );
                shared.set_leader(Some(super::Leader {
                    member: cluster.leader_member_id(),
                    on_standby,
                }));
                serve(&mut cluster, shared, jobs, &mut correlation, stop);
                shared.set_leader(None);
                cluster.close();
            }
            Err(e) => {
                tracing::warn!("cannot connect to {endpoints}: {e}");
                on_standby = !on_standby && config.standby_endpoints.is_some();
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    }
    drop(aeron);
    driver.close();
    Ok(())
}

/// Until the session ends. Replies that are still missing then never come.
fn serve(
    cluster: &mut AeronCluster<'_>,
    shared: &Shared,
    jobs: &Receiver<Job>,
    correlation: &mut i64,
    stop: &AtomicBool,
) {
    let mut inbox = Inbox {
        shared,
        pending: HashMap::new(),
        ask: Some(0),
        check: false,
    };
    // Its events may have been missed while there was no session.
    shared.follower().restart();
    let mut waiting: Option<Job> = None;
    let mut checked = Instant::now();
    let mut reached = checked;
    while !cluster.is_closed() && !stop.load(Ordering::Acquire) {
        let mut work = cluster.poll_egress(&mut inbox);
        let now = Instant::now();
        if let Some(after) = inbox.ask {
            *correlation += 1;
            let request = Request {
                correlation: *correlation,
                trace: TraceContext::default(),
                ask: Ask::Sync { after },
            };
            if offer(cluster, &request) {
                shared.follower().asked(*correlation, now);
                inbox.ask = None;
                work += 1;
            }
        }
        if std::mem::take(&mut inbox.check) {
            *correlation += 1;
            let request = Request {
                correlation: *correlation,
                trace: TraceContext::default(),
                ask: Ask::Sync { after: CHECK },
            };
            // Under back pressure the next check does it.
            if offer(cluster, &request) {
                work += 1;
            }
        }
        for _ in 0..BATCH {
            let Some(job) = waiting.take().or_else(|| jobs.try_recv().ok()) else {
                break;
            };
            // Its caller was already told that there is no reply.
            if now >= job.deadline {
                continue;
            }
            *correlation += 1;
            let request = Request {
                correlation: *correlation,
                trace: job.trace,
                ask: Ask::Command(job.command.clone()),
            };
            if !offer(cluster, &request) {
                // Back pressure or an election: this one goes first next time.
                waiting = Some(job);
                break;
            }
            let pending = (job.answer, job.deadline);
            inbox.pending.insert(*correlation, pending);
            work += 1;
        }
        if now - checked >= Duration::from_millis(100) {
            checked = now;
            if cluster.ingress_publication().is_connected() {
                reached = now;
            } else if now - reached >= LOST {
                break;
            }
            inbox.pending.retain(|_, (_, deadline)| now < *deadline);
            let step = shared.follower().on_time(now);
            inbox.step(step);
        }
        if work == 0 {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
    tracing::warn!("the cluster session ended");
}

fn offer(cluster: &mut AeronCluster<'_>, request: &Request) -> bool {
    matches!(cluster.offer(&request.encode()), Ok(r) if r.is_success())
}
