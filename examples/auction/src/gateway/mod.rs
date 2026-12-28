//! HTTP and WebSocket in front of the cluster, and the page that uses them.
//!
//! | Request | Answer |
//! |---------|--------|
//! | `GET /` | The page |
//! | `GET /api/auctions` | All auctions, without bids |
//! | `POST /api/auctions` | Lists an item: `seller`, `title`, `category`, `start_price`, `min_increment`, `duration_secs`, optionally `description` |
//! | `GET /api/auctions/{id}` | One auction with its latest bids |
//! | `POST /api/auctions/{id}/bids` | Bids: `bidder`, `amount` |
//! | `POST /api/auctions/{id}/cancel` | Cancels an auction without bids: `user` |
//! | `GET /api/health` | `200` when connected to the cluster, else `503` |
//! | `GET /ws` | All auctions, then every change |
//!
//! Amounts are cents. There is no login: the caller says who it is, like in the RFQ example.

mod bridge;
mod follower;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{MatchedPath, Path, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use opentelemetry::metrics::{Histogram, UpDownCounter};
use opentelemetry::trace::{SpanKind, Status as SpanStatus, TraceContextExt, Tracer};
use opentelemetry::{global::BoxedTracer, Context, KeyValue};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{broadcast, oneshot};

use crate::domain::{Auction, Bid, Category, Command, Event, Reject, Status};
use crate::telemetry;
pub use bridge::BridgeConfig;
use bridge::{Answer, Job};
use follower::Follower;

const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
/// Commands waiting for the bridge.
const MAX_JOBS: usize = 4_096;
/// Changes a slow browser may be behind before it gets the whole state again.
const MAX_UPDATES: usize = 8_192;
/// Changes are sent together at this pace.
const WS_INTERVAL: Duration = Duration::from_millis(50);
const WS_KEEP_ALIVE: Duration = Duration::from_secs(15);

const POLICY: &str =
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
                      img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// What a browser is told.
#[derive(Debug, Clone)]
enum Update {
    /// JSON of one change.
    Event(Arc<str>),
    /// Send everything again.
    Reload,
}

/// Who takes the commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Leader {
    member: i32,
    /// The cluster was lost and its standby took over.
    on_standby: bool,
}

struct Shared {
    follower: Mutex<Follower>,
    updates: broadcast::Sender<Update>,
    /// Known while there is a session.
    leader: Mutex<Option<Leader>>,
}

impl Shared {
    fn follower(&self) -> MutexGuard<'_, Follower> {
        self.follower.lock().expect("follower lock")
    }

    fn leader(&self) -> Option<Leader> {
        *self.leader.lock().expect("leader lock")
    }

    fn set_leader_member(&self, member: i32) {
        let leader = self.leader().map(|l| Leader { member, ..l });
        self.set_leader(leader);
    }

    fn set_leader(&self, leader: Option<Leader>) {
        *self.leader.lock().expect("leader lock") = leader;
        self.tell(Update::Event(cluster_json(leader).to_string().into()));
    }

    fn tell(&self, update: Update) {
        // Fails when no browser is there.
        let _ = self.updates.send(update);
    }
}

struct Instruments {
    tracer: BoxedTracer,
    requests: Histogram<f64>,
    commands: Histogram<f64>,
    viewers: UpDownCounter<i64>,
}

#[derive(Clone)]
struct App {
    shared: Arc<Shared>,
    jobs: SyncSender<Job>,
    instruments: Arc<Instruments>,
    links: Links,
}

/// Where the page links to.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Links {
    /// Traces are shown there, when set.
    pub grafana: Option<String>,
    pub cluster: Option<String>,
}

/// The connection to the cluster; stops when dropped.
pub struct Gateway {
    app: App,
    stop: Arc<AtomicBool>,
    bridge: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for Gateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gateway")
            .field("leader", &self.app.shared.leader())
            .finish_non_exhaustive()
    }
}

impl Gateway {
    pub fn launch(config: BridgeConfig, links: Links) -> Self {
        let shared = Arc::new(Shared {
            follower: Mutex::default(),
            updates: broadcast::channel(MAX_UPDATES).0,
            leader: Mutex::default(),
        });
        let (jobs, received) = mpsc::sync_channel(MAX_JOBS);
        let stop = Arc::new(AtomicBool::new(false));
        let (for_bridge, stopped) = (Arc::clone(&shared), Arc::clone(&stop));
        let bridge = std::thread::Builder::new()
            .name("cluster-bridge".into())
            .spawn(move || {
                if let Err(e) = bridge::run(&config, &for_bridge, &received, &stopped) {
                    tracing::error!("the cluster connection stopped: {e}");
                }
            })
            .expect("a thread");
        let meter = telemetry::meter();
        let instruments = Arc::new(Instruments {
            tracer: telemetry::tracer(),
            requests: telemetry::latency(
                "http.server.request.duration",
                "HTTP requests",
                telemetry::REQUEST_BUCKETS,
            ),
            commands: telemetry::latency(
                "auction.command.duration",
                "From sending a command to the cluster to its reply",
                telemetry::REQUEST_BUCKETS,
            ),
            viewers: meter
                .i64_up_down_counter("auction.viewers")
                .with_description("Open WebSockets")
                .build(),
        });
        Self {
            app: App {
                shared,
                jobs,
                instruments,
                links,
            },
            stop,
            bridge: Some(bridge),
        }
    }

    pub fn router(&self) -> Router {
        let page = |kind: &'static str, body: &'static str| {
            get(move || async move { ([(header::CONTENT_TYPE, kind)], body) })
        };
        Router::new()
            .route("/api/auctions", get(list).post(create))
            .route("/api/auctions/{id}", get(detail))
            .route("/api/auctions/{id}/bids", post(bid))
            .route("/api/auctions/{id}/cancel", post(cancel))
            .route_layer(middleware::from_fn_with_state(self.app.clone(), observe))
            .route("/api/health", get(health))
            .route("/api/links", get(links))
            .route("/ws", get(ws))
            .route(
                "/",
                page(
                    "text/html; charset=utf-8",
                    include_str!("../../web/index.html"),
                ),
            )
            .route(
                "/app.js",
                page("text/javascript", include_str!("../../web/app.js")),
            )
            .route(
                "/style.css",
                page("text/css", include_str!("../../web/style.css")),
            )
            .layer(middleware::map_response(secure))
            .with_state(self.app.clone())
    }

    /// Serves until `until` completes.
    pub async fn serve(
        &self,
        address: SocketAddr,
        until: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> std::io::Result<()> {
        let listener = tokio::net::TcpListener::bind(address).await?;
        tracing::info!("listening on http://{}", listener.local_addr()?);
        // Open WebSockets would keep a graceful shutdown waiting.
        tokio::select! {
            result = async { axum::serve(listener, self.router()).await } => result,
            () = until => Ok(()),
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(bridge) = self.bridge.take() {
            let _ = bridge.join();
        }
    }
}

/// Completes on Ctrl-C and on SIGTERM.
pub async fn stopped() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate()).expect("a signal handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

async fn secure(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(POLICY),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The span of a request, for its handler.
#[derive(Clone)]
struct Trace(Context);

/// A span and a duration for every API request.
async fn observe(
    State(app): State<App>,
    path: MatchedPath,
    mut request: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let method = request.method().to_string();
    let route = path.as_str().to_string();
    let tracer = &app.instruments.tracer;
    let parent = telemetry::from_headers(request.headers());
    let span = tracer
        .span_builder(format!("{method} {route}"))
        .with_kind(SpanKind::Server)
        .with_attributes([
            KeyValue::new("http.request.method", method.clone()),
            KeyValue::new("http.route", route.clone()),
            KeyValue::new("url.path", request.uri().path().to_string()),
        ])
        .start_with_context(tracer, &parent);
    let cx = parent.with_span(span);
    request.extensions_mut().insert(Trace(cx.clone()));

    let mut response = next.run(request).await;

    let status = response.status();
    let span = cx.span();
    let code = i64::from(status.as_u16());
    span.set_attribute(KeyValue::new("http.response.status_code", code));
    if status.is_server_error() {
        span.set_status(SpanStatus::error(status.to_string()));
    }
    // The page links to the trace.
    if span.span_context().is_sampled() {
        let id = span.span_context().trace_id().to_string();
        if let Ok(id) = HeaderValue::from_str(&id) {
            response.headers_mut().insert("x-trace-id", id);
        }
    }
    span.end();
    app.instruments.requests.record(
        started.elapsed().as_secs_f64(),
        &[
            KeyValue::new("http.request.method", method),
            KeyValue::new("http.route", route),
            KeyValue::new("http.response.status_code", code),
        ],
    );
    response
}

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
    min_next_bid: Option<i64>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            min_next_bid: None,
        }
    }
}

impl From<Reject> for ApiError {
    fn from(r: Reject) -> Self {
        let status = match r {
            Reject::UnknownAuction => StatusCode::NOT_FOUND,
            Reject::SellerCannotBid | Reject::NotTheSeller => StatusCode::FORBIDDEN,
            Reject::BidTooLow | Reject::AuctionEnded | Reject::HasBids => StatusCode::CONFLICT,
            Reject::TooManyOpen => StatusCode::TOO_MANY_REQUESTS,
            Reject::InvalidUser
            | Reject::InvalidTitle
            | Reject::InvalidDescription
            | Reject::InvalidPrice
            | Reject::InvalidDuration => StatusCode::BAD_REQUEST,
        };
        Self::new(status, r.name(), r.message())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": self.code,
            "message": self.message,
            "min_next_bid": self.min_next_bid,
        });
        (self.status, Json(body)).into_response()
    }
}

/// Sends a command through the cluster and waits for the reply.
async fn send(app: &App, trace: &Context, command: Command) -> Result<i64, ApiError> {
    if app.shared.leader().is_none() {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "no_cluster",
            "Not connected to the cluster",
        ));
    }
    let started = Instant::now();
    let name = command.name();
    let tracer = &app.instruments.tracer;
    let span = tracer
        .span_builder(format!("cluster {name}"))
        .with_kind(SpanKind::Producer)
        .start_with_context(tracer, trace);
    let cx = trace.with_span(span);
    let (answer, answered) = oneshot::channel();
    let job = Job {
        command,
        trace: telemetry::to_wire(&cx),
        answer,
        deadline: started + REPLY_TIMEOUT,
    };
    let result = match app.jobs.try_send(job) {
        Ok(()) => match tokio::time::timeout(REPLY_TIMEOUT, answered).await {
            Ok(Ok(Answer::Done { auction_id })) => Ok(auction_id),
            Ok(Ok(Answer::Refused {
                reject,
                min_next_bid,
            })) => Err(ApiError {
                min_next_bid: (min_next_bid > 0).then_some(min_next_bid),
                ..reject.into()
            }),
            Ok(Err(_)) | Err(_) => Err(ApiError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "no_reply",
                "The cluster did not reply; the command may still have been taken",
            )),
        },
        Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded",
            "Too many requests are waiting for the cluster",
        )),
    };

    let outcome = result.as_ref().map_or_else(|e| e.code, |_| "ok");
    let elapsed = started.elapsed();
    let span = cx.span();
    span.set_attribute(KeyValue::new("auction.outcome", outcome));
    if result.as_ref().is_err_and(|e| e.status.is_server_error()) {
        span.set_status(SpanStatus::error(outcome));
    }
    if span.span_context().is_sampled() {
        // Logged in its context, so that the log is found from the trace and back. Commands that
        // are not traced are not logged either: a benchmark sends thousands per second.
        let _current = cx.clone().attach();
        let us = elapsed.as_micros() as u64;
        match &result {
            Ok(auction) => tracing::info!(
                command = name,
                auction,
                outcome,
                us,
                "{name} auction {auction}: ok in {us} µs"
            ),
            Err(_) => tracing::warn!(command = name, outcome, us, "{name}: {outcome} in {us} µs"),
        }
    }
    span.end();
    app.instruments.commands.record(
        elapsed.as_secs_f64(),
        &[
            KeyValue::new("command", name),
            KeyValue::new("outcome", outcome),
        ],
    );
    result
}

#[derive(Deserialize)]
struct NewAuction {
    seller: String,
    title: String,
    #[serde(default)]
    description: String,
    category: Category,
    start_price: i64,
    min_increment: i64,
    duration_secs: i64,
}

async fn create(
    State(app): State<App>,
    Extension(Trace(trace)): Extension<Trace>,
    Json(a): Json<NewAuction>,
) -> Result<Response, ApiError> {
    // The engine checks this too, but a longer message may not fit into the log.
    if a.seller.len() > crate::domain::MAX_USER {
        return Err(Reject::InvalidUser.into());
    }
    if a.title.len() > crate::domain::MAX_TITLE {
        return Err(Reject::InvalidTitle.into());
    }
    if a.description.len() > crate::domain::MAX_DESCRIPTION {
        return Err(Reject::InvalidDescription.into());
    }
    let command = Command::Create {
        seller: a.seller,
        title: a.title,
        description: a.description,
        category: a.category,
        start_price: a.start_price,
        min_increment: a.min_increment,
        duration_ms: a.duration_secs.saturating_mul(1_000),
    };
    let id = send(&app, &trace, command).await?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))).into_response())
}

#[derive(Deserialize)]
struct NewBid {
    bidder: String,
    amount: i64,
}

async fn bid(
    State(app): State<App>,
    Extension(Trace(trace)): Extension<Trace>,
    Path(auction_id): Path<i64>,
    Json(b): Json<NewBid>,
) -> Result<Response, ApiError> {
    if b.bidder.len() > crate::domain::MAX_USER {
        return Err(Reject::InvalidUser.into());
    }
    let command = Command::Bid {
        auction_id,
        bidder: b.bidder,
        amount: b.amount,
    };
    send(&app, &trace, command).await?;
    let body = json!({ "auction_id": auction_id, "amount": b.amount });
    Ok((StatusCode::CREATED, Json(body)).into_response())
}

#[derive(Deserialize)]
struct Cancel {
    user: String,
}

async fn cancel(
    State(app): State<App>,
    Extension(Trace(trace)): Extension<Trace>,
    Path(auction_id): Path<i64>,
    Json(c): Json<Cancel>,
) -> Result<Response, ApiError> {
    if c.user.len() > crate::domain::MAX_USER {
        return Err(Reject::InvalidUser.into());
    }
    let user = c.user;
    send(&app, &trace, Command::Cancel { auction_id, user }).await?;
    Ok(Json(json!({ "auction_id": auction_id })).into_response())
}

/// An auction in a list.
#[derive(Serialize)]
struct Summary<'a> {
    id: i64,
    seller: &'a str,
    title: &'a str,
    category: Category,
    start_price: i64,
    min_increment: i64,
    created_ms: i64,
    ends_ms: i64,
    status: Status,
    bid_count: u32,
    /// The leading bid, or the start price.
    price: i64,
    leader: Option<&'a str>,
    min_next_bid: i64,
}

impl<'a> From<&'a Auction> for Summary<'a> {
    fn from(a: &'a Auction) -> Self {
        Self {
            id: a.id,
            seller: &a.seller,
            title: &a.title,
            category: a.category,
            start_price: a.start_price,
            min_increment: a.min_increment,
            created_ms: a.created_ms,
            ends_ms: a.ends_ms,
            status: a.status,
            bid_count: a.bid_count,
            price: a.leading().map_or(a.start_price, |b| b.amount),
            leader: a.leading().map(|b| b.bidder.as_str()),
            min_next_bid: a.min_next_bid(),
        }
    }
}

fn summaries(follower: &Follower) -> Vec<Summary<'_>> {
    follower.auctions().iter().map(Summary::from).collect()
}

async fn list(State(app): State<App>) -> Response {
    let follower = app.shared.follower();
    Json(json!({ "auctions": summaries(&follower) })).into_response()
}

async fn detail(State(app): State<App>, Path(id): Path<i64>) -> Result<Response, ApiError> {
    #[derive(Serialize)]
    struct Detail<'a> {
        #[serde(flatten)]
        summary: Summary<'a>,
        description: &'a str,
        bids: Vec<&'a Bid>,
    }
    let follower = app.shared.follower();
    let a = follower.auctions().get(id).ok_or(Reject::UnknownAuction)?;
    let detail = Detail {
        summary: a.into(),
        description: &a.description,
        bids: a.bids.iter().collect(),
    };
    Ok(Json(detail).into_response())
}

async fn health(State(app): State<App>) -> Response {
    let leader = app.shared.leader();
    let loaded = app.shared.follower().is_loaded();
    let status = if leader.is_some() && loaded {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut body = cluster_json(leader);
    body["loaded"] = loaded.into();
    (status, Json(body)).into_response()
}

async fn links(State(app): State<App>) -> Json<Links> {
    Json(app.links)
}

fn cluster_json(leader: Option<Leader>) -> serde_json::Value {
    json!({
        "kind": "cluster",
        "connected": leader.is_some(),
        "leader": leader.map(|l| l.member),
        "standby": leader.is_some_and(|l| l.on_standby),
    })
}

fn event_json(event: &Event) -> Arc<str> {
    let value = match event {
        Event::Created(a) => json!({ "kind": "created", "auction": Summary::from(a) }),
        Event::Bid {
            auction_id,
            bid,
            bid_count,
            ends_ms,
        } => json!({
            "kind": "bid",
            "id": auction_id,
            "bid": bid,
            "bid_count": bid_count,
            "ends_ms": ends_ms,
        }),
        Event::Ended { auction_id, status } => {
            json!({ "kind": "ended", "id": auction_id, "status": status })
        }
    };
    value.to_string().into()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Everything as of now, and a receiver of what comes next.
fn snapshot(shared: &Shared) -> (String, broadcast::Receiver<Update>) {
    let follower = shared.follower();
    let updates = shared.updates.subscribe();
    let body = json!({
        "type": "snapshot",
        "now": now_ms(),
        "cluster": cluster_json(shared.leader()),
        "auctions": summaries(&follower),
    });
    (body.to_string(), updates)
}

async fn ws(State(app): State<App>, headers: HeaderMap, upgrade: WebSocketUpgrade) -> Response {
    // Browsers let any site open a WebSocket. This one is for pages of the gateway.
    let foreign = headers.get(header::ORIGIN).is_some_and(|origin| {
        let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
        let origin = origin.to_str().ok().and_then(|o| o.split_once("://"));
        origin.map(|(_, o)| o) != host
    });
    if foreign {
        return StatusCode::FORBIDDEN.into_response();
    }
    upgrade
        .max_message_size(1024)
        .on_upgrade(move |socket| async move {
            app.instruments.viewers.add(1, &[]);
            watch(socket, &app.shared).await;
            app.instruments.viewers.add(-1, &[]);
        })
}

/// Sends all auctions and then the changes, several at once, until the browser is gone.
async fn watch(mut socket: WebSocket, shared: &Shared) {
    use broadcast::error::{RecvError, TryRecvError};
    'reload: loop {
        let (body, mut updates) = snapshot(shared);
        if socket.send(Message::Text(body.into())).await.is_err() {
            return;
        }
        loop {
            let first = tokio::select! {
                update = updates.recv() => update,
                message = socket.recv() => match message {
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return,
                    Some(Ok(_)) => continue,
                },
                () = tokio::time::sleep(WS_KEEP_ALIVE) => {
                    if socket.send(Message::Ping(Vec::new().into())).await.is_err() {
                        return;
                    }
                    continue;
                }
            };
            let mut events = match first {
                Ok(Update::Event(e)) => vec![e],
                Ok(Update::Reload) | Err(RecvError::Lagged(_)) => continue 'reload,
                Err(RecvError::Closed) => return,
            };
            tokio::time::sleep(WS_INTERVAL).await;
            loop {
                match updates.try_recv() {
                    Ok(Update::Event(e)) => events.push(e),
                    Ok(Update::Reload) | Err(TryRecvError::Lagged(_)) => continue 'reload,
                    Err(TryRecvError::Empty | TryRecvError::Closed) => break,
                }
            }
            let body = format!(r#"{{"type":"events","events":[{}]}}"#, events.join(","));
            if socket.send(Message::Text(body.into())).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
