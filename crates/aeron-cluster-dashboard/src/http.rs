//! The HTTP server: the page and the API.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use aeron_cluster::ToggleState;

use crate::history::now_ms;
use crate::json::Object;
use crate::Shared;

/// One page without external resources.
const PAGE: &str = include_str!("page.html");
/// Largest request head that is read, and largest answer of another member.
const MAX_REQUEST: usize = 8 * 1024;
const MAX_ANSWER: u64 = 8 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 64;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
/// A member that does not answer within these is shown as down.
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const PEER_TIMEOUT: Duration = Duration::from_millis(1_000);
/// Other web sites cannot send this header without being asked first, which they are not allowed.
const ACTION_HEADER: &str = "X-Aeron-Dashboard";

const JSON: &str = "application/json";

pub struct Response {
    code: &'static str,
    content_type: &'static str,
    body: String,
}

impl Response {
    pub fn json(body: String) -> Self {
        Self::ok(JSON, body)
    }

    fn ok(content_type: &'static str, body: String) -> Self {
        Self {
            code: "200 OK",
            content_type,
            body,
        }
    }

    pub fn error(code: &'static str, message: &str) -> Self {
        Self {
            code,
            content_type: JSON,
            body: Object::new().string("error", message).end(),
        }
    }
}

/// What a server answers.
pub trait Site: Send + Sync + 'static {
    fn respond(&self, request: &Request<'_>) -> Response;

    /// Whether pages from `authority` may read the answers.
    fn may_read(&self, _authority: &str) -> bool {
        false
    }
}

/// A running HTTP server; stops when dropped.
pub struct Server {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    /// Serves `site` until `stop` is set and the server closed.
    pub fn launch(
        listener: TcpListener,
        stop: Arc<AtomicBool>,
        site: Arc<impl Site>,
    ) -> io::Result<Self> {
        let address = listener.local_addr()?;
        let stopped = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("dashboard-server".into())
            .spawn(move || serve(&listener, &stopped, &site))?;
        Ok(Self {
            address,
            stop,
            thread: Some(thread),
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn close(&mut self) {
        self.stop.store(true, Ordering::Release);
        let Some(thread) = self.thread.take() else {
            return;
        };
        // Wakes the server, which waits for a connection.
        let mut address = self.address;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        let _ = TcpStream::connect_timeout(&address, Duration::from_secs(1));
        let _ = thread.join();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.close();
    }
}

fn serve(listener: &TcpListener, stop: &AtomicBool, site: &Arc<impl Site>) {
    let connections = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        if stop.load(Ordering::Acquire) {
            return;
        }
        let Ok(stream) = stream else {
            std::thread::sleep(Duration::from_millis(50));
            continue;
        };
        if connections.load(Ordering::Acquire) >= MAX_CONNECTIONS {
            continue;
        }
        // Browsers open idle connections ahead of time; they must not block the others.
        connections.fetch_add(1, Ordering::AcqRel);
        let (site, open) = (Arc::clone(site), Arc::clone(&connections));
        std::thread::spawn(move || {
            let _ = answer(stream, &*site);
            open.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

fn answer(mut stream: TcpStream, site: &impl Site) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk)?;
        if n == 0 || head.len() + n > MAX_REQUEST || Instant::now() > deadline {
            return Ok(());
        }
        head.extend_from_slice(&chunk[..n]);
    }
    let head = String::from_utf8_lossy(&head);
    let request = Request::parse(&head);
    let response = site.respond(&request);
    // The page goes on with another member when the one that served it is gone.
    let origin = request
        .header("Origin")
        .filter(|_| request.method == "GET")
        .filter(|o| o.strip_prefix("http://").is_some_and(|o| site.may_read(o)))
        .map_or(String::new(), |o| {
            format!("Access-Control-Allow-Origin: {o}\r\n")
        });
    let head = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n{origin}\
         Vary: Origin\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\
         X-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\n\
         Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; \
         script-src 'unsafe-inline'; connect-src http:; img-src data:; base-uri 'none'; \
         form-action 'none'; frame-ancestors 'none'\r\nConnection: close\r\n\r\n",
        response.code,
        response.content_type,
        response.body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(response.body.as_bytes())
}

pub struct Request<'a> {
    pub method: &'a str,
    pub path: &'a str,
    query: &'a str,
    headers: Vec<(&'a str, &'a str)>,
}

impl<'a> Request<'a> {
    fn parse(head: &'a str) -> Self {
        let mut lines = head.split("\r\n");
        let mut request = lines.next().unwrap_or("").split(' ');
        let method = request.next().unwrap_or("");
        let target = request.next().unwrap_or("");
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let headers = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(name, value)| (name, value.trim()))
            .collect();
        Self {
            method,
            path,
            query,
            headers,
        }
    }

    pub fn header(&self, name: &str) -> Option<&'a str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    }

    fn number<T: std::str::FromStr>(&self, name: &str) -> Option<T> {
        self.query
            .split('&')
            .filter_map(|p| p.split_once('='))
            .find(|(n, _)| *n == name)
            .and_then(|(_, value)| value.parse().ok())
    }

    /// The run of a member the reader knows, and up to where.
    fn known(&self) -> Option<(i64, u64)> {
        Some((self.number("instance")?, self.number("since")?))
    }
}

impl Site for Shared {
    fn respond(&self, request: &Request<'_>) -> Response {
        respond(request, self)
    }

    fn may_read(&self, authority: &str) -> bool {
        is_member(authority, self)
    }
}

fn respond(request: &Request<'_>, shared: &Shared) -> Response {
    // A foreign name that resolves to this address is a foreign site (DNS rebinding).
    if !request.header("Host").is_some_and(|h| is_this(h, shared)) {
        return Response::error("403 Forbidden", "not an address of this dashboard");
    }
    let me = shared.monitor.member_id();
    match (request.method, request.path) {
        ("GET", "/") => Response::ok("text/html; charset=utf-8", PAGE.into()),
        ("GET", "/api/cluster") => Response::ok(JSON, cluster_json(shared)),
        ("GET", "/api/member") => Response::ok(JSON, member_json(request, shared)),
        ("GET", path) if path.starts_with("/api/backup/") => {
            let name = &path["/api/backup/".len()..];
            match shared.backups.iter().find(|(n, _)| n == name) {
                Some((_, address)) => read(address, "GET /api/backup"),
                None => Response::error("404 Not Found", "no such backup"),
            }
        }
        ("GET", path) => match path.strip_prefix("/api/member/").map(str::parse::<i32>) {
            Some(Ok(id)) if id == me => Response::ok(JSON, member_json(request, shared)),
            Some(Ok(id)) => read_member(id, request, shared),
            _ => Response::error("404 Not Found", "not found"),
        },
        ("POST", "/api/snapshot") => snapshot(request, shared),
        _ => Response::error("405 Method Not Allowed", "method not allowed"),
    }
}

fn cluster_json(shared: &Shared) -> String {
    let members = shared.members.iter().map(|(id, address)| {
        Object::new()
            .number("id", *id)
            .string("address", address)
            .end()
    });
    let backups = shared.backups.iter().map(|(name, address)| {
        Object::new()
            .string("name", name)
            .string("address", address)
            .end()
    });
    Object::new()
        .string("name", &shared.name)
        .number("member", shared.monitor.member_id())
        .string("version", env!("CARGO_PKG_VERSION"))
        .boolean("allowSnapshot", shared.allow_snapshot)
        .array("members", members)
        .array("backups", backups)
        .end()
}

fn member_json(request: &Request<'_>, shared: &Shared) -> String {
    let (status, details) = (shared.monitor.status(), shared.monitor.details());
    shared.history.lock().expect("history lock").json(
        shared.monitor.member_id(),
        now_ms(),
        &status,
        &details,
        request.known(),
    )
}

fn read_member(id: i32, request: &Request<'_>, shared: &Shared) -> Response {
    let Some((_, address)) = shared.members.iter().find(|(m, _)| *m == id) else {
        return Response::error("404 Not Found", "no such member");
    };
    let query = request
        .known()
        .map_or(String::new(), |(i, s)| format!("?instance={i}&since={s}"));
    read(address, &format!("GET /api/member{query}"))
}

/// Passes on what another dashboard answers.
fn read(address: &str, request: &str) -> Response {
    match ask(address, request, "") {
        Ok((200, body)) => Response::json(body),
        Ok((code, _)) => Response::error("502 Bad Gateway", &format!("{address} answered {code}")),
        Err(e) => Response::error("502 Bad Gateway", &format!("{address}: {e}")),
    }
}

/// Takes a cluster snapshot: here when this member leads, else through the leader's dashboard.
fn snapshot(request: &Request<'_>, shared: &Shared) -> Response {
    let Some(from) = request.header(ACTION_HEADER) else {
        return Response::error("403 Forbidden", "not sent by the dashboard");
    };
    if !shared.allow_snapshot {
        return Response::error("403 Forbidden", "snapshots are not allowed on this member");
    }
    let (me, status) = (shared.monitor.member_id(), shared.monitor.status());
    let leader = status
        .leader_member_id
        .filter(|_| status.election_state.is_none());
    if leader == Some(me) {
        shared.monitor.set_control_toggle(ToggleState::Snapshot);
        return Response {
            code: "202 Accepted",
            content_type: JSON,
            body: Object::new().number("member", me).end(),
        };
    }
    let address = leader
        .filter(|_| from != "member")
        .and_then(|l| shared.members.iter().find(|(id, _)| *id == l))
        .map(|(_, address)| address);
    let Some(address) = address else {
        return Response::error("409 Conflict", "there is no leader now");
    };
    let header = format!("{ACTION_HEADER}: member\r\nContent-Length: 0\r\n");
    match ask(address, "POST /api/snapshot", &header) {
        Ok((202, body)) => Response {
            code: "202 Accepted",
            content_type: JSON,
            body,
        },
        Ok((403, _)) => Response::error("403 Forbidden", "snapshots are not allowed on the leader"),
        Ok((_, _)) => Response::error("409 Conflict", "there is no leader now"),
        Err(e) => Response::error("502 Bad Gateway", &format!("leader {address}: {e}")),
    }
}

/// Sends a request to another member's dashboard; returns the status code and body.
fn ask(address: &str, request: &str, headers: &str) -> io::Result<(u16, String)> {
    let mut last = io::Error::new(io::ErrorKind::NotFound, "unknown host");
    let mut stream = None;
    for a in address.to_socket_addrs()? {
        match TcpStream::connect_timeout(&a, PEER_CONNECT_TIMEOUT) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last = e,
        }
    }
    let Some(mut stream) = stream else {
        return Err(last);
    };
    stream.set_read_timeout(Some(PEER_TIMEOUT))?;
    stream.set_write_timeout(Some(PEER_TIMEOUT))?;
    stream
        .write_all(format!("{request} HTTP/1.1\r\nHost: {address}\r\n{headers}\r\n").as_bytes())?;
    let mut answer = String::new();
    stream.take(MAX_ANSWER).read_to_string(&mut answer)?;
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "not a dashboard");
    let (head, body) = answer.split_once("\r\n\r\n").ok_or_else(invalid)?;
    let code = head
        .strip_prefix("HTTP/1.1 ")
        .and_then(|h| h.get(..3))
        .and_then(|c| c.parse().ok())
        .ok_or_else(invalid)?;
    Ok((code, body.to_string()))
}

/// `127.0.0.1` and `localhost` are the same place.
fn normal(authority: &str) -> String {
    let authority = authority.to_ascii_lowercase();
    match authority.strip_prefix("127.0.0.1") {
        Some(port) if port.is_empty() || port.starts_with(':') => format!("localhost{port}"),
        _ => authority,
    }
}

/// Whether both name the same place.
pub fn is_same(a: &str, b: &str) -> bool {
    normal(a) == normal(b)
}

/// Whether `authority` is the dashboard of a member.
fn is_member(authority: &str, shared: &Shared) -> bool {
    shared.members.iter().any(|(_, m)| is_same(m, authority))
}

/// Whether `authority` names this dashboard: as configured, or by its address.
fn is_this(authority: &str, shared: &Shared) -> bool {
    is_local(authority, shared.address) || is_member(authority, shared)
}

/// Whether `authority` is the bound address, or localhost, also through a tunnel with another
/// port.
pub fn is_local(authority: &str, bound: SocketAddr) -> bool {
    let (host, port) = authority.rsplit_once(':').unwrap_or((authority, "80"));
    port.parse::<u16>().is_ok() && matches!(host, "localhost" | "127.0.0.1" | "[::1]")
        || authority == bound.to_string()
}
