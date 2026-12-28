//! An RFQ client for `curl`: takes the commands of [`admin`](crate::admin) over HTTP, sends them
//! to the cluster and answers with the cluster's reply.
//!
//! | Request | Answer |
//! |---------|--------|
//! | `POST /commands?user=500`, a command line as the body | The reply to the command |
//! | `GET /events` | The latest broadcasts, oldest first |
//!
//! It is an example, without login: the caller says which user it is. It takes only requests
//! addressed to localhost, and none that a web page sends.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aeron_client::{Aeron, Context};
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

use crate::admin::{self, AdminCommand, CorrelationIds};
use crate::dashboard::is_local;
use crate::protocol::{Correlation, Message};

/// Where `rfq_http` listens.
pub const HTTP_PORT: u16 = 20290;

const MAX_REQUEST: usize = 8 * 1024;
const MAX_EVENTS: usize = 100;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the cluster may take to reply.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Status line and body of an answer.
type Answer = (&'static str, String);

const OK: &str = "200 OK";
const BAD_REQUEST: &str = "400 Bad Request";
/// The cluster refused the command.
const REFUSED: &str = "409 Conflict";
const NO_REPLY: &str = "504 Gateway Timeout";

/// What a request asks of the client.
enum Ask {
    Command { user_id: i32, line: String },
    Events,
}

struct Request {
    ask: Ask,
    answer: Sender<Answer>,
}

struct Pending {
    answer: Sender<Answer>,
    deadline: Instant,
}

/// Replies wait for their request, broadcasts are kept.
#[derive(Default)]
struct Inbox {
    pending: HashMap<Correlation, Pending>,
    events: VecDeque<String>,
}

impl EgressListener for Inbox {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) {
        let Ok(message) = Message::decode(payload) else {
            return;
        };
        match reply(&message) {
            Some((correlation, is_success)) => {
                if let Some(p) = self.pending.remove(correlation) {
                    let code = if is_success { OK } else { REFUSED };
                    let _ = p.answer.send((code, admin::describe(&message)));
                }
            }
            // It only says that the list follows.
            None if matches!(message, Message::ListInstrumentsResult(_)) => {}
            None => {
                self.events.push_back(admin::describe(&message));
                if self.events.len() > MAX_EVENTS {
                    self.events.pop_front();
                }
            }
        }
    }
}

/// The command a message replies to and whether it succeeded; `None` for a broadcast.
fn reply(m: &Message) -> Option<(&Correlation, bool)> {
    let (correlation, result) = match m {
        Message::AddInstrumentResult(r) => (&r.correlation, r.result.name()),
        Message::SetInstrumentEnabledFlagResult(r) => (&r.correlation, r.result.name()),
        Message::InstrumentsList(r) => (&r.correlation, "SUCCESS"),
        Message::ListInstrumentsResult(r) if r.result.name() != "SUCCESS" => {
            (&r.correlation, r.result.name())
        }
        Message::CreateRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        Message::QuoteRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        Message::CounterRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        Message::AcceptRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        Message::RejectRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        Message::CancelRfqConfirmEvent(r) => (&r.correlation, r.result.name()),
        _ => return None,
    };
    Some((correlation, result == "SUCCESS"))
}

/// Serves requests on `listener` with one session of the cluster, until `stop` is set.
pub fn run(
    listener: TcpListener,
    ingress_endpoints: &str,
    stop: &AtomicBool,
) -> Result<(), String> {
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    // The client needs a media driver; this one is embedded in the process.
    let name = format!("rfq-http-{}-{}", std::process::id(), address.port());
    let aeron_dir = std::env::temp_dir().join(name);
    let mut props = Properties::new();
    props
        .set(prop::AERON_DIR, aeron_dir.to_str().ok_or("temp dir")?)
        .set(prop::DIR_DELETE_ON_START, "true")
        .set(prop::DIR_DELETE_ON_SHUTDOWN, "true")
        .set(prop::THREADING_MODE, "SHARED");
    let config = DriverConfig::from_properties(&props).map_err(|e| e.to_string())?;
    let mut driver = MediaDriver::launch(config).map_err(|e| e.to_string())?;
    let aeron = Aeron::connect(Context::new(&aeron_dir)).map_err(|e| e.to_string())?;

    let (requests, asked) = mpsc::channel();
    std::thread::spawn(move || accept(&listener, &requests));
    let mut ids = CorrelationIds::new();
    while !stop.load(Ordering::Acquire) {
        let ctx = AeronClusterContext {
            ingress_channel: "aeron:udp?term-length=64k".into(),
            ingress_endpoints: Some(ingress_endpoints.into()),
            egress_channel: "aeron:udp?endpoint=localhost:0".into(),
            message_timeout: Duration::from_secs(10),
            ..Default::default()
        };
        match AeronCluster::connect(&aeron, ctx) {
            Ok(mut cluster) => {
                println!("connected: session {}", cluster.cluster_session_id());
                serve(&mut cluster, &asked, &mut ids, stop);
                cluster.close();
            }
            Err(e) => {
                eprintln!("cannot connect to the RFQ cluster at {ingress_endpoints}: {e}");
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
    drop(aeron);
    driver.close();
    Ok(())
}

/// Handles requests until the session ends.
fn serve(
    cluster: &mut AeronCluster<'_>,
    asked: &Receiver<Request>,
    ids: &mut CorrelationIds,
    stop: &AtomicBool,
) {
    let mut inbox = Inbox::default();
    while !cluster.is_closed() && !stop.load(Ordering::Acquire) {
        let mut work = cluster.poll_egress(&mut inbox);
        if let Ok(request) = asked.try_recv() {
            work += 1;
            match request.ask {
                Ask::Events => {
                    let events: Vec<&str> = inbox.events.iter().map(String::as_str).collect();
                    let _ = request.answer.send((OK, events.join("\n")));
                }
                Ask::Command { user_id, line } => {
                    let correlation = ids.next_id();
                    match command(&line, user_id, &correlation) {
                        Ok(bytes) => {
                            let deadline = Instant::now() + REPLY_TIMEOUT;
                            let answer = request.answer;
                            let pending = Pending { answer, deadline };
                            inbox.pending.insert(correlation, pending);
                            send(cluster, &bytes, deadline, &mut inbox);
                        }
                        Err(e) => {
                            let _ = request.answer.send((BAD_REQUEST, e));
                        }
                    }
                }
            }
        }
        inbox.pending.retain(|_, p| {
            let waits = Instant::now() < p.deadline;
            if !waits {
                let text = "no reply from the cluster; the command may still have been taken";
                let _ = p.answer.send((NO_REPLY, text.into()));
            }
            waits
        });
        if work == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn command(line: &str, user_id: i32, correlation: &Correlation) -> Result<Vec<u8>, String> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    match admin::parse_line(line, user_id, now_ms, correlation.clone()) {
        Ok(AdminCommand::Send(m)) => m.to_bytes().map_err(|e| e.to_string()),
        Ok(_) => Err(admin::USAGE.into()),
        Err(e) => Err(e.to_string()),
    }
}

/// Offers until the log takes it. If it never does, the request times out.
fn send(cluster: &mut AeronCluster<'_>, bytes: &[u8], deadline: Instant, inbox: &mut Inbox) {
    while Instant::now() < deadline {
        match cluster.offer(bytes) {
            Ok(r) if r.is_success() => return,
            Ok(_) => {
                cluster.poll_egress(inbox);
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(_) => return,
        }
    }
}

fn accept(listener: &TcpListener, requests: &Sender<Request>) {
    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            std::thread::sleep(Duration::from_millis(50));
            continue;
        };
        let requests = requests.clone();
        std::thread::spawn(move || {
            let _ = answer(stream, &requests);
        });
    }
}

fn answer(mut stream: TcpStream, requests: &Sender<Request>) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let (code, body) = match read_request(&mut stream)? {
        Ok(ask) => {
            let (answer, answered) = mpsc::channel();
            let _ = requests.send(Request { ask, answer });
            answered
                .recv_timeout(REPLY_TIMEOUT + IO_TIMEOUT)
                .unwrap_or((NO_REPLY, "not connected to the cluster".into()))
        }
        Err(answer) => answer,
    };
    let head = format!(
        "HTTP/1.1 {code}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len() + 1
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body.as_bytes())?;
    stream.write_all(b"\n")
}

/// Reads one request; the inner error is the answer to a wrong one.
fn read_request(stream: &mut impl Read) -> io::Result<Result<Ask, Answer>> {
    let mut data = Vec::new();
    let mut chunk = [0u8; 1024];
    let mut head_end = None;
    let mut length = 0;
    loop {
        if head_end.is_none() {
            head_end = data
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .map(|p| p + 4);
            if let Some(end) = head_end {
                let head = String::from_utf8_lossy(&data[..end]);
                length = header(&head, "Content-Length")
                    .and_then(|l| l.parse().ok())
                    .unwrap_or(0);
            }
        }
        if let Some(end) = head_end {
            if length > MAX_REQUEST {
                return Ok(Err(("413 Content Too Large", "too long".into())));
            }
            if data.len() >= end + length {
                let head = String::from_utf8_lossy(&data[..end]);
                let body = String::from_utf8_lossy(&data[end..end + length]);
                return Ok(parse(&head, &body));
            }
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 || data.len() + n > 2 * MAX_REQUEST {
            return Err(io::ErrorKind::InvalidData.into());
        }
        data.extend_from_slice(&chunk[..n]);
    }
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n")
        .skip(1)
        .filter_map(|l| l.split_once(':'))
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

fn parse(head: &str, body: &str) -> Result<Ask, Answer> {
    // Any web page may send simple requests to localhost, but not without an Origin.
    if !header(head, "Host").is_some_and(is_local) || header(head, "Origin").is_some() {
        return Err(("403 Forbidden", "for local clients only".into()));
    }
    let mut request = head.split(' ');
    let (method, target) = (request.next().unwrap_or(""), request.next().unwrap_or(""));
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match (method, path) {
        ("GET", "/events") => Ok(Ask::Events),
        ("POST", "/commands") => {
            let user_id = query
                .split('&')
                .find_map(|p| p.strip_prefix("user="))
                .and_then(|u| u.parse().ok())
                .ok_or((BAD_REQUEST, "say who you are: /commands?user=500".into()))?;
            let line = body.trim().to_string();
            Ok(Ask::Command { user_id, line })
        }
        _ => Err((
            "404 Not Found",
            "use POST /commands?user=<id> or GET /events".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(request: &str) -> Result<Ask, &'static str> {
        read_request(&mut request.as_bytes())
            .unwrap()
            .map_err(|(code, _)| &code[..3])
    }

    #[test]
    fn a_command_has_a_user_and_a_line() {
        let request = "POST /commands?user=501 HTTP/1.1\r\nHost: localhost:20290\r\n\
                       content-length: 14\r\n\r\nrfq-quote 1 99";
        let Ok(Ask::Command { user_id, line }) = read(request) else {
            panic!("not a command")
        };
        assert_eq!((user_id, line.as_str()), (501, "rfq-quote 1 99"));
        assert!(matches!(
            read("GET /events HTTP/1.1\r\nHost: 127.0.0.1:20290\r\n\r\n"),
            Ok(Ask::Events)
        ));
    }

    #[test]
    fn wrong_requests_are_refused() {
        for (request, code) in [
            ("POST /commands HTTP/1.1\r\nHost: localhost\r\n\r\n", "400"),
            (
                "GET /commands?user=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
                "404",
            ),
            ("GET /events HTTP/1.1\r\nHost: evil.example\r\n\r\n", "403"),
            (
                "POST /commands?user=500 HTTP/1.1\r\nHost: localhost\r\n\
                 Origin: http://localhost\r\n\r\n",
                "403",
            ),
            (
                "POST /commands?user=500 HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Length: 9999999\r\n\r\n",
                "413",
            ),
        ] {
            assert_eq!(read(request).err(), Some(code), "{request}");
        }
    }
}
