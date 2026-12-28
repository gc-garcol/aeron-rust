//! Read-only HTTP server of an `rfq_node`: the cluster dashboard on `/` and the member's status
//! as JSON on `/status`.
//!
//! It listens on localhost only and answers only requests addressed to localhost, so other
//! web sites open in the browser cannot read it. The port is `202m9` for member `m`. Each
//! member serves its own status; the page, the same on every member, polls all three.

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aeron_cluster::node::NodeStatus;

/// The dashboard: one page without external resources.
const PAGE: &str = include_str!("dashboard.html");
/// Largest request head that is read.
const MAX_REQUEST: usize = 8 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

/// The port of a member's dashboard.
pub fn dashboard_port(member_id: i32) -> u16 {
    20219 + 10 * member_id as u16
}

fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_debug<T: std::fmt::Debug>(value: Option<T>) -> String {
    value.map_or("null".into(), |v| json_string(&format!("{v:?}")))
}

/// A member's status as a JSON object. `election` is null when no election is running.
pub fn status_json(member_id: i32, s: &NodeStatus) -> String {
    let snapshot = s
        .snapshots
        .last()
        .map_or("null".into(), |(term, position)| {
            format!("{{\"term\":{term},\"position\":{position}}}")
        });
    format!(
        "{{\"member\":{member_id},\"role\":{},\"election\":{},\"term\":{},\"leader\":{},\
         \"commit\":{},\"append\":{},\"sessions\":{},\"snapshots\":{},\"lastSnapshot\":{snapshot},\
         \"errors\":{},\"lastError\":{}}}",
        json_debug(s.role),
        json_debug(s.election_state),
        s.leadership_term_id,
        s.leader_member_id.map_or("null".into(), |l| l.to_string()),
        s.commit_position,
        s.append_position,
        s.sessions,
        s.snapshots.len(),
        s.errors.len(),
        s.errors.last().map_or("null".into(), |e| json_string(e)),
    )
}

/// Serves `status`, the current [`status_json`], on `127.0.0.1:port` from background threads.
/// Port 0 picks a free one; the bound address is returned.
pub fn serve(port: u16, status: Arc<Mutex<String>>) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    let address = listener.local_addr()?;
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else {
                std::thread::sleep(Duration::from_millis(50));
                continue;
            };
            // Browsers open idle connections ahead of time; they must not block the others.
            let status = Arc::clone(&status);
            std::thread::spawn(move || {
                let _ = answer(stream, &status);
            });
        }
    });
    Ok(address)
}

fn answer(mut stream: TcpStream, status: &Mutex<String>) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk)?;
        if n == 0 || head.len() + n > MAX_REQUEST {
            return Ok(());
        }
        head.extend_from_slice(&chunk[..n]);
    }
    let head = String::from_utf8_lossy(&head);
    let (code, content_type, origin, body) = respond(&head, status);
    let mut response = format!(
        "HTTP/1.1 {code}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         Cache-Control: no-store\r\nVary: Origin\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(origin) = origin {
        response.push_str(&format!("Access-Control-Allow-Origin: {origin}\r\n"));
    }
    response.push_str("\r\n");
    stream.write_all(response.as_bytes())?;
    stream.write_all(body.as_bytes())
}

type Response<'a> = (&'static str, &'static str, Option<&'a str>, String);

fn respond<'a>(head: &'a str, status: &Mutex<String>) -> Response<'a> {
    const TEXT: &str = "text/plain; charset=utf-8";
    let mut lines = head.split("\r\n");
    let mut request = lines.next().unwrap_or("").split(' ');
    let (method, path) = (request.next().unwrap_or(""), request.next().unwrap_or(""));
    let headers: Vec<(&str, &str)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(name, value)| (name, value.trim()))
        .collect();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    };
    // A foreign name that resolves to 127.0.0.1 is still a foreign site (DNS rebinding).
    if !header("Host").is_some_and(is_local) {
        return ("403 Forbidden", TEXT, None, "localhost only\n".into());
    }
    if method != "GET" {
        return ("405 Method Not Allowed", TEXT, None, "read-only\n".into());
    }
    // The page served by one member reads the status of the others.
    let origin = header("Origin").filter(|o| o.strip_prefix("http://").is_some_and(is_local));
    match path {
        "/" => ("200 OK", "text/html; charset=utf-8", None, PAGE.into()),
        "/status" => (
            "200 OK",
            "application/json",
            origin,
            status.lock().expect("status lock").clone(),
        ),
        _ => ("404 Not Found", TEXT, None, "not found\n".into()),
    }
}

/// Whether `host[:port]` names this machine's loopback address.
pub(crate) fn is_local(authority: &str) -> bool {
    let (host, port) = authority.split_once(':').unwrap_or((authority, "80"));
    (host == "localhost" || host == "127.0.0.1") && port.parse::<u16>().is_ok()
}
