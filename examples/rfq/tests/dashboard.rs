//! Dashboard and HTTP status of an `rfq_node`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};

use aeron_cluster::election::{ElectionState, Role};
use aeron_cluster::node::NodeStatus;
use rfq_example::dashboard::{dashboard_port, serve, status_json};
use rfq_example::local_cluster::CLUSTER_MEMBERS;

/// The response to `request_line` with the given headers.
fn request(address: SocketAddr, request_line: &str, headers: &[&str]) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    let head = format!(
        "{request_line} HTTP/1.1\r\n{}\r\n\r\n",
        headers.join("\r\n")
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

fn server() -> (SocketAddr, Arc<Mutex<String>>) {
    let status = Arc::new(Mutex::new("{\"member\":1}".to_string()));
    (serve(0, Arc::clone(&status)).unwrap(), status)
}

#[test]
fn status_of_a_new_member_has_nulls() {
    assert_eq!(
        status_json(2, &NodeStatus::default()),
        "{\"member\":2,\"role\":null,\"election\":null,\"term\":0,\"leader\":null,\"commit\":0,\
         \"append\":0,\"sessions\":0,\"snapshots\":0,\"lastSnapshot\":null,\"errors\":0,\
         \"lastError\":null}"
    );
}

#[test]
fn status_carries_every_field_and_escapes_errors() {
    let status = NodeStatus {
        role: Some(Role::Follower),
        election_state: Some(ElectionState::Canvass),
        leadership_term_id: 3,
        leader_member_id: Some(1),
        commit_position: 640,
        append_position: 704,
        sessions: 2,
        snapshots: vec![(1, 128), (3, 512)],
        errors: vec!["old".into(), "a \"b\" \\ c\nd".into()],
        ..NodeStatus::default()
    };
    assert_eq!(
        status_json(0, &status),
        "{\"member\":0,\"role\":\"Follower\",\"election\":\"Canvass\",\"term\":3,\"leader\":1,\
         \"commit\":640,\"append\":704,\"sessions\":2,\"snapshots\":2,\
         \"lastSnapshot\":{\"term\":3,\"position\":512},\"errors\":2,\
         \"lastError\":\"a \\\"b\\\" \\\\ c\\u000ad\"}"
    );
}

#[test]
fn serves_the_current_status() {
    let (address, status) = server();
    assert!(address.ip().is_loopback());
    let get = || request(address, "GET /status", &["Host: localhost:20219"]);
    let first = get();
    assert!(first.starts_with("HTTP/1.1 200 OK\r\n"), "{first}");
    assert!(
        first.contains("Content-Type: application/json\r\n"),
        "{first}"
    );
    assert!(first.ends_with("\r\n\r\n{\"member\":1}"), "{first}");
    *status.lock().unwrap() = "{\"member\":1,\"term\":2}".into();
    assert!(get().ends_with("{\"member\":1,\"term\":2}"));
}

#[test]
fn only_localhost_pages_may_read_the_status() {
    let (address, _status) = server();
    let origin = |o: &str| {
        let origin = format!("Origin: {o}");
        request(address, "GET /status", &["Host: 127.0.0.1:20219", &origin])
    };
    for local in ["http://localhost:20229", "http://127.0.0.1:20239"] {
        let r = origin(local);
        assert!(
            r.contains(&format!("Access-Control-Allow-Origin: {local}\r\n")),
            "{r}"
        );
    }
    for foreign in [
        "http://example.com",
        "http://localhost.example.com:20219",
        "null",
    ] {
        let r = origin(foreign);
        assert!(!r.contains("Access-Control-Allow-Origin"), "{r}");
    }
    for host in ["Host: example.com:20219", "X-None: 1"] {
        let r = request(address, "GET /status", &[host]);
        assert!(r.starts_with("HTTP/1.1 403 "), "{r}");
    }
}

#[test]
fn other_methods_and_paths_are_refused() {
    let (address, _status) = server();
    let host = ["Host: localhost"];
    assert!(request(address, "POST /status", &host).starts_with("HTTP/1.1 405 "));
    assert!(request(address, "GET /x", &host).starts_with("HTTP/1.1 404 "));
}

#[test]
fn an_idle_connection_does_not_block_others() {
    let (address, _status) = server();
    let _idle = TcpStream::connect(address).unwrap();
    let r = request(address, "GET /status", &["Host: localhost"]);
    assert!(r.starts_with("HTTP/1.1 200 "), "{r}");
}

#[test]
fn dashboard_ports_are_not_used_by_the_members() {
    let ports: Vec<u16> = (0..3).map(dashboard_port).collect();
    assert_eq!(ports, [20219, 20229, 20239]);
    for port in ports {
        assert!(!CLUSTER_MEMBERS.contains(&port.to_string()));
    }
}

#[test]
fn serves_the_page_which_polls_every_member() {
    let (address, _status) = server();
    let r = request(address, "GET /", &["Host: localhost:20219"]);
    assert!(r.starts_with("HTTP/1.1 200 OK\r\n"), "{r}");
    assert!(r.contains("Content-Type: text/html; charset=utf-8\r\n"));
    let ports: Vec<String> = (0..3).map(|id| dashboard_port(id).to_string()).collect();
    assert!(r.contains(&format!("const PORTS = [{}];", ports.join(", "))));
}
