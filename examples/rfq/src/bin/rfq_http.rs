//! The RFQ client for `curl`: takes the commands of `rfq_admin` on `http://localhost:20290`.
//!
//! ```sh
//! # with the cluster running, from the repository root:
//! cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_http
//! curl "localhost:20290/commands?user=500" -d "instrument-add AAA 10"
//! curl localhost:20290/events
//! ```

use std::net::{Ipv4Addr, TcpListener};
use std::sync::atomic::AtomicBool;

use rfq_example::http_client::{run, HTTP_PORT};
use rfq_example::local_cluster::INGRESS_ENDPOINTS;

fn main() {
    let endpoints = match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => INGRESS_ENDPOINTS.to_string(),
        [name, endpoints] if name == "--endpoints" => endpoints.clone(),
        _ => {
            eprintln!("usage: rfq_http [--endpoints <id=host:port,...>]");
            std::process::exit(2);
        }
    };
    let result = TcpListener::bind((Ipv4Addr::LOCALHOST, HTTP_PORT))
        .map_err(|e| format!("port {HTTP_PORT}: {e}"))
        .and_then(|listener| {
            println!("rfq client on http://localhost:{HTTP_PORT}");
            run(listener, &endpoints, &AtomicBool::new(false))
        });
    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
