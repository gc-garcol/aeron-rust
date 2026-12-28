//! Serves the page and the API on `http://localhost:20490`, on one session of the auction cluster.
//!
//! | Variable | Default | |
//! |----------|---------|-|
//! | `AUCTION_BIND` | `127.0.0.1` | Address to listen on |
//! | `AUCTION_HOSTS` | all on localhost | Hosts of the members, `node0,node1,node2` |
//! | `AUCTION_STANDBY_HOST` | `localhost` | Host of the standby, used once it took over |
//! | `AUCTION_HOST` | `localhost` | How the members reach this program |
//! | `GRAFANA_URL` | none | Lets the page link to traces |

use std::net::{IpAddr, SocketAddr};

use auction_example::addresses::{port, Addresses, GATEWAY_PORT};
use auction_example::gateway::{stopped, BridgeConfig, Gateway, Links};
use auction_example::telemetry;

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let addresses = Addresses::from_env()?;
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let ip: IpAddr = env("AUCTION_BIND")
        .unwrap_or_else(|| "127.0.0.1".into())
        .parse()
        .map_err(|e| format!("AUCTION_BIND: {e}"))?;
    let _telemetry = telemetry::init("auction-gateway", "gateway")?;
    let gateway = Gateway::launch(
        BridgeConfig {
            ingress_endpoints: addresses.ingress_endpoints(),
            standby_endpoints: Some(addresses.standby_ingress()),
            host: env("AUCTION_HOST").unwrap_or_else(|| "localhost".into()),
        },
        Links {
            grafana: env("GRAFANA_URL"),
            cluster: Some(format!("http://localhost:{}", port(0, 9))),
        },
    );
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .and_then(|rt| rt.block_on(gateway.serve(SocketAddr::new(ip, GATEWAY_PORT), stopped())))
        .map_err(|e| format!("http: {e}"))
}
