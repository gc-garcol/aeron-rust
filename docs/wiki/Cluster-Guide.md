# Cluster Guide

A cluster replicates your service on several members with Raft consensus. Clients send requests to
the leader; every member applies the same committed messages in the same order, so the service
state is identical everywhere and survives the loss of a minority of members.

Runnable versions of everything below:
[`cluster_node.rs`](https://github.com/gc-garcol/aeron-rust/blob/main/crates/aeron-cluster/examples/cluster_node.rs) and
[`cluster_client.rs`](https://github.com/gc-garcol/aeron-rust/blob/main/crates/aeron-cluster-client/examples/cluster_client.rs).

```sh
cargo run -p aeron-cluster --example cluster_node -- 0     # three terminals: 0, 1, 2
cargo run -p aeron-cluster-client --example cluster_client
```

## Dependencies

```toml
[dependencies]
aeron-cluster        = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.1" }  # members
aeron-cluster-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.1" }  # clients
aeron-client         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.1" }
aeron-driver         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.1" }
```

## 1. Write the service

Implement `ClusteredService`. Keep it deterministic: use `cluster.time()` (the leader's timestamp
in the log) instead of the wall clock, and change state only in callbacks.

```rust
use aeron_cluster::{ClientSession, Cluster, ClusteredService};

struct Counter { value: u64 }

impl ClusteredService for Counter {
    fn on_start(&mut self, _c: &mut dyn Cluster, snapshot: Option<&[u8]>) {
        if let Some(bytes) = snapshot {                       // restore after a restart
            self.value = u64::from_le_bytes(bytes.try_into().unwrap());
        }
    }
    fn on_session_message(&mut self, cluster: &mut dyn Cluster,
                          session: Option<&ClientSession>, _t: i64, payload: &[u8]) {
        self.value += payload.len() as u64;
        if let Some(s) = session {
            cluster.offer(s.id, &self.value.to_le_bytes()); // reply; sent by the leader only
        }
    }
    fn on_take_snapshot(&mut self, _c: &mut dyn Cluster) -> Vec<u8> {
        self.value.to_le_bytes().to_vec()
    }
    // on_session_open, on_session_close, on_timer_event, on_role_change, on_terminate: see the example.
}
```

Timers: `cluster.schedule_timer(id, deadline_ms)` / `cancel_timer(id)`; `on_timer_event` fires
on every member at the same log position.

## 2. Run the members

Each member is one `ClusterNode`: it starts its own media driver, archive (which records the log)
and consensus module, and hosts the service.

```rust
use std::sync::Arc;
use aeron_cluster::node::{ClusterNode, ClusterNodeConfig};

// id,ingress,consensus,log,catchup,archive per member, `|`-separated (upstream format).
const MEMBERS: &str = "0,host0:20110,host0:20111,host0:20112,host0:20113,host0:20114|\
                       1,host1:20110,host1:20111,host1:20112,host1:20113,host1:20114|\
                       2,host2:20110,host2:20111,host2:20112,host2:20113,host2:20114";

let mut config = ClusterNodeConfig::new(
    member_id, MEMBERS, "/var/lib/myapp/cluster".as_ref(),
    Arc::new(|_member, _service_id| Box::new(Counter { value: 0 }) as Box<dyn ClusteredService>),
);
config.fresh = false;            // keep the log and snapshots across restarts
let node = ClusterNode::launch(config);
println!("{:?}", node.status()); // role, term, leader, commit position, errors
```

| Setting | Default | Notes |
|---------|---------|-------|
| `election` | upstream timeouts | `leader_heartbeat_timeout_ns` (10 s) bounds failover time |
| `session_timeout_ns` | 10 s | Sessions without keepalive or messages are closed (`TIMEOUT`) |
| `service_count` | 1 | Services get ids `0..n` |
| `authenticator_supplier` | accept all | Same `Authenticator` trait as the archive |

Snapshots: `node.set_control_toggle(ToggleState::Snapshot)` on the leader. Every member snapshots at
the same log position; a restart loads the latest snapshot and replays the log after it.

Run an odd number of members (3 or 5). A majority must be up to elect a leader and commit.

## 3. Connect a client

```rust
use aeron_cluster_client::{AeronCluster, AeronClusterContext, EgressListener};

struct Replies;
impl EgressListener for Replies {
    fn on_message(&mut self, _session: i64, _timestamp: i64, payload: &[u8]) { /* ... */ }
}

let ctx = AeronClusterContext {
    ingress_channel: "aeron:udp?term-length=64k".into(),
    ingress_endpoints: Some("0=host0:20110,1=host1:20110,2=host2:20110".into()),
    egress_channel: "aeron:udp?endpoint=client-host:0".into(),
    ..Default::default()
};
let mut cluster = AeronCluster::connect(&aeron, ctx)?;   // `aeron` needs a media driver
cluster.offer(b"request")?;
loop { cluster.poll_egress(&mut Replies); }             // also sends keepalives
```

The client follows leader changes on its own (`on_new_leader`). A request in flight during a leader
change can be lost: make requests idempotent, or resend those without a reply.

## Interoperability

Rust and Java clients work with Rust and Java clusters (10,000 echo pairs in each direction are
part of CI). A single cluster should use members of one implementation: Rust members catch up by
archive replication rather than upstream's catch-up replay.
