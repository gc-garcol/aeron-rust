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
aeron-cluster        = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.3.0" }  # members
aeron-cluster-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.3.0" }  # clients
aeron-client         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.3.0" }
aeron-driver         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.3.0" }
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
config.replication_channel = format!("aeron:udp?endpoint=host{member_id}:0"); // this member's own host
let node = ClusterNode::launch(config);
println!("{:?}", node.status()); // role, term, leader, commit position, errors
```

| Setting | Default | Notes |
|---------|---------|-------|
| `replication_channel` | `localhost`, any port | Where other members send the log. Set it when members run on separate hosts; needs a release after `v0.3.0` |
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

## 4. Back up the cluster

`ClusterBackup` runs beside the cluster, preferably on another machine. It copies snapshots and the committed log of one
member into its own directory, follows the log, and goes on with another member when that one fails. It is not a member:
it does not vote, and the cluster does not wait for it.

```rust
use aeron_cluster::node::{ClusterBackup, ClusterBackupConfig};

let config = ClusterBackupConfig::new(
    "host0:20211,host1:20221,host2:20231", // consensus endpoints of the members
    "/data/backup".as_ref(),               // the backup's directory
    "backup:20241",                        // where members answer
    "backup:20243",                        // where they send the log; a fixed port
);
let backup = ClusterBackup::launch(config);
println!("{:?}", backup.status());
```

It looks for new snapshots every `backup_interval`, one hour by default.

`restore_member` builds a member from the directory of a stopped backup:

```rust
aeron_cluster::node::restore_member("/data/backup".as_ref(), "/data/member-1".as_ref())?;
```

Launch that member's `ClusterNode` with `fresh = false`; the default, `true`, deletes the directory first. Cluster
membership is fixed, as in Aeron 1.53, so this is for two cases:

| Case | What to do |
|------|------------|
| One member lost its files | Restore it with its old id and addresses, while the others run and have a leader |
| All members are lost, or you want a copy of the cluster | Restore every member before starting any. Commands committed after the end of the backup are lost |

The [[RFQ Example]] does all this. It also has a standby, which applies the copied log to a service and can take over.
That is a design of this project: Aeron's own Cluster Standby is a commercial product and is not ported. The
[[Auction Example]] has both too.

## 5. Watch the cluster

`aeron-cluster-dashboard` serves a dashboard next to each member. Every page shows the whole cluster:

```rust
use aeron_cluster_dashboard::{Dashboard, DashboardConfig};

let config = DashboardConfig::new(
    "127.0.0.1:20319",                                        // where this member listens
    "0=localhost:20319,1=localhost:20329,2=localhost:20339",  // the dashboards of all members
);
let dashboard = Dashboard::launch(&node, config)?; // stops when dropped
```

![Cluster dashboard](https://raw.githubusercontent.com/gc-garcol/aeron-rust/main/docs/images/core-dashboard.png)

It has no login: listen on localhost or a network you trust. Backups and standbys can be on it too: serve a
`BackupDashboard` next to each and name them in `DashboardConfig::backups`. Options, contents and an example cluster are
in its [README](https://github.com/gc-garcol/aeron-rust/tree/main/crates/aeron-cluster-dashboard). For your own
monitoring, `ClusterNode::monitor()` gives the same data: `status()` and `details()`. `ClusterBackup::monitor()` does so
for a backup.

## Lower latency

By default the threads of a member sleep when they are idle, which adds most of the latency of a command. Set
`ClusterNodeConfig::idle_sleep` and `archive_idle_sleep` to zero and the driver's idle strategy to `yield` when a member
has three cores to itself. [Benchmarks](https://github.com/gc-garcol/aeron-rust/blob/main/docs/benchmarks.md) has the
settings and what they change.

## Interoperability

Rust and Java clients work with Rust and Java clusters (10,000 echo pairs in each direction are
part of CI). A single cluster should use members of one implementation: Rust members catch up by
archive replication rather than upstream's catch-up replay.
