# aeron-cluster-dashboard

A web dashboard for the members of an Aeron cluster. Each member serves it next to its `ClusterNode`; every page shows
the whole cluster, with its backups and standbys. It has no dependencies besides `aeron-cluster`, and the page loads
nothing from the internet.

![Dashboard with members, a backup and a standby, after the leader was killed and started again](../../docs/images/core-dashboard.png)

## Try it

From the repository root, one terminal each:

```sh
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 0
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 1
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 2
cargo run -p aeron-cluster-dashboard --example dashboard_load        # clients that send messages
cargo run -p aeron-cluster-dashboard --example dashboard_backup      # a backup of the cluster
```

Open <http://localhost:20319>. Stop the leader with Ctrl-C and start it again. The
[auction example](../../examples/auction) has a standby on its dashboard too.

## Add it to a member

```rust
use aeron_cluster_dashboard::{Dashboard, DashboardConfig};

let node = ClusterNode::launch(node_config);
let config = DashboardConfig::new(
    "127.0.0.1:20319",                                            // where this member listens
    "0=localhost:20319,1=localhost:20329,2=localhost:20339",      // the dashboards of all members
);
let dashboard = Dashboard::launch(&node, config)?; // keep it; it stops when dropped
```

| Option | Default | Meaning |
|--------|---------|---------|
| `name` | `Aeron cluster` | Title of the page |
| `bind` | | Address to listen on |
| `members` | | `id=host:port` of every member's dashboard, as members and browsers reach it |
| `backups` | none | `name=host:port` of every backup and standby, see below |
| `allow_snapshot` | `false` | Adds a button that takes a cluster snapshot |

## Add a backup or a standby

A backup is a process of its own. It serves its state, and the members show it:

```rust
use aeron_cluster_dashboard::{BackupDashboard, BackupDashboardConfig};

let backup = ClusterBackup::launch(backup_config);
let config = BackupDashboardConfig::new(
    "127.0.0.1:20349", // where the backup listens
    "localhost:20349", // its address for the members
);
let dashboard = BackupDashboard::launch(&backup, config)?; // keep it; it stops when dropped
```

On every member, set `backups` to `"backup=localhost:20349"`; separate several with commas. The backup has no page, only
`GET /api/backup`.

A standby also applies the log to a service. Set `BackupDashboardConfig::service` to a function that returns how far the
service is, and the dashboard shows that too. [`standby.rs`](../../examples/auction/src/standby.rs) does this.

## What it shows

- **Health**: healthy, degraded, electing or no quorum, and why: which member does not answer, hangs, lags or has not
  joined the term.
- **Members**: state, term, log and commit position, bytes behind the leader, when the leader last heard it, slowest duty
  cycle, uptime and errors.
- **Backups and standbys**: state, the member they copy from, log copied, bytes behind the cluster, bytes the service of a
  standby is behind the copy, snapshots and errors. One that fails or stops is reported, but does not change the health:
  the cluster works without it.
- **Charts** of the last 2, 5 or 15 minutes: log throughput, bytes behind the leader, client sessions, duty cycle. Each
  can be read as a table.
- **Roles**: who led when, elections and outages.
- **Details**: events, client sessions, terms and snapshots, errors, configuration.

Each member keeps its own last 15 minutes in memory, so a page has a history when it opens. A member that restarts starts
a new history. Backups have no history: their events start when the page opens. When the member that served the page stops, the page goes on with another one.

## Security

There is no login and no encryption. Whoever reaches the port sees client channels, endpoints, directories and error
messages, and can take snapshots when `allow_snapshot` is set. Listen on localhost, and use a tunnel or a proxy with a
login, or listen on a network you trust.

Requests must be addressed to localhost, the bound address or an address in `members`; web pages of other origins cannot
read the answers. The API is listed in the [crate documentation](src/lib.rs).
