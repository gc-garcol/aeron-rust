# aeron-cluster-dashboard

A web dashboard for the members of an Aeron cluster. Each member serves it next to its `ClusterNode`; every page shows
the whole cluster. It has no dependencies besides `aeron-cluster`, and the page loads nothing from the internet.

![Dashboard after the leader was killed and started again](../../docs/images/core-dashboard.png)

## Try it

From the repository root, one terminal each:

```sh
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 0
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 1
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 2
cargo run -p aeron-cluster-dashboard --example dashboard_load        # clients that send messages
```

Open <http://localhost:20319>. Stop the leader with Ctrl-C and start it again.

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
| `allow_snapshot` | `false` | Adds a button that takes a cluster snapshot |

## What it shows

- **Health**: healthy, degraded, electing or no quorum, and why: which member does not answer, hangs, lags or has not
  joined the term.
- **Members**: state, term, log and commit position, bytes behind the leader, when the leader last heard it, slowest duty
  cycle, uptime and errors.
- **Charts** of the last 2, 5 or 15 minutes: log throughput, bytes behind the leader, client sessions, duty cycle. Each
  can be read as a table.
- **Roles**: who led when, elections and outages.
- **Details**: events, client sessions, terms and snapshots, errors, configuration.

Each member keeps its own last 15 minutes in memory, so a page has a history when it opens. A member that restarts starts
a new history. When the member that served the page stops, the page goes on with another one.

## Security

There is no login and no encryption. Whoever reaches the port sees client channels, endpoints, directories and error
messages, and can take snapshots when `allow_snapshot` is set. Listen on localhost, and use a tunnel or a proxy with a
login, or listen on a network you trust.

Requests must be addressed to localhost, the bound address or an address in `members`; web pages of other origins cannot
read the answers. The API is listed in the [crate documentation](src/lib.rs).
