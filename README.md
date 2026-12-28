# aeron-rust

[![CI](https://github.com/gc-garcol/aeron-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gc-garcol/aeron-rust/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/gc-garcol/aeron-rust)](https://github.com/gc-garcol/aeron-rust/releases)

A Rust port of [Aeron](https://github.com/aeron-io/aeron): Transport, Archive and Cluster. It interoperates with
upstream Aeron `1.53.0` at the wire-protocol and file-format level, so Rust and Java processes can talk to each other.
Behaviour follows upstream; the internal APIs are Rust, not a line-by-line translation.

- **Transport**: Media Driver and client, over IPC and UDP unicast/multicast.
- **Archive**: record, replay and replicate streams.
- **Cluster**: replicated services on Raft, with elections, snapshots, restart, failover and backup.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/core-dashboard-dark.png">
  <img alt="Cluster dashboard after the leader was killed and started again" src="docs/images/core-dashboard.png">
</picture>

*The [cluster dashboard](crates/aeron-cluster-dashboard) while clients send messages. The leader was killed, another
member took over, and the old leader came back as a follower.*

## Try it

A 3-member cluster with a dashboard, on one machine. You need Rust `1.100.1` or newer. Run each member in its own
terminal, from the repository root:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 0
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 2
```

This uses the crates in this checkout. To run on the published release instead, use
`examples/rfq/release/Cargo.toml` as the manifest.

1. Open <http://localhost:20219>. Members 1 and 2 serve the same page on ports `20229` and `20239`.
2. Stop the leader with Ctrl-C and watch another member take over.
3. Start it again and watch it catch up and rejoin.

To send commands, run the client and type `help`:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500
```

Or send them with `curl`. Start the HTTP client in another terminal:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_http
```

```sh
curl "localhost:20290/commands?user=500" -d "instrument-add AAA 10"     # add instrument: SUCCESS
curl "localhost:20290/commands?user=500" -d "rfq-create AAA 100 buy"    # create RFQ 1: ok
curl "localhost:20290/commands?user=501" -d "rfq-quote 1 99"            # quote RFQ 1: ok
curl "localhost:20290/commands?user=500" -d "rfq-accept 1"              # accept RFQ 1: ok
curl localhost:20290/events                                             # what all users were told
```

A new RFQ expires after 30 seconds; use the id that `rfq-create` answers.

To back up this cluster, build a new member from the backup, or run a standby that can take over, see the
[backup example](examples/backup).

For a bigger example with a web page, see the [auction example](examples/auction): live auctions with traces, metrics
and logs in Grafana, a standby, and a k6 benchmark.

[![The auction example](docs/images/auction.png)](examples/auction)

For the smallest possible cluster, there is also an echo service:

```sh
cargo run -p aeron-cluster --example cluster_node -- 0     # three terminals: 0, 1, 2
cargo run -p aeron-cluster-client --example cluster_client
```

## Watch a cluster

[`aeron-cluster-dashboard`](crates/aeron-cluster-dashboard) adds the dashboard above to any `ClusterNode`: health and its
reasons, members, throughput, lag, roles, client sessions, snapshots and errors. To see it with a cluster under load:

```sh
cargo run -p aeron-cluster-dashboard --example dashboard_node -- 0     # three terminals: 0, 1, 2
cargo run -p aeron-cluster-dashboard --example dashboard_load
```

Open <http://localhost:20319>. In your own service:

```rust
let dashboard = Dashboard::launch(&node, DashboardConfig::new(
    "127.0.0.1:20319",
    "0=localhost:20319,1=localhost:20329,2=localhost:20339",
))?;
```

The RFQ example has its own, simpler page.

## Use it in your project

The crates are installed from GitHub, not crates.io, pinned to a
[release](https://github.com/gc-garcol/aeron-rust/releases) tag:

```toml
[dependencies]
aeron-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.3.0" }
```

| To | Add |
|----|-----|
| Publish and subscribe | `aeron-client`, and `aeron-driver` to embed the Media Driver |
| Record and replay | `aeron-archive`, `aeron-archive-client` |
| Run a replicated service | `aeron-cluster` |
| Call a cluster | `aeron-cluster-client` |
| Watch a cluster in a browser | `aeron-cluster-dashboard` |

## Guides

| Guide | What it covers |
|-------|----------------|
| [Getting Started](https://github.com/gc-garcol/aeron-rust/wiki/Getting-Started) | Add the crates, run a Media Driver, publish and subscribe |
| [Cluster Guide](https://github.com/gc-garcol/aeron-rust/wiki/Cluster-Guide) | Write a replicated service, run `ClusterNode` members, connect with `AeronCluster` |
| [RFQ Example](https://github.com/gc-garcol/aeron-rust/wiki/RFQ-Example) | A complete replicated server: run it, use the client, see how it is built |
| [Auction Example](https://github.com/gc-garcol/aeron-rust/wiki/Auction-Example) | Live auctions with a web page, OpenTelemetry, a standby and a benchmark |
| [Releases and Versioning](https://github.com/gc-garcol/aeron-rust/wiki/Releases-and-Versioning) | Version policy, upgrading, cutting a release |

The wiki is generated from [`docs/wiki`](docs/wiki).

## Status

All three phases of the port are complete. The project is still `0.x`: a minor release may break APIs. See the
[changelog](CHANGELOG.md).

| Phase | Scope | Checked against upstream in CI |
|-------|-------|--------------------------------|
| 1. Transport | Shared-memory primitives, wire protocol, Media Driver, client | Rust and upstream drivers and clients exchanging streams |
| 2. Archive | Recording, replay, catalog, replication, archive client | Java `ArchiveTool` on a Rust archive; Rust and Java clients on each other's archives |
| 3. Cluster | Elections, log replication, snapshots, services, cluster client | Rust client on a Java cluster and Java client on a Rust cluster; leader stop, member restart, partition |

Task-level detail: [`specs/aeron-rust-port/tasks.md`](specs/aeron-rust-port/tasks.md).

## Repository layout

| Path | Contents |
|------|----------|
| `crates/aeron-agrona`, `aeron-protocol`, `aeron-sbe` | Shared-memory primitives, frame codecs, SBE codecs |
| `crates/aeron-driver`, `aeron-client` | Media Driver and client library |
| `crates/aeron-archive`, `aeron-archive-client` | Archive and its client |
| `crates/aeron-cluster`, `aeron-cluster-client` | Consensus module, cluster node, service container, cluster client |
| `crates/aeron-cluster-dashboard` | Web dashboard for cluster members |
| `examples/rfq` | Request-For-Quote server on a 3-member cluster, with a dashboard |
| `examples/backup` | Backup, new members from a backup, and a standby for that cluster |
| `examples/auction` | Live auctions with a trading screen, OpenTelemetry, a standby and a k6 benchmark |
| `benches/` | Transport and cluster benchmarks |
| `interop/` | Interop suites and fixtures against upstream Aeron |
| `specs/` | Requirements, design and task lists |

## Develop

The toolchain is pinned in `rust-toolchain.toml`.

```sh
scripts/gate.sh             # fmt, clippy -D warnings, build and tests, for the workspace and the examples
scripts/gate.sh --interop   # also the interop suites; needs Java and downloads upstream 1.53.0
scripts/release.sh X.Y.Z    # maintainers: version, changelog, gate, tag, push
```

### Benchmark a cluster

A client sends commands to a 3-member cluster on this machine, which commits and echoes them. The benchmark reports
commands per second and round-trip latency, from p50 to p99.99999 and the maximum:

```sh
cargo bench -p aeron-benches --bench cluster -- ping-pong                                  # one command at a time
cargo bench -p aeron-benches --bench cluster -- throughput --window 256                    # 256 unanswered commands
cargo bench -p aeron-benches --bench cluster -- rate --rate 100000 --commands 10000000     # fixed load
```

- `rate` measures from the time each command was due, so a stall counts for every command it delayed.
- A percentile is only shown with enough samples: p99.99999 needs 10 million commands. Even then it is close to the
  maximum, so repeat the run before comparing.
- Client and members share the CPUs of one machine. Use the numbers to compare versions on the same machine.

[`AGENTS.md`](AGENTS.md) describes the workflow and conventions.

## License

The crates declare `Apache-2.0`. A `LICENSE` file has not been added yet.
