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
  <img alt="Cluster dashboard with members, a backup and a standby, after the leader was killed and started again" src="docs/images/core-dashboard.png">
</picture>

*The [cluster dashboard](crates/aeron-cluster-dashboard) of the [auction example](examples/auction). The leader was
killed, another member took over, and the old leader came back as a follower. A backup and a standby follow the log.*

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

## Repository layout

| Path | Contents |
|------|----------|
| `crates/aeron-agrona`, `aeron-protocol`, `aeron-sbe` | Shared-memory primitives, frame codecs, SBE codecs |
| `crates/aeron-driver`, `aeron-client` | Media Driver and client library |
| `crates/aeron-archive`, `aeron-archive-client` | Archive and its client |
| `crates/aeron-cluster`, `aeron-cluster-client` | Consensus module, cluster node, service container, cluster client |
| `crates/aeron-cluster-dashboard` | Web dashboard for cluster members, backups and standbys |
| [`examples/rfq`](examples/rfq), [`examples/auction`](examples/auction) | Complete replicated servers, each with a backup and a standby |
| [`examples/mdc`](examples/mdc) | One publisher and any number of subscribers with Multi-Destination-Cast |
| [`examples/archive-multi-host`](examples/archive-multi-host) | Record a stream on one host, replay it on another |
| [`examples/archive-replication`](examples/archive-replication) | Replicate a recording to a backup, and switch a client over to it |
| [`examples/archive-purge`](examples/archive-purge) | Delete the start (purge) or the end (truncate) of a recording |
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

### Benchmarks

Round-trip latency and throughput with 32-byte messages on a cloud host with 4 virtual CPUs, medians of 5 runs:

| | Messages per second | p50 | p99 |
|---|--:|--:|--:|
| IPC, ping-pong | 2,872,805 | 0.29 us | 0.40 us |
| IPC, one way | 45,452,439 | | |
| UDP on one host, ping-pong | 193,366 | 4.68 us | 12.9 us |
| UDP on one host, one way | 6,223,994 | | |
| 3-member cluster, 100,000 commands/s offered | 100,000 | 817 us | 1,420 us |
| The same, low-latency settings | 100,000 | **111 us** | **321 us** |
| 3-member cluster, up to 256 commands at once | 222,508 | 1,088 us | 2,067 us |
| The same, low-latency settings | **515,195** | 454 us | 855 us |

[Benchmarks](docs/benchmarks.md) has the method, the limits, all results with their range, and how to run it on your host.
There is no comparison with the C and Java implementations on this host yet.

[`AGENTS.md`](AGENTS.md) describes the workflow and conventions.

## License

Licensed under the [Apache License 2.0](LICENSE).
