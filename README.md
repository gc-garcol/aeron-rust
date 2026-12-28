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
| `crates/aeron-cluster-dashboard` | Web dashboard for cluster members |
| `examples/` | The [examples](#examples) |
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
commands per second and round-trip latency: mean, standard deviation, and p50 to p99.99999 and the maximum.

```sh
cargo bench -p aeron-benches --bench cluster -- ping-pong                                  # one command at a time
cargo bench -p aeron-benches --bench cluster -- throughput --window 256                    # 256 unanswered commands
cargo bench -p aeron-benches --bench cluster -- rate --rate 100000 --commands 10000000     # fixed load
```

- `rate` measures from the time each command was due, so a stall counts for every command it delayed.
- A percentile is only shown with enough samples: p99.99999 needs 10 million commands. Even then it is close to the
  maximum, so repeat the run before comparing.
- Client and members share the CPUs of one machine. Use the numbers to compare versions on the same machine.

Results on an Apple M4 (10 cores, 16 GB, macOS 27.2.1, Rust 1.100.1) with 32-byte commands, on 2026-12-29. Each column
is the median run, with the range of all runs in brackets:

| | `throughput --window 256` | `rate --rate 100000` |
|---|--:|--:|
| Runs x commands | 5 x 100,000 | 3 x 10,000,000 |
| Commands per second | **184,555** (173,235 to 192,021) | 100,000 (the offered load) |
| Payload | 5.9 MB/s | 3.2 MB/s |
| Mean latency | 1.39 ms (1.33 to 1.48) | 1.01 ms (0.91 to 1.22) |
| Standard deviation | 0.17 ms (0.12 to 0.24) | 1.64 ms (0.84 to 2.72) |
| p50 | 1.36 ms (1.32 to 1.42) | **0.86 ms** (0.85 to 0.88) |
| p99 | 1.85 ms (1.68 to 2.22) | 2.87 ms (1.50 to 13.13) |
| p99.9 | 3.22 ms (1.88 to 3.22) | 27.19 ms (18.85 to 41.30) |
| p99.99 | 3.56 ms (1.95 to 3.56) | 35.84 ms (25.13 to 54.31) |
| p99.99999 | too few commands | 38.33 ms (29.54 to 56.51) |
| Maximum | 3.56 ms (2.00 to 3.56) | 38.34 ms (29.55 to 56.52) |

- The machine was not idle: a macOS background process used about 2 of the 10 cores, so the tail is likely worse than on
  a quiet machine.
- `throughput` takes about half a second, so it rarely meets the stalls that shape the tail of `rate`.
- Two trial runs of `throughput` before these reached only about 13,000 commands per second. It did not happen again in 25
  runs, and the cause is not known.

[`AGENTS.md`](AGENTS.md) describes the workflow and conventions.

## License

The crates declare `Apache-2.0`. A `LICENSE` file has not been added yet.
