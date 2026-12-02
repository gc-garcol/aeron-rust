# aeron-rust

A Rust port of [Aeron](https://github.com/aeron-io/aeron) (Transport, Archive and Cluster), interoperable with
upstream Aeron `1.53.0` at the wire-protocol and file-format level. Internal APIs follow Rust idioms; it is not a
line-by-line translation.

> [!TIP]
> **📘 Guides** — start here
>
> | Guide | What it covers |
> |-------|----------------|
> | 🚀 **[Getting Started](https://github.com/gc-garcol/aeron-rust/wiki/Getting-Started)** | Add the crates, run a media driver, publish and subscribe |
> | 🗳️ **[Cluster Guide](https://github.com/gc-garcol/aeron-rust/wiki/Cluster-Guide)** | Write a replicated service, run `ClusterNode` members, connect with `AeronCluster` |
> | 💱 **[RFQ Example](https://github.com/gc-garcol/aeron-rust/wiki/RFQ-Example)** | A complete replicated RFQ server: run it, use the admin client, see how it is built |
> | 🏷️ **[Releases and Versioning](https://github.com/gc-garcol/aeron-rust/wiki/Releases-and-Versioning)** | Version policy, upgrading, cutting a release |
>
> Wiki sources live in [`docs/wiki`](docs/wiki).

## Status

| Phase | Scope | Status |
|-------|-------|--------|
| 1. Transport | Agrona primitives, wire protocol, Media Driver, client | ✅ Complete (interop gate passed) |
| 2. Archive | Recording, replay, catalog, replication, archive client | ✅ Complete (interop gate passed) |
| 3. Cluster | Consensus, election, log replication, snapshots, services, cluster client | ✅ Complete (interop gate passed) |

Phase 3 highlights:

- ✅ Election, log replication and commit, deterministic simulation (Properties 17-20)
- ✅ Clustered service container, snapshots and recovery (Property 21), session management
- ✅ `AeronCluster` client; interop: Rust client ↔ Java cluster, CI job
- ✅ Networked Rust cluster node (`ClusterNode`): archive-backed log, failover, restart, snapshots
- ✅ Interop: 10,000 echoes Rust client ↔ Java cluster and Java client ↔ Rust cluster; leader stop,
  restart and partition scenarios
- ✅ Phase 3 gate (27): all tests and the Phase 1-3 interop suites pass in CI

Task-level detail: [`specs/aeron-rust-port/tasks.md`](specs/aeron-rust-port/tasks.md).

**RFQ example** ([`examples/rfq`](examples/rfq), spec [`specs/rfq-example`](specs/rfq-example/tasks.md)): port of the
Aeron cookbook RFQ server on the `v0.1.0` release crates. ✅ Complete: codec, engine, clustered service with snapshots, `rfq_node`/`rfq_admin`, 143 tests including end-to-end on a real 3-member cluster.

**Archive unclean-stop recovery**: the Archive repairs recordings left without a stop position by a crash, so a
restarted cluster can extend and replicate its log. 🚧 In progress: stop-position recovery walk with torn-fragment repair (1), `Catalog::refresh_catalog` with property tests (2), repair at Archive start with integration tests (3), archive checkpoint passed (4), 3-member unclean-restart cluster test (5).

## Usage

The crates are installed from GitHub (not crates.io), pinned to a [release](https://github.com/gc-garcol/aeron-rust/releases) tag.
Requires Rust `1.100.1` or newer.

```toml
[dependencies]
aeron-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }
```

| To | Add |
|----|-----|
| Publish/subscribe | `aeron-client` (+ `aeron-driver` to embed the media driver) |
| Record and replay | `aeron-archive`, `aeron-archive-client` |
| Run a replicated service | `aeron-cluster` |
| Call a cluster | `aeron-cluster-client` |

**Cluster quick start**: a 3-member echo cluster and a client, all local:

```sh
cargo run -p aeron-cluster --example cluster_node -- 0     # three terminals: 0, 1, 2
cargo run -p aeron-cluster-client --example cluster_client
```

## Versioning

All crates share one version, released as tag `vX.Y.Z` ([SemVer](https://semver.org); `0.x` minors may break).
Changes: [CHANGELOG](CHANGELOG.md). Maintainers release with `scripts/release.sh X.Y.Z`
([details](https://github.com/gc-garcol/aeron-rust/wiki/Releases-and-Versioning)).

## Layout

| Path | Contents |
|------|----------|
| `crates/aeron-agrona`, `aeron-protocol`, `aeron-sbe` | Shared-memory primitives, frame codecs, SBE codecs |
| `crates/aeron-driver`, `aeron-client` | Media Driver and client library |
| `crates/aeron-archive`, `aeron-archive-client` | Archive and archive client |
| `crates/aeron-cluster`, `aeron-cluster-client` | Consensus module, cluster node, service container, cluster client |
| `interop/` | Interop suites and fixtures against upstream Aeron |
| `specs/` | Requirements, design and task list |

## Build and test

Requires Rust `1.100.1` (pinned in `rust-toolchain.toml`).

```sh
scripts/gate.sh                       # fmt, clippy -D warnings, build, tests
cargo test -p aeron-interop --test phase3 -- --ignored --test-threads=1   # interop (needs Java)
```

The interop suites download the upstream `1.53.0` jar on first run.

## License

TBD.
