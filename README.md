# aeron-rust

A Rust port of [Aeron](https://github.com/aeron-io/aeron) (Transport, Archive and Cluster), interoperable with
upstream Aeron `1.53.0` at the wire-protocol and file-format level. Internal APIs follow Rust idioms; it is not a
line-by-line translation.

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
