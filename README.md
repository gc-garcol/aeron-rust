# aeron-rust

A Rust port of [Aeron](https://github.com/aeron-io/aeron) — Transport (Media Driver + client), Archive and Cluster.

The goal is **interoperability at the wire-protocol and file-format level** with upstream Aeron `1.53.0` (Java/C):
Rust and Java/C clients and drivers must be able to exchange data, record/replay archives and join the same cluster.
It is not a line-by-line translation; internal APIs follow Rust idioms.

> **Status:** Phase 1 (Transport) in progress — shared primitives, wire protocol, log buffers, driver core
> (IPC) and client conductor are implemented. See [`specs/aeron-rust-port/tasks.md`](specs/aeron-rust-port/tasks.md)
> for task-level progress.

## Roadmap

Built in three gated phases; each phase must pass its interop suite before the next starts.

1. **Transport** — shared-memory primitives (Agrona equivalents), wire protocol, Media Driver, client library.
2. **Archive** — recording, replay, catalog, archive control protocol, replication, archive client.
3. **Cluster** — Raft consensus module, election, log replication, snapshots, clustered service container, cluster client.

## Layout

Cargo workspace of crates under `crates/`: `aeron-agrona`, `aeron-protocol`, `aeron-sbe`, `aeron-driver`,
`aeron-client`, `aeron-archive`, `aeron-archive-client`, `aeron-cluster`, `aeron-cluster-client`,
plus `interop/` (tests and fixtures against upstream) and `benches/`.

## Toolchain

Rust stable `1.100.1` (pinned in `rust-toolchain.toml`), no nightly, no async runtime on the hot path.

## Building and testing

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Upstream frame fixtures are regenerated with `interop/fixtures/frames/generate.sh` (needs Java 11+ and
network access to Maven Central to fetch the Aeron `1.53.0` jar).

## License

TBD.
