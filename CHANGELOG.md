# Changelog

All notable changes are listed here. The project follows [Semantic Versioning](https://semver.org);
while the version is `0.x`, a minor release may contain breaking changes. Every crate of the
workspace shares one version and is released together under the tag `v<version>`.

## [Unreleased]

### Added

- **RFQ example**: `rfq_http`, a client that takes the commands of `rfq_admin` over HTTP, for `curl`.
- **Benchmarks**: `cluster` measures a 3-member cluster: commands per second, and latency with its standard
  deviation and percentiles up to p99.99999, for ping-pong, a window of unanswered commands or a fixed rate.
- **Auction example**: live auctions on a 3-member cluster with a trading screen, a backup and a standby. Traces, metrics
  and logs go to Tempo, Prometheus and Loki over OpenTelemetry, and k6 benchmarks it.
- **Cluster dashboard**: shows backups and standbys: state, source, bytes behind the cluster, snapshots and errors. Serve
  a `BackupDashboard` next to each and name them in `DashboardConfig::backups`, a new field.
- **Cluster**: `ClusterBackup::monitor`, and the times of start, last update and errors in `BackupStatus`.
- **MDC example**, after the Aeron documentation: one publisher and any number of subscribers over UDP unicast, with dynamic
  or manual destinations and flow control for the slowest, the fastest or a group.
- **Archive examples**, after the Aeron documentation: `archive-multi-host` records a stream on one host and replays it on
  another; `archive-replication` adds a backup that a client goes on from;
  `archive-purge` keeps a recording small by purging its start, and cuts its end by truncation.
- **Cluster**: `ClusterNodeConfig::idle_sleep`, `archive_idle_sleep` and `driver_properties`, and
  `ArchiveContext::idle_sleep`. Zero yields instead of sleeping, for lower latency on a core that is always busy. The
  defaults are unchanged.
- **Benchmarks**: `suite` measures IPC, UDP and the cluster with every process on its own, in repeated runs, and writes
  tables, every run and latency histograms.

### Changed

- **RFQ example**: includes the former backup example. `rfq_backup`, `rfq_restore` and `rfq_standby` run with
  `examples/rfq/Cargo.toml`, also on the release crates; `examples/backup` is gone.

### Fixed

- **Cluster**: members and backups on separate hosts could not replicate the log, so no leader was elected. The archive
  got its answers on `localhost` whatever `ClusterNodeConfig::replication_channel` said.

## [0.3.0] - 2026-12-28

### Added

- **Cluster**: `ClusterBackup`, a port of upstream's: copies snapshots and the committed log of a
  cluster and follows them, for a listener to read too. Members answer its queries. Not checked
  against a Java cluster yet.
- **Cluster**: `restore_member` builds a member from a backup, to replace a lost one or to start a
  new cluster.
- **Cluster dashboard**: the crate `aeron-cluster-dashboard` serves a dashboard next to any
  `ClusterNode`: health with reasons, members, charts of the last 15 minutes, roles, sessions,
  terms, snapshots and errors, and optionally a button that takes a snapshot.
- **Cluster**: `ClusterNode::details` and `ClusterNode::monitor` report progress of the members,
  sessions, terms, snapshots, errors with their time and the longest duty cycle.
- **Backup example**: `rfq_backup`, `rfq_restore` and `rfq_standby` for the cluster of the RFQ
  example. The standby can take over; it is a design of this project, not a port.

### Fixed

- **Cluster**: a new leader takes no requests before it applied its log. Before, a client that
  connected during the election could get a session id that had been used already.
- **Cluster**: a member elected again soon after it led can write the log. Before, its earlier log
  publication could still be in the driver, and nothing was committed until the next election.

## [0.2.3] - 2026-12-28

### Fixed

- **Cluster client**: `AeronCluster::connect` asks the members again after they all redirected it.
  Before, a client that connected while a leader was being elected never reached the new leader
  and timed out.

### Added

- **RFQ example**: a dashboard of the cluster on `http://localhost:202m9`, served by every
  `rfq_node`: health, a card per member, roles over the last two minutes and an event log.

### Changed

- **RFQ example**: builds on the crates of the same checkout. `examples/rfq/release/Cargo.toml`
  builds it on the published release.

## [0.2.2] - 2026-12-28

### Fixed

- **Cluster**: a member that stops and starts again rejoins without election errors. The join
  position of the log is taken from where its recording was extended, not from the recording's
  live position, which had often moved on already
  (`followerCatchupAwait - joinPosition=… greater than logPosition=…`).
- **Cluster**: a follower that loses the log image while the leader is alive enters an election
  (`log disconnected from leader`), as upstream does. Before, it stayed behind forever.
- **Cluster**: responses to one client no longer wait behind those for a client that is gone.
  Before, new clients could time out while connecting to a healthy cluster.
- **Cluster**: `ClusterNode` paces the log by its slowest live follower
  (`MinMulticastFlowControl`), so a member catching up is not overrun by the leader.

### Changed

- **Cluster**: the default log term length of `ClusterNode` is 1 MiB, was 64 KiB. An existing
  log keeps the term length it was recorded with.
- **Archive**: the Archive refuses to start when the last fragment of an unstopped recording may
  be incomplete, as upstream does, and leaves the file untouched for `ArchiveTool verify`.
  Before (0.2.0), the fragment was dropped and zeroed, which could erase valid data that holds
  a page of zeros.

## [0.2.1] - 2026-12-03

### Fixed

- **Driver**: `aeron.dir.delete.on.start` now takes over the directory even when its heartbeat is
  recent, as upstream does. Before, restarting a cluster member within `driver_timeout` (10 s) of
  killing it failed with `active driver detected`.

## [0.2.0] - 2026-12-02

### Fixed

- **Archive**: recordings left without a stop position by an unclean shutdown (crash, kill) are
  now repaired when the Archive starts, as upstream does: the stop position is recovered from the
  last segment file. Before, such a recording stayed "active" forever, so a restarted cluster
  member failed with `log recording did not start` and `cannot replicate to active recording`.
  A fragment torn by the crash is excluded and zeroed on disk (upstream refuses to start and
  leaves this to `ArchiveTool verify`).

### Added

- `aeron_archive::segment::recover_stop_position`, `Catalog::refresh_catalog` and
  `CatalogError::Recovery` (names the recording and segment file when recovery fails).

## [0.1.0] - 2026-12-02

First release: all three phases of the port, interoperable with upstream Aeron `1.53.0`.

### Added

- **Transport**: Agrona-equivalent shared-memory primitives, wire protocol and SBE codecs, Media
  Driver (IPC, UDP unicast/multicast, MDC/MDS) and client library.
- **Archive**: recording, replay, catalog, archive control protocol, replication with live merge,
  archive client.
- **Cluster**: consensus module (election, log replication, commit), snapshots and recovery,
  clustered service container, session management, networked cluster member (`ClusterNode`),
  `AeronCluster` client.
- Interop suites against Java/C Aeron `1.53.0` for every phase, run in CI.

[Unreleased]: https://github.com/gc-garcol/aeron-rust/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/gc-garcol/aeron-rust/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/gc-garcol/aeron-rust/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/gc-garcol/aeron-rust/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/gc-garcol/aeron-rust/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/gc-garcol/aeron-rust/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/gc-garcol/aeron-rust/releases/tag/v0.1.0
