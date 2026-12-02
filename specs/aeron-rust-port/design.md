# Design Document

## Overview

This document describes the technical design for porting Aeron (Transport, Archive, Cluster) to Rust as a multi-crate Cargo workspace. The overarching goal is **interoperability at the wire-protocol and file-format level** with the Upstream_Implementation (Java/C) at Reference_Version, not a line-by-line source translation. This goal drives every design decision: memory layout, byte order, template ids, and protocol behavior must match exactly, while the internal API shape follows Rust idioms (ownership, `Result`, enums instead of magic numbers, zero-copy slices).

The design follows three sequential phases (Transport -> Archive -> Cluster), reflecting the dependency chain: Archive builds on Transport, and Cluster builds on both. Each phase has its own completion gate tied to the Interop_Test_Suite for that phase.

### Assumptions (open points not yet confirmed)

The following defaults are chosen to unblock design; revisit them if requirements differ:

- **A1 - Reference_Version = `1.53.0`.** This is the latest stable release of aeron-io/aeron at design time (released 2025-08-26, per the [aeron-io/aeron release page](https://github.com/aeron-io/aeron/releases/tag/1.53.0)). Content rephrased for compliance with licensing restrictions. This tag is recorded in `reference-version.toml` at the repo root, and every SBE schema and memory layout is taken from this tag.
- **A2 - Performance thresholds (Req 27):** p99 latency of Rust <= 120% of C, throughput of Rust >= 80% of C, measured on identical hardware. If no C baseline machine is available, benchmarks still run but the performance gate is enforced only when a committed C baseline exists in the repo.
- **A3 - Out-of-scope for the first port:** DPDK / `ef_vi` / io_uring media bindings (only standard non-blocking UDP sockets via `std::net` + `socket2` are supported; `socket2` provides `SO_SNDBUF`/`SO_RCVBUF`/`SO_REUSEADDR`, which `std::net` lacks, and agents poll their sockets directly in the duty cycle so no readiness selector such as `mio` is needed), the C API / JNI shim, and GUI tooling. `aeron-spy:` channels and response-channel support ARE in scope but are implemented after the core unicast/IPC path. Cluster backup/standby (ClusterBackup) is out of scope for the first port. These omissions do not break wire format and can be added later.
- **A4 - Rust toolchain pin:** `1.100.1` stable in `rust-toolchain.toml` (raised from the original `1.82.0`). No nightly features are used.
- **A5 - PBT library:** [`proptest`](https://docs.rs/proptest) for all property-based tests, minimum 100 iterations per property.
- **A6 - Concurrency model:** No async runtime on the hot path. The Media_Driver uses the agent / busy-spin model like upstream; only `std` threads are used.

### Cross-cutting design principles

1. **Format first, API second.** Every struct that maps to shared memory is defined by verified constant offsets, never by `#[repr(Rust)]` field ordering.
2. **Zero-copy on the hot path.** `offer`/`poll` operate directly on Term_Buffer slices with no heap allocation in steady state (Req 27.4).
3. **Controlled `unsafe`.** Every `unsafe` block carries a `// SAFETY:` comment stating the invariant (Req 1.6).
4. **Round-trip and invariant criteria are the test contract.** Each round-trip / invariant acceptance criterion maps to a correctness property executed with proptest.

## Architecture

### Workspace structure (Req 1.1)

The workspace is a Cargo workspace of focused crates, grouped by phase. Interop parity is isolated into `protocol` and `sbe` so that layout constants live in one place.

```
aeron-rust/                      (workspace root)
  Cargo.toml                     (workspace manifest)
  rust-toolchain.toml            (pins stable 1.100.1 - Req 1.3)
  reference-version.toml         (records Reference_Version = 1.53.0 - Req 1.2)
  crates/
    aeron-agrona/                (Agrona_Crate: atomic buffer, ring/broadcast buffers, counters, error log, idle strategy, agent runner)
    aeron-protocol/              (wire protocol, Frame_Codec, Frame_Printer, Channel_URI parser/printer, log buffer layout)
    aeron-sbe/                   (SBE_Codec: generated from upstream schema XML)
    aeron-driver/                (Media_Driver: Driver_Conductor, Sender, Receiver, flow/congestion/loss)
    aeron-client/                (Client, Client_Conductor, Publication, Subscription, Image, Fragment_Assembler)
    aeron-archive/               (Archive, Archive_Conductor, Catalog, recording, replay, replication)
    aeron-archive-client/        (Archive_Client)
    aeron-cluster/               (Consensus_Module + Clustered_Service_Container)
    aeron-cluster-client/        (Cluster_Client)
  interop/                       (Interop_Test_Suite harness, fixtures, scenarios)
  benches/                       (EmbeddedPingPong / EmbeddedThroughput equivalents - Req 27.1)
```

Dependency direction (compile-time): `agrona` <- `protocol` <- `sbe` is independent of protocol; `driver` and `client` depend on `agrona` + `protocol`; `archive` depends on `client` + `sbe`; `archive-client` depends on `client` + `sbe`; `cluster` depends on `archive` + `client` + `sbe`; `cluster-client` depends on `client` + `sbe`.

### Phase gating (Req 1.5)

```mermaid
flowchart LR
  P1[Phase 1: Transport] --> P2[Phase 2: Archive] --> P3[Phase 3: Cluster]
  P1 -.gate.-> G1{{Interop suite P1 passes}}
  P2 -.gate.-> G2{{Interop suite P2 passes}}
  P3 -.gate.-> G3{{Interop suite P3 passes}}
```

A phase is complete only when all its acceptance criteria are met and its Interop_Test_Suite passes. The CI_Pipeline (Req 1.4) runs `cargo fmt --check`, `cargo clippy --workspace -- -D warnings`, and `cargo test --workspace` on every commit; on `main` it additionally runs the interop suite for each completed phase (Req 28.4).

### Media Driver runtime topology (Req 9.1)

```mermaid
flowchart TB
  subgraph Client Process
    C[Client_Conductor]
    PUB[Publication / ExclusivePublication]
    SUB[Subscription / Image]
  end
  subgraph CnC[cnc.dat memory-mapped]
    TD[to-driver ManyToOne ring]
    TC[to-clients Broadcast]
    CNT[counters meta+values]
    ELOG[error log]
  end
  subgraph Media_Driver
    DC[Driver_Conductor]
    SND[Sender]
    RCV[Receiver]
  end
  C -- commands --> TD
  TC -- responses --> C
  DC --> TD
  DC --> TC
  DC --> CNT
  SND <--> NET[(UDP sockets)]
  RCV <--> NET
  PUB -- writes frames --> LB[(Log_Buffer mmap)]
  SND -- reads --> LB
  RCV -- writes --> LB2[(Image Log_Buffer mmap)]
  SUB -- reads --> LB2
```

Threading_Mode governs how `DC`, `SND`, `RCV` map to OS threads: DEDICATED gives each its own thread; SHARED_NETWORK shares Sender+Receiver on one thread and Conductor on another; SHARED runs all three on one thread; INVOKER runs them inline on the caller's thread via explicit `do_work()` invocation.

## Components and Interfaces

### aeron-agrona

- **AtomicBuffer** (Req 2): wraps a `*mut u8` + length over a heap or mmap region. Provides `get_i32`/`put_i32`/`get_i64`/`put_i64` (plain), `get_i64_volatile` (acquire), `put_i64_ordered` (release), `compare_and_set_i64`, `get_and_add_i64`, for i32/i64 at aligned offsets. All accesses are little-endian regardless of host byte order. Bounds and alignment are checked (bounds checks are compiled in via a feature flag, default on for debug/test).
- **ManyToOneRingBuffer / OneToOneRingBuffer** (Req 3): byte-for-byte layout parity with Agrona (record header = length i32 + type i32, 8-byte alignment; trailer fields at the Agrona-defined offsets: tail, head-cache, head, correlation counter, consumer heartbeat). `write(type, buf, offset, len) -> bool`, `read(handler, limit) -> usize`.
- **BroadcastTransmitter / BroadcastReceiver** (Req 3.6, 3.7): record + trailer layout parity; receiver reports lapped and increments the lapped count when overrun.
- **CountersManager** (Req 4): metadata record layout (state i32, type id i32, free-for-reuse deadline i64, 112-byte key, 380-byte label) and 128-byte value record, matching Agrona. `allocate`, `free`, `set`, iteration.
- **DistinctErrorLog** (Req 4.6): Agrona error-log layout; records (observation count, first/last timestamp, length, message), deduplicating by stack+message.
- **IdleStrategy** (busy-spin, yielding, sleeping, backoff) and **AgentRunner** (hosts an `Agent` with `do_work()` on a thread with an idle strategy).

### aeron-protocol

- **FrameCodec** (Req 5): encode/decode `DataHeader`, `SetupHeader`, `StatusMessage`, `Nak`, `Rttm`, `Error`, `ResponseSetup`, `Resolution`. All fields little-endian, frames aligned to 32 bytes (FRAME_ALIGNMENT). Decode validates length vs header length, version, and known frame type.
- **FramePrinter** (Req 5.6): `to_wire_bytes(&Frame) -> Vec<u8>` and `to_text(&Frame) -> String`.
- **ChannelUriParser / ChannelUriPrinter** (Req 6): parse `aeron:udp?...`, `aeron:ipc?...`, and the `aeron-spy:` prefix into `ChannelUri { prefix, media, params: BTreeMap<String,String> }`; print back to canonical string.
- **LogBufferDescriptor** (Req 7): constants and accessors for the 3 Term_Buffers + Log_Metadata; term rotation, tail counters, position arithmetic.

### aeron-sbe

- **SbeCodec** (Req 16): code generated at build time (`build.rs`) from the upstream schema XML for archive and cluster. Emits message-header encode/decode (block length, template id, schema id, version), fixed fields and var-length fields in schema order and endianness. Decoding validates schema id and supports forward compatibility by skipping to block length.

### aeron-driver

- **DriverConductor** (Req 8, 9): drains the to-driver ring, creates/reuses Network_Publication / IPC_Publication, creates Subscriptions and Images, sends responses on the to-clients broadcast, manages linger and client liveness, detects an active driver, and emits system counters.
- **Sender** (Req 10, 12, 13): sends SETUP until first SM, applies Flow_Control, handles NAKs via Retransmit_Handler, serves RTTM.
- **Receiver** (Req 10, 13): receives frames, writes into Image Log_Buffers, runs Loss_Detector + Congestion_Control, sends SMs/NAKs/RTTM replies, marks images inactive on timeout.
- **FlowControl** strategies: unicast, max/min multicast, tagged. **CongestionControl**: static window, CUBIC.

### aeron-client

- **Aeron / ClientConductor** (Req 8): connects to a CnC_File (Rust or upstream driver), sends commands, dispatches broadcast responses, handles driver-timeout.
- **Publication / ExclusivePublication** (Req 14): `offer`, vectored `offer`, `try_claim`, `append_padding` (exclusive), reserved-value supplier. Results are a Rust enum (see Data Models), never negative magic numbers.
- **Subscription / Image** (Req 15): `poll`, `controlled_poll`, `block_poll`, `raw_poll`; zero-copy borrowed slices into the Term_Buffer.
- **FragmentAssembler** (Req 15.6, 15.7): reassembles BEGIN..END fragments per session; discards orphan middle fragments and resets session state.

### aeron-archive / aeron-archive-client

- **ArchiveConductor** (Req 17-21): handles the Archive_Control_Protocol, recording, replay, replication; manages the Catalog and Segment_Files.
- **ReplicationSession** (Req 21): a non-blocking state machine inside the ArchiveConductor duty cycle that talks raw SBE to the source archive (it must not block the conductor, and `aeron-archive` does not depend on `aeron-archive-client`). As upstream, it extends a destination recording from a `control-mode=manual` subscription whose replay destination is the replication channel; live merge adds the live destination to the same subscription once the replay catches up, then removes the replay destination (MERGE signal). This requires two Media_Driver features: multi-destination subscriptions (`ADD_RCV_DESTINATION` / `REMOVE_RCV_DESTINATION`, one image fed by several transports) and local socket address counters (type 14, `rcv-local-sockaddr`) so a wildcard-port replication endpoint can be resolved.
- **Catalog** (Req 18): header + `RecordingDescriptor` records with upstream-compatible layout.
- **AeronArchive** (Req 20): synchronous client API (connect with AuthConnectRequest, start/stop/extend recording, replay, list, positions, truncate, purge, replicate).

### aeron-cluster / aeron-cluster-client

- **ConsensusModule** (Req 22-24): Election state machine, log replication + commit by quorum, snapshotting + Recording_Log.
  The consensus logic is sans-I/O: `ConsensusModuleCore` runs the Election and the leader/follower duties over two traits, `ConsensusTransport` (consensus messages) and `LogBackend` (the member's log recording, log publication/subscription, replay, replication, Recording_Log and node state). The deterministic simulation supplies in-memory implementations (Properties 17-21); a cluster node supplies Aeron publications/subscriptions and records the log through the local Archive. One deliberate deviation from upstream 1.53.0, found by the simulation: a follower in FOLLOWER_REPLAY that has no commit position yet gives up after the leader heartbeat timeout and canvasses again, instead of waiting indefinitely on a NewLeadershipTerm from a member that stopped leading. Likewise a member in any leader election state (not only LEADER_READY) restarts the election when it receives a CommitPosition for a newer term. And a member in CANVASS only follows a NewLeadershipTerm whose term is at least the candidate term it has voted in (Raft's rule; upstream accepts any), since following an older-term leader after voting lets that leader commit entries the newer-term leader lacks. To keep liveness, a leader that refuses a vote for a higher candidate term because its log is more recent restarts its election (Raft's step-down on a higher term) and then wins that term. Rust members send their highest voted term in the CanvassPosition `leadershipTermId` field (upstream receivers ignore it) and a Rust leader that sees a higher one steps down the same way. Finally, commit (and the leader's election progress) count only follower positions acknowledged in the leader's current term, Raft's commit rule; upstream's quorum position ignores the term, which lets canvassed positions of divergent older-term entries count towards a commit.
- **ClusteredServiceContainer** (Req 25): hosts Clustered_Services, delivers committed messages, provides timer/session/time APIs.
- **ClusterNode** (networked member, Req 22.2, 22.7, 23.1, 23.2, 23.6, 24.2, 24.4, 26.7): runs a `ConsensusModuleCore` for real. Its `LogBackend` records the Cluster_Log through the local Archive (log publication on the leader, follower log subscription with catch-up and live destinations, replay from the archive, archive replication for log replication), keeps the Recording_Log and node state file on disk, and records snapshots as archive recordings. Consensus messages use `AeronConsensusTransport`. Ingress and egress go through Aeron subscriptions and publications on the member's ingress endpoint and each session's response channel, and Clustered_Services are hosted in-process by `ClusteredServiceContainer`s. A node launcher lets the Interop_Test_Suite run Rust members next to Java members and clients. The deterministic simulation (`SimBackend`) stays the test double for Properties 17-21.
- **AeronCluster** (Req 26): Ingress/Egress client with leader failover.

## Data Models

### AtomicBuffer and shared-memory views

All shared-memory structs are accessed via offset constants, not Rust field layout:

```rust
pub struct AtomicBuffer<'a> { ptr: *mut u8, len: usize, _marker: PhantomData<&'a mut [u8]> }

// Frame headers are logical values decoded from/encoded to bytes.
pub struct DataHeader {
    pub frame_length: i32,     // offset 0
    pub version: u8,           // offset 4
    pub flags: u8,             // offset 5 (BEGIN=0x80, END=0x40 ...)
    pub frame_type: u16,       // offset 6 (DATA=0x00, PAD=0x00 variant, SETUP=0x01, ...)
    pub term_offset: i32,      // offset 8
    pub session_id: i32,       // offset 12
    pub stream_id: i32,        // offset 16
    pub term_id: i32,          // offset 20
    pub reserved_value: i64,   // offset 24
}   // header length 32, FRAME_ALIGNMENT = 32
```

Frame type / version / flag constants and header offsets are defined once in `aeron-protocol` and asserted against fixtures captured from upstream (Req 5.9).

### Channel URI

```rust
pub struct ChannelUri {
    pub prefix: Option<String>,     // e.g. "aeron-spy"
    pub media: Media,               // Udp | Ipc
    pub params: BTreeMap<String, String>,
}
```

`BTreeMap` gives deterministic ordering so that print produces a canonical form, which keeps the print->parse round-trip (Req 6.5) stable.

### Position arithmetic (Req 7.5, 7.7)

```
position(termId, termOffset) = (termId - initialTermId) * termLength + termOffset
termId     = initialTermId + (position / termLength)
termOffset = position % termLength
```

### Publication result (Req 14.10)

```rust
pub enum OfferResult {
    Position(i64),          // success: new stream position
    NotConnected,
    BackPressured,
    AdminAction,
    Closed,
    MaxPositionExceeded,
}
```

### Catalog RecordingDescriptor (Req 18.1)

Fields match the upstream SBE `RecordingDescriptor`: recording id, start/stop timestamp, start/stop position, initial term id, segment file length, term buffer length, MTU length, session id, stream id, plus var-length strings (stripped channel, original channel, source identity). Stored via `aeron-sbe`.

### Recording log entry (Req 24.3)

Fields: recording id, leadership term id, term base log position, log position, timestamp, service id, entry type, checksum. Fixed layout matching upstream.

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system - essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Atomic buffer put/get round-trip

*For all* i32/i64 values `v` and all aligned offsets `o` within capacity, putting `v` at `o` and then getting at `o` returns `v`, and the stored bytes are little-endian.

**Validates: Requirements 2.2, 2.5**

### Property 2: Many-to-one ring buffer exactly-once, ordered delivery

*For all* sets of messages written concurrently by multiple producers, the consumer receives every successfully written message exactly once, and the per-producer order of messages is preserved.

**Validates: Requirements 3.2**

### Property 3: One-to-one ring buffer round-trip

*For all* valid message sequences written to the one-to-one ring buffer, the sequence read by the consumer equals the written sequence, with order preserved.

**Validates: Requirements 3.8**

### Property 4: Broadcast lapped detection

*For all* transmit sequences that overrun a slower receiver, the receiver reports the lapped state and the lapped count is incremented.

**Validates: Requirements 3.7**

### Property 5: Frame header encode/decode round-trip

*For all* valid frame headers `h` of any frame type, encoding `h` to bytes and then decoding produces a header equal to `h`.

**Validates: Requirements 5.1, 5.7**

### Property 6: Frame bytes decode/encode round-trip

*For all* valid frame byte sequences `b`, decoding `b` and then encoding produces a byte sequence equal to `b`.

**Validates: Requirements 5.8**

### Property 7: Channel URI print/parse round-trip

*For all* valid `ChannelUri` values `u`, printing `u` and then parsing the result produces a `ChannelUri` equivalent to `u`.

**Validates: Requirements 6.4, 6.5**

### Property 8: Log buffer write/read round-trip

*For all* message sequences written to a Log_Buffer by an ExclusivePublication (including messages larger than the max payload to force fragmentation and term rotation), reading via an Image with a FragmentAssembler returns a message sequence equal to the written sequence.

**Validates: Requirements 7.6**

### Property 9: Position / (termId, termOffset) round-trip

*For all* valid `(termId, termOffset)` pairs, computing the Position and then computing back the termId and termOffset returns the original pair.

**Validates: Requirements 7.5, 7.7**

### Property 10: IPC publication round-trip

*For all* message sequences published via an IPC_Publication, a Subscription on the same channel and stream id receives a message sequence equal to the published sequence.

**Validates: Requirements 11.4**

### Property 11: Unicast sender limit is monotonic

*For all* sequences of Status Messages processed by unicast Flow_Control, each computed sender limit is greater than or equal to the previously computed sender limit.

**Validates: Requirements 12.6**

### Property 12: Fragment/reassemble round-trip

*For all* messages with lengths from 0 to the max message length, fragmenting the message via the Publication and then reassembling via the FragmentAssembler produces a message equal to the original.

**Validates: Requirements 15.8**

### Property 13: SBE message encode/decode round-trip

*For all* valid SBE messages `m` of any template, encoding `m` and then decoding produces a message equal to `m`.

**Validates: Requirements 16.2, 16.5**

### Property 14: Catalog descriptor round-trip

*For all* valid Recording_Descriptors `d`, writing `d` to the Catalog and then reading it back produces a descriptor equal to `d`.

**Validates: Requirements 18.6**

### Property 15: Replay round-trip

*For all* stopped Recordings, replaying the entire Recording produces a fragment sequence equal to the recorded fragment sequence.

**Validates: Requirements 19.6**

### Property 16: Replication byte equality

*For all* stopped source Recordings, the destination Recording after replication completes has byte content equal to the source Recording over the same position range.

**Validates: Requirements 21.5**

### Property 17: At most one leader per leadership term

*For all* simulated election runs with randomized message delivery and partitions, no two Cluster_Members are leader for the same leadership term id.

**Validates: Requirements 22.5**

### Property 18: Leadership term id is monotonic

*For all* sequences of successful Elections, the leadership term id increases monotonically across terms.

**Validates: Requirements 22.6**

### Property 19: Commit position is non-decreasing

*For all* sequences of quorum acknowledgements, the Commit_Position computed by the leader is non-decreasing over time.

**Validates: Requirements 23.5**

### Property 20: Cluster log consistency up to commit position

*For all* simulated replication runs across Cluster_Members with randomized delivery, the sequence of messages delivered to the Clustered_Service up to the Commit_Position is identical on every Cluster_Member.

**Validates: Requirements 23.7**

### Property 21: Snapshot + replay equals full replay

*For all* Clustered_Service command sequences reaching a log position `p`, restoring from the Snapshot at `p` and replaying the log from `p` produces a state equal to replaying the entire log from the beginning to `p`.

**Validates: Requirements 24.5**

### Property 22: Recording log entry round-trip

*For all* valid Recording_Log entries `e`, writing `e` and then reading it back produces an entry equal to `e`.

**Validates: Requirements 24.6**

## Error Handling

- **Typed errors per crate.** Each crate exposes a `thiserror`-based error enum (for example `BufferError::OutOfBounds`, `BufferError::Misaligned` for Req 2.3/2.4; `FrameError::Malformed`, `FrameError::UnsupportedVersion`, `FrameError::UnknownType` for Req 5.3-5.5; `UriError { position, cause }` for Req 6.3; `SbeError::SchemaMismatch` for Req 16.3). Public APIs return `Result<T, E>`; the hot path avoids allocation by using copy-cheap error variants.
- **Offer/poll results are not errors.** Back-pressure, not-connected, closed, admin-action, and max-position are normal control-flow outcomes modeled by `OfferResult` (Req 14.4-14.8), keeping `Result` for genuine failures.
- **Driver-side protocol errors** are reported to the client via the on-error response with an error code and descriptive message (Req 9.5), and recorded in the DistinctErrorLog with observation counts (Req 4.6).
- **Lifecycle timeouts** (driver timeout, client liveness, message timeout) surface as explicit errors through the registered error handler and trigger resource cleanup (Req 8.5, 8.6, 20.3).
- **Startup safety checks**: active-driver detection (Req 8.7), CnC version mismatch (Req 8.4), invalid term length (Req 7.2), and invalid/corrupt Catalog (Req 18.5) all fail fast with descriptive errors rather than proceeding.
- **Bounds checking** in the AtomicBuffer is feature-gated so that release builds can disable it for performance while debug/test builds keep it on; every `unsafe` block documents the invariant that makes elision sound (Req 1.6).

## Testing Strategy

The feature mixes pure logic (codecs, buffers, parsers, position math) with protocol/infrastructure behavior (driver lifecycle, networking, consensus against real nodes). Property-based testing applies to the pure/logic layers and to deterministic simulations of the consensus state machine; integration and interop tests cover the networked and upstream-parity behavior.

### Property-based tests (proptest - Assumption A5)

- Library: [`proptest`](https://docs.rs/proptest). Minimum 100 iterations per property.
- Each property test references its design property with a tag comment of the form:
  `// Feature: aeron-rust-port, Property {number}: {property_text}`
- Each correctness property (1-22) is implemented by a single property-based test.
- Properties 17-21 (consensus safety/consistency/snapshot) are implemented as **deterministic model-based simulations**: a seeded scheduler drives N in-memory nodes with randomized message delivery, reordering, and partitions, so the invariants are checked across many generated schedules without real networking.

### Unit / example tests

Focused on specific examples and edge cases that complement the properties, not duplicating broad input coverage:
- Offer/poll result conditions: NOT_CONNECTED, BACK_PRESSURED, ADMIN_ACTION, CLOSED, MAX_POSITION_EXCEEDED (Req 14.4-14.8).
- Error conditions: out-of-bounds/misaligned access (Req 2.3/2.4), oversized/insufficient-capacity ring writes (Req 3.3/3.4), malformed/unsupported/unknown frames (Req 5.3-5.5), invalid URIs (Req 6.3), invalid term length (Req 7.2), orphan middle fragment (Req 15.7), schema mismatch and forward-compatibility skipping (Req 16.3/16.4), invalid catalog (Req 18.5), out-of-range replay start (Req 19.4).
- Fixture decoding: frames captured from upstream decode to recorded expected values (Req 5.9).

### Integration and interop tests (Interop_Test_Suite - Req 28)

- The harness downloads the Upstream_Implementation at Reference_Version 1.53.0 and runs cross-implementation scenarios per phase (Req 28.2).
- Phase 1: Rust Client against Java/C driver over IPC and UDP unicast (Req 8.8); Rust driver vs Java/C driver transmitting 1,000,000 messages over UDP unicast/multicast with content and order matching (Req 10.7); AeronStat reads a Rust CnC_File correctly (Req 4.7); 5% packet-loss delivery (Req 13.6).
- Phase 2: Java ArchiveTool `verify` on a Rust-created archive (Req 18.7); record/list/replay/purge across Rust and Java archives/clients (Req 20.6).
- Phase 3: elect a new leader within 3 election timeouts when the leader stops in a 3-node cluster (Req 22.7); 10,000 echo request/response pairs across Rust/Java cluster and client combinations (Req 26.7).
- Fault-injection tests cover packet loss, reordering, and duplication for the driver, and stop/restart/partition for the Consensus_Module (Req 28.3).

### Benchmarks (Req 27)

`cargo bench` provides EmbeddedPingPong and EmbeddedThroughput equivalents. The performance gate (p99 <= 120% of C, throughput >= 80% of C) is enforced against a committed C baseline per Assumption A2, and steady-state `offer`/`poll` are checked to perform no heap allocation (Req 27.4).

### CI gating (Req 1.4, 28.4, 28.5)

Every commit runs `cargo fmt --check`, `cargo clippy --workspace -- -D warnings`, and `cargo test --workspace`. On `main`, the interop suites of all completed phases also run; a failing interop test fails the build and uploads both Rust and upstream process logs as artifacts.
