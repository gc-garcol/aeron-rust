# Implementation Plan: Aeron Rust Port

## Overview

This plan implements the Aeron port in Rust as a multi-crate Cargo workspace, in three gated phases: Transport (Phase 1), Archive (Phase 2) and Cluster (Phase 3). Each phase builds strictly on the previous one. Layout-critical code (buffers, frames, log buffers, CnC, SBE, catalog, recording log) is implemented first and locked down with property-based tests (`proptest`, minimum 100 iterations), then the runtime components are wired on top. Every phase ends with interop scenarios against upstream Aeron 1.53.0 and a checkpoint that acts as the phase gate (Req 1.5).

All code is Rust (toolchain 1.100.1 stable). Property tests carry the tag comment `// Feature: aeron-rust-port, Property {number}: {property_text}`.

## Definition of Done (applies to every task)

A task (or sub-task) is done only when all of the following hold on the exact tree being committed:

1. `scripts/gate.sh` passes: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo build --workspace` and `cargo test --workspace` all exit 0 (the same steps as the CI `check` job).
2. The task's own tests exist and pass (new tests for new behaviour; for a bug fix, a test that failed before the fix).
3. Tasks touching `interop/` or a phase's interop scenarios also pass `cargo test -p aeron-interop -- --ignored --test-threads=1` locally.
4. No debug output, `todo!()`, `#[ignore]` without a stated reason, or commented-out code is left behind.

If any step fails, fix the cause and rerun the whole gate until it passes; do not tick the task, do not commit it and do not start the next task in the meantime. Only then tick the checkbox, commit the code, tests and tick together (one commit per task, see `AGENTS.md`) and push to `origin main`. A CI failure found after the push is fixed in a follow-up commit before the next task starts.

## Tasks

### Phase 1: Transport

- [x] 1. Set up the Cargo workspace, toolchain pin and CI
  - Create the root `Cargo.toml` workspace manifest and the crates `aeron-agrona`, `aeron-protocol`, `aeron-sbe`, `aeron-driver`, `aeron-client`, `aeron-archive`, `aeron-archive-client`, `aeron-cluster`, `aeron-cluster-client`, plus the `interop/` and `benches/` directories, with dependency directions as described in the design
  - Add `rust-toolchain.toml` pinning stable `1.100.1` and `reference-version.toml` recording `1.53.0`
  - Add `proptest` and `thiserror` as pinned workspace dependencies
  - Add a CI workflow running `cargo fmt --check`, `cargo clippy --workspace -- -D warnings` (with `clippy::undocumented_unsafe_blocks` denied to enforce `// SAFETY:` comments) and `cargo test --workspace` on Linux x86_64, Linux aarch64 and macOS aarch64
  - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.6_

- [x] 2. Implement shared primitives in `aeron-agrona`
  - [x] 2.1 Implement `AtomicBuffer`
    - Plain get/put, get-volatile (acquire), put-ordered (release), compare-and-set and get-and-add for i32/i64; little-endian storage on all hosts
    - Feature-gated bounds checking returning `BufferError::OutOfBounds`; alignment checking for atomic ops returning `BufferError::Misaligned`
    - Support heap-backed and mmap-backed regions; document every `unsafe` block with `// SAFETY:`
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 1.6_

  - [x]* 2.2 Write property test for `AtomicBuffer`
    - **Property 1: Atomic buffer put/get round-trip**
    - **Validates: Requirements 2.2, 2.5**

  - [x]* 2.3 Write unit tests for `AtomicBuffer` error conditions
    - Out-of-bounds access and misaligned atomic access
    - _Requirements: 2.3, 2.4_

  - [x] 2.4 Implement `ManyToOneRingBuffer` and `OneToOneRingBuffer`
    - Record layout (length, type, payload, 8-byte alignment) and trailer (tail, head cache, head, correlation counter, consumer heartbeat) at Agrona 1.53.0-compatible offsets
    - `write` returns an error for messages above max message length and `false` when capacity is insufficient; `read(handler, limit)`
    - _Requirements: 3.1, 3.3, 3.4, 3.5_

  - [x]* 2.5 Write property test for `ManyToOneRingBuffer`
    - **Property 2: Many-to-one ring buffer exactly-once, ordered delivery**
    - Use multiple producer threads with tagged messages and verify per-producer order
    - **Validates: Requirements 3.2**

  - [x]* 2.6 Write property test for `OneToOneRingBuffer`
    - **Property 3: One-to-one ring buffer round-trip**
    - **Validates: Requirements 3.8**

  - [x]* 2.7 Write unit tests for ring buffer edge cases
    - Oversized message rejection, full buffer returns `false`, trailer offsets match Agrona constants
    - _Requirements: 3.1, 3.3, 3.4_

  - [x] 2.8 Implement `BroadcastTransmitter` and `BroadcastReceiver`
    - Record and trailer layout compatible with Agrona; lapped detection and lapped count on the receiver; copy-receiver helper for the client side
    - _Requirements: 3.6, 3.7_

  - [x]* 2.9 Write property test for broadcast lapping
    - **Property 4: Broadcast lapped detection**
    - **Validates: Requirements 3.7**

  - [x] 2.10 Implement `CountersManager` and `CountersReader`
    - Metadata record (state, type id, free-for-reuse deadline, 112-byte key, 380-byte label) and 128-byte value record
    - `allocate` writes ALLOCATED state and returns the id; `free` sets RECLAIMED and reuses ids only after the free-for-reuse timeout; out-of-capacity error when full
    - _Requirements: 4.1, 4.2, 4.3, 4.4_

  - [x]* 2.11 Write unit tests for `CountersManager`
    - Allocation state, reuse after timeout only, out-of-capacity error, layout offsets
    - _Requirements: 4.1, 4.2, 4.3, 4.4_

  - [x] 2.12 Implement `DistinctErrorLog`
    - Agrona error-log layout (length, observation count, last/first timestamp, encoded error); increment observation count for duplicate errors
    - _Requirements: 4.6_

  - [x] 2.13 Implement `IdleStrategy` variants and `AgentRunner`
    - Busy-spin, yielding, sleeping and backoff strategies; `Agent` trait with `do_work()`, `on_start`, `on_close`; `AgentRunner` on a `std` thread and `AgentInvoker` for inline invocation
    - _Requirements: 9.1_

- [x] 3. Implement the wire protocol in `aeron-protocol`
  - [x] 3.1 Implement `FrameCodec`
    - Encode/decode DATA, PAD, SETUP, SM, NAK, RTTM, ERR, RSP_SETUP and RES headers with upstream byte layout, frame type, version and flags; little-endian fields; FRAME_ALIGNMENT = 32
    - Return `FrameError::Malformed`, `FrameError::UnsupportedVersion` and `FrameError::UnknownType` as appropriate
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5_

  - [x]* 3.2 Write property test for frame header round-trip
    - **Property 5: Frame header encode/decode round-trip**
    - **Validates: Requirements 5.1, 5.7**

  - [x]* 3.3 Write property test for frame bytes round-trip
    - **Property 6: Frame bytes decode/encode round-trip**
    - **Validates: Requirements 5.8**

  - [x]* 3.4 Write unit tests for frame decode errors and upstream fixtures
    - Short datagrams, wrong version, unknown frame type; decode fixture frames under `interop/fixtures/frames/` and compare with recorded values
    - _Requirements: 5.3, 5.4, 5.5, 5.9_

  - [x] 3.5 Implement `FramePrinter`
    - `to_wire_bytes(&Frame)` and `to_text(&Frame)` describing every header field
    - _Requirements: 5.6_

  - [x] 3.6 Implement `ChannelUriParser` and `ChannelUriPrinter`
    - Parse `aeron:udp?...`, `aeron:ipc?...` and the `aeron-spy:` prefix into `ChannelUri { prefix, media, params: BTreeMap }`
    - Recognize all parameters listed in Req 6.2; return `UriError { position, cause }` for invalid syntax or unsupported media; print canonical form
    - _Requirements: 6.1, 6.2, 6.3, 6.4_

  - [x]* 3.7 Write property test for Channel URI round-trip
    - **Property 7: Channel URI print/parse round-trip**
    - **Validates: Requirements 6.4, 6.5**

  - [x]* 3.8 Write unit tests for invalid Channel URIs
    - Bad prefix, unsupported media, malformed key-value pairs; verify reported error position
    - _Requirements: 6.3_

  - [x] 3.9 Implement `LogBufferDescriptor` and position arithmetic
    - Layout of 3 Term_Buffers + Log_Metadata (tail counters, active term count, default frame header, MTU, term length, page size, correlation id, status flags) at upstream offsets
    - Term length validation (power of 2, 64 KiB to 1 GiB); `compute_position`, `compute_term_id_from_position`, `compute_term_offset_from_position`
    - _Requirements: 7.1, 7.2, 7.5_

  - [x]* 3.10 Write property test for position arithmetic
    - **Property 9: Position / (termId, termOffset) round-trip**
    - **Validates: Requirements 7.5, 7.7**

  - [x] 3.11 Implement CnC file descriptor and driver-client command/response flyweights
    - CnC header (version, region lengths, client liveness timeout, start timestamp, PID) and region offsets
    - Command flyweights (add/remove publication, subscription, counter, destination, client keepalive, client close, terminate driver) and response flyweights (on error, available image, publication ready, operation success, unavailable image, exclusive publication ready, subscription ready, counter ready, unavailable counter, client timeout) with upstream type ids and layouts
    - _Requirements: 8.1, 8.2, 8.3_

- [x] 4. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 5. Implement log buffer read/write paths in `aeron-client`
  - [x] 5.1 Implement concurrent and exclusive term appenders
    - Message fragmentation with BEGIN/END flags when length exceeds max payload, PAD frame and term rotation via active term count, `append_padding`, reserved value supplier
    - _Requirements: 7.3, 7.4, 14.1, 14.2, 14.9_

  - [x] 5.2 Implement term reader, `Image` and `FragmentAssembler`
    - `poll`, `controlled_poll` (ABORT, BREAK, COMMIT, CONTINUE with upstream semantics), `block_poll`, `raw_poll` with fragment limits and zero-copy borrowed slices
    - `FragmentAssembler` reassembles BEGIN..END per session id and discards orphan middle fragments, resetting session state
    - _Requirements: 15.1, 15.2, 15.3, 15.4, 15.6, 15.7_

  - [x]* 5.3 Write property test for log buffer round-trip
    - **Property 8: Log buffer write/read round-trip**
    - Generate messages larger than max payload to force fragmentation and term rotation
    - **Validates: Requirements 7.6**

  - [x]* 5.4 Write property test for fragment/reassemble round-trip
    - **Property 12: Fragment/reassemble round-trip**
    - **Validates: Requirements 15.8**

  - [x]* 5.5 Write unit tests for controlled poll actions and orphan fragments
    - ABORT keeps position, BREAK/COMMIT/CONTINUE semantics, orphan middle fragment discarded
    - _Requirements: 15.3, 15.4, 15.7_

- [x] 6. Implement Media Driver core in `aeron-driver`
  - [x] 6.1 Implement driver configuration and context
    - Read upstream-named keys from environment variables and system-property-style config (`aeron.dir`, `aeron.threading.mode`, `aeron.term.buffer.length`, `aeron.mtu.length`, timeouts, etc.)
    - _Requirements: 9.1, 9.2_

  - [x] 6.2 Implement CnC file creation, active driver detection and system counters
    - Create `cnc.dat` in `aeron.dir` with compatible header; refuse to start if an active driver's CnC is present
    - Allocate system counters with upstream type ids and labels; wire `DistinctErrorLog` for agent errors
    - _Requirements: 4.5, 4.6, 8.1, 8.7_

  - [x] 6.3 Implement `DriverConductor` command processing and IPC publications
    - Drain the to-driver ring; add/remove publication (create or reuse Network/IPC publication), add/remove subscription, add/remove counter; send responses on the broadcast buffer
    - Create IPC log buffers, compute publisher limit from slowest subscriber plus term window, untethered subscription handling for `tether=false`
    - Validate URIs and parameters (including term length) and send on error with code and message; linger timeout on zero reference count; client liveness timeout releasing resources and sending on client timeout
    - _Requirements: 7.2, 8.6, 9.3, 9.4, 9.5, 9.6, 11.1, 11.2, 11.3_

  - [x] 6.4 Implement authenticated driver termination
    - Terminate driver command with configurable termination validator
    - _Requirements: 9.7_

  - [x]* 6.5 Write unit tests for `DriverConductor`
    - Invalid URI and conflicting parameter errors, invalid term length, linger behavior, client timeout, active driver detection
    - _Requirements: 7.2, 8.6, 8.7, 9.5, 9.6_

- [x] 7. Implement the client API in `aeron-client`
  - [x] 7.1 Implement `Aeron` connect and `ClientConductor`
    - Map the CnC file, validate CnC major version (version mismatch error), send commands, dispatch broadcast responses, keepalive, driver timeout detection with error handler and resource close
    - Invoke available/unavailable image handlers on subscriptions
    - _Requirements: 8.2, 8.3, 8.4, 8.5, 15.5_

  - [x] 7.2 Implement `Publication` and `ExclusivePublication` handles
    - `offer`, vectored `offer`, `try_claim`, `append_padding` (exclusive) returning `OfferResult` (Position, NotConnected, BackPressured, AdminAction, Closed, MaxPositionExceeded)
    - No heap allocation on the steady-state `offer` path
    - _Requirements: 14.1, 14.2, 14.3, 14.4, 14.5, 14.6, 14.7, 14.8, 14.10, 27.4_

  - [x] 7.3 Implement `Subscription` handle
    - Poll methods over all images, image list management, no heap allocation on the steady-state `poll` path
    - _Requirements: 15.1, 15.5, 27.4_

  - [x]* 7.4 Write property test for IPC publication round-trip
    - **Property 10: IPC publication round-trip**
    - Run an embedded driver in INVOKER mode within the test
    - **Validates: Requirements 11.4**

  - [x]* 7.5 Write unit tests for offer results
    - NOT_CONNECTED, BACK_PRESSURED, ADMIN_ACTION, CLOSED, MAX_POSITION_EXCEEDED, CnC version mismatch
    - _Requirements: 8.4, 14.4, 14.5, 14.6, 14.7, 14.8_

- [x] 8. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 9. Implement UDP transport in `aeron-driver`
  - [x] 9.1 Implement UDP channel transport
    - Socket setup via `std::net` + `socket2`, `so-sndbuf`/`so-rcvbuf`, multicast join on configured interface with `ttl`
    - _Requirements: 10.3_

  - [x] 9.2 Implement `NetworkPublication` and `Sender`
    - Send SETUP until first SM, send data within the sender limit, handle SM and RTTM, dynamic MDC sending to receivers registered via SMs on the control endpoint
    - _Requirements: 10.1, 10.4, 13.5_

  - [x] 9.3 Implement Flow_Control strategies
    - Unicast, max multicast, min multicast (with group min size) and tagged, selected via `fc`; receiver timeout exclusion
    - _Requirements: 12.1, 12.2, 12.3, 12.4_

  - [x]* 9.4 Write property test for unicast flow control
    - **Property 11: Unicast sender limit is monotonic**
    - **Validates: Requirements 12.6**

  - [x] 9.5 Implement `Receiver` and network `Image` creation
    - Receive frames, create Images on matching SETUP and notify the conductor (on available image), write into Image log buffers, send SMs, mark Images inactive on liveness timeout (on unavailable image), respond to RTTM requests
    - _Requirements: 10.2, 10.6, 13.5_

  - [x] 9.6 Implement Congestion_Control strategies
    - Static window and CUBIC, selected via `cc`
    - _Requirements: 12.5_

  - [x] 9.7 Implement `LossDetector` and `RetransmitHandler`
    - Gap detection with NAK delay; retransmit after delay, duplicate NAK suppression within linger, ignore overwritten regions and increment counter; PAD fill for `reliable=false`
    - _Requirements: 13.1, 13.2, 13.3, 13.4_

  - [x]* 9.8 Write unit tests for loss detection and retransmit
    - NAK timing, duplicate NAK suppression, overwritten-region NAK counter, unreliable PAD fill
    - _Requirements: 13.1, 13.2, 13.3, 13.4_

  - [x] 9.9 Implement manual MDC and destination commands
    - Add/remove destination commands, `control-mode=manual` sending only to added destinations
    - _Requirements: 10.5_

  - [x] 9.10 Wire Threading_Modes into the Media_Driver
    - DEDICATED, SHARED_NETWORK, SHARED and INVOKER mapping of Conductor, Sender and Receiver agents
    - _Requirements: 9.1_

  - [x]* 9.11 Write network fault simulation tests
    - Loss, reordering and duplication injection via a test transport; verify ordered complete delivery
    - _Requirements: 13.6, 28.3_

- [x] 10. Implement Phase 1 interop suite and benchmarks
  - [x] 10.1 Implement the interop harness
    - Download upstream Aeron 1.53.0 (Java jars and C driver build), launch/stop upstream processes, collect logs
    - _Requirements: 28.2_

  - [x] 10.2 Implement Phase 1 interop scenarios
    - Rust Client with Java/C driver over IPC and UDP unicast; Rust driver vs Java/C driver with 1,000,000 messages over unicast and multicast; `AeronStat` reading a Rust CnC file; 5% packet loss delivery; capture frame fixtures from upstream
    - _Requirements: 4.7, 5.9, 8.8, 10.7, 13.6_

  - [x] 10.3 Implement benchmarks
    - `EmbeddedPingPong` and `EmbeddedThroughput` equivalents under `cargo bench`; comparison against committed C baseline (p99 <= 120%, throughput >= 80%); allocation-counting test for steady-state `offer`/`poll`
    - _Requirements: 27.1, 27.2, 27.3, 27.4_

  - [x] 10.4 Add Phase 1 interop job to CI
    - Run on `main`; fail the build on interop failure and upload Rust and upstream process logs as artifacts
    - _Requirements: 28.4, 28.5_

- [x] 11. Checkpoint - Phase 1 gate: ensure all tests and Phase 1 interop suite pass
  - Ensure all tests pass, ask the user if questions arise.

### Phase 2: Archive

- [x] 12. Implement SBE codecs in `aeron-sbe`
  - [x] 12.1 Implement `build.rs` SBE code generator
    - Vendor `aeron-archive-codecs.xml`, `aeron-cluster-codecs.xml`, `aeron-cluster-mark-codecs.xml` from 1.53.0; generate message header, fixed and var-length fields in schema order and endianness
    - Schema id validation (`SbeError::SchemaMismatch`) and forward-compatible decoding via block length
    - _Requirements: 16.1, 16.2, 16.3, 16.4_

  - [x]* 12.2 Write property test for SBE round-trip
    - **Property 13: SBE message encode/decode round-trip**
    - **Validates: Requirements 16.2, 16.5**

  - [x]* 12.3 Write unit tests for SBE schema mismatch and forward compatibility
    - _Requirements: 16.3, 16.4_

- [x] 13. Implement the Catalog in `aeron-archive`
  - [x] 13.1 Implement `Catalog`
    - Header and `RecordingDescriptor` layout compatible with upstream; load existing descriptors and continue recording ids; header/checksum validation with descriptive startup error
    - _Requirements: 18.1, 18.2, 18.5_

  - [x]* 13.2 Write property test for Catalog round-trip
    - **Property 14: Catalog descriptor round-trip**
    - **Validates: Requirements 18.6**

  - [x]* 13.3 Write unit tests for invalid Catalog
    - Corrupt header and invalid checksum refuse startup
    - _Requirements: 18.5_

- [x] 14. Implement Archive conductor, recording and replay
  - [x] 14.1 Implement Archive context, `ArchiveConductor` and control sessions
    - Control request subscription, control session lifecycle, SBE-based ControlResponse and RecordingSignalEvent, pluggable authenticator with challenge/response
    - _Requirements: 20.1, 20.5_

  - [x] 14.2 Implement recording
    - Start/stop recording subscriptions, recorder writing Segment_Files `<recordingId>-<segmentBasePosition>.rec`, recording position counter, fsync by sync level, stop position/timestamp update with STOP signal, extend recording, duplicate subscription error
    - _Requirements: 17.1, 17.2, 17.3, 17.4, 17.5, 17.6, 17.7_

  - [x] 14.3 Implement list, truncate, purge and segment operations
    - ListRecordings, ListRecordingsForUri, ListRecording in ascending id order; purge deletes segments and marks DELETED; truncate, get recording/stop position, create/delete segments
    - _Requirements: 18.3, 18.4, 20.4_

  - [x] 14.4 Implement replay
    - Exclusive publication with session id from low 32 bits of replay session id; bounded and live-following replay; bounding limit counter; start position validation; stop replay
    - _Requirements: 19.1, 19.2, 19.3, 19.4, 19.5_

  - [x]* 14.5 Write property test for replay round-trip
    - **Property 15: Replay round-trip**
    - **Validates: Requirements 19.6**

  - [x]* 14.6 Write unit tests for replay validation
    - Out-of-range and non-frame-aligned start positions return ERROR
    - _Requirements: 19.4_

- [x] 15. Implement `AeronArchive` client in `aeron-archive-client`
  - [x] 15.1 Implement `AeronArchive`
    - AuthConnectRequest with response channel and version, wait for ControlResponse OK within message timeout (timeout error otherwise); synchronous API for all operations listed in Req 20.4
    - _Requirements: 20.2, 20.3, 20.4_

  - [x]* 15.2 Write integration tests for Rust Archive with Rust Archive_Client
    - Record, list, replay, purge flow and connect timeout
    - _Requirements: 20.3, 20.4_

- [x] 16. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 17. Implement replication
  - [x] 17.1 Implement replication sessions in `ArchiveConductor`
    - Connect to source archive, replay into new or specified destination recording, live merge, stop position, SYNC/REPLICATE_END/STOP signals, stop replication
    - _Requirements: 21.1, 21.2, 21.3, 21.4_

  - [x]* 17.2 Write property test for replication byte equality
    - **Property 16: Replication byte equality**
    - **Validates: Requirements 21.5**

- [x] 18. Implement Phase 2 interop suite
  - [x] 18.1 Implement Phase 2 interop scenarios
    - Java `ArchiveTool verify` on a Rust archive directory; Rust client with Java Archive and Java client with Rust Archive performing record, list, replay, purge
    - _Requirements: 18.7, 20.6_

  - [x] 18.2 Add Phase 2 interop job to CI
    - _Requirements: 28.4, 28.5_

- [x] 19. Checkpoint - Phase 2 gate: ensure all tests and Phase 2 interop suite pass
  - Ensure all tests pass, ask the user if questions arise.

### Phase 3: Cluster

- [x] 20. Implement Cluster foundations in `aeron-cluster`
  - [x] 20.1 Implement `RecordingLog`
    - Entry layout (recording id, leadership term id, term base log position, log position, timestamp, service id, type, archive endpoint) compatible with upstream
    - _Requirements: 24.3_

  - [x]* 20.2 Write property test for Recording_Log round-trip
    - **Property 22: Recording log entry round-trip**
    - **Validates: Requirements 24.6**

  - [x] 20.3 Implement cluster member configuration and consensus messaging
    - Cluster member parsing, consensus publisher/adapter for CanvassPosition, RequestVote, Vote, NewLeadershipTerm, AppendPosition, CommitPosition, CatchupPosition, StopCatchup using SBE codecs
    - _Requirements: 22.2_

- [x] 21. Implement Election
  - [x] 21.1 Implement the Election state machine
    - All upstream states from INIT to CLOSED; leader heartbeat timeout triggers election; quorum vote transitions candidate to leader; monotonic leadership term id
    - _Requirements: 22.1, 22.3, 22.4, 22.6_

  - [x] 21.2 Implement the deterministic cluster simulation harness
    - Seeded scheduler driving N in-memory Consensus_Module instances with randomized delivery, reordering and partitions, using an in-memory transport and archive abstraction
    - _Requirements: 22.5, 28.3_

  - [x]* 21.3 Write property test for single leader per term
    - **Property 17: At most one leader per leadership term**
    - **Validates: Requirements 22.5**

  - [x]* 21.4 Write property test for monotonic leadership term id
    - **Property 18: Leadership term id is monotonic**
    - **Validates: Requirements 22.6**

- [x] 22. Implement log replication and commit
  - [x] 22.1 Implement leader log append and quorum commit
    - Sequence Ingress as SessionMessageHeader with leader timestamp, record log via local Archive, follower AppendPosition, leader quorum commit and CommitPosition broadcast
    - _Requirements: 23.1, 23.2, 23.3, 23.4, 23.5_

  - [x]* 22.2 Write property test for commit position monotonicity
    - **Property 19: Commit position is non-decreasing**
    - **Validates: Requirements 23.5**

  - [x] 22.3 Implement follower catchup
    - Catch up lagging followers via archive replication from the leader, then merge into the live log
    - _Requirements: 23.6_

  - [x]* 22.4 Write property test for log consistency
    - **Property 20: Cluster log consistency up to commit position**
    - **Validates: Requirements 23.7**

- [x] 23. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 24. Implement Clustered Service Container, snapshots and sessions
  - [x] 24.1 Implement `ClusteredService` trait and `ClusteredServiceContainer`
    - Callbacks (start, session open/close, session message, timer, take snapshot, role change, terminate, new leadership term); timer scheduling/cancel, session offer, cluster time and log position; deliver only up to Commit_Position; discard egress when not leader with success result; multiple services by service id
    - _Requirements: 25.1, 25.2, 25.3, 25.4, 25.5_

  - [x] 24.2 Implement snapshots and recovery
    - SNAPSHOT via cluster control toggle counter, Consensus_Module state snapshot and service snapshots at the same position, store as Archive recordings with Recording_Log entries, load latest valid snapshot and replay the log on startup
    - _Requirements: 24.1, 24.2, 24.4_

  - [x]* 24.3 Write property test for snapshot + replay
    - **Property 21: Snapshot + replay equals full replay**
    - **Validates: Requirements 24.5**

  - [x] 24.4 Implement cluster session management
    - Session connect/close, keepalive tracking, session timeout closing with reason TIMEOUT and notifying services, authenticator integration
    - _Requirements: 26.5, 26.6_

- [x] 25. Implement `AeronCluster` client in `aeron-cluster-client`
  - [x] 25.1 Implement `AeronCluster`
    - SessionConnectRequest to Ingress endpoints, wait for SessionEvent OK within message timeout; `offer`/`try_claim` with SessionMessageHeader; leader switch on NewLeaderEvent; periodic SessionKeepAlive; authentication error with cluster message
    - _Requirements: 26.1, 26.2, 26.3, 26.4, 26.6_

  - [x]* 25.2 Write unit tests for `AeronCluster`
    - Connect timeout, authentication rejection, leader switch handling
    - _Requirements: 26.1, 26.3, 26.6_

- [ ] 26. Implement Phase 3 interop suite
  - [ ] 26.1 Implement Phase 3 interop and fault tolerance scenarios
    - 3-node cluster leader stop with new leader within 3 election timeouts; 10,000 echo pairs for Rust client with Java cluster and Java client with Rust cluster; node stop/restart/partition tests
    - _Requirements: 22.7, 26.7, 28.3_

  - [x] 26.2 Add Phase 3 interop job to CI
    - _Requirements: 28.4, 28.5_

  - [x] 26.3 Implement networked Rust cluster node
    - `LogBackend` over Aeron and the local Archive (log publication and recording, follower log subscription, replay, archive replication and catch-up), on-disk Recording_Log and node state file, snapshot recordings, ingress/egress over Aeron, hosted Clustered_Services, and a node launcher for the Interop_Test_Suite
    - Prerequisite for the Rust-cluster scenarios of 26.1 (Java client with Rust cluster, Rust 3-node leader stop, Rust node stop/restart/partition); added after 26.1/26.2 because tasks are not renumbered
    - _Requirements: 22.2, 22.7, 23.1, 23.2, 23.6, 24.2, 24.4, 26.7, 28.3_

- [ ] 27. Final checkpoint - Phase 3 gate: ensure all tests and all interop suites pass
  - Ensure all tests pass, ask the user if questions arise.

## Notes

- Tasks marked with `*` are optional and can be skipped for a faster MVP, but property tests are strongly recommended for layout-critical code since interop depends on exact byte parity
- Each task references specific requirements for traceability; property tests reference design Properties 1-22
- Checkpoints 11, 19 and 27 are the phase gates required by Req 1.5; do not start the next phase until the gate passes
- Properties 17-21 run on the deterministic simulation harness (task 21.2), not on real networking
- Req 28.1 is satisfied by the property test sub-tasks; Req 1.6 is enforced by the clippy lint configured in task 1

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1", "2.13", "3.1", "3.6", "3.9"] },
    { "id": 2, "tasks": ["2.2", "2.3", "2.4", "2.10", "2.12", "3.2", "3.3", "3.4", "3.5", "3.7", "3.8", "3.10"] },
    { "id": 3, "tasks": ["2.5", "2.6", "2.7", "2.8", "2.11", "3.11"] },
    { "id": 4, "tasks": ["2.9"] },
    { "id": 5, "tasks": ["4"] },
    { "id": 6, "tasks": ["5.1", "6.1"] },
    { "id": 7, "tasks": ["5.2", "6.2"] },
    { "id": 8, "tasks": ["5.3", "5.4", "5.5", "6.3"] },
    { "id": 9, "tasks": ["6.4", "7.1"] },
    { "id": 10, "tasks": ["6.5", "7.2", "7.3"] },
    { "id": 11, "tasks": ["7.4", "7.5"] },
    { "id": 12, "tasks": ["8"] },
    { "id": 13, "tasks": ["9.1"] },
    { "id": 14, "tasks": ["9.2", "9.5"] },
    { "id": 15, "tasks": ["9.3", "9.6", "9.7"] },
    { "id": 16, "tasks": ["9.4", "9.8", "9.9"] },
    { "id": 17, "tasks": ["9.10"] },
    { "id": 18, "tasks": ["9.11", "10.1"] },
    { "id": 19, "tasks": ["10.2", "10.3"] },
    { "id": 20, "tasks": ["10.4"] },
    { "id": 21, "tasks": ["11"] },
    { "id": 22, "tasks": ["12.1"] },
    { "id": 23, "tasks": ["12.2", "12.3", "13.1"] },
    { "id": 24, "tasks": ["13.2", "13.3", "14.1"] },
    { "id": 25, "tasks": ["14.2"] },
    { "id": 26, "tasks": ["14.3"] },
    { "id": 27, "tasks": ["14.4"] },
    { "id": 28, "tasks": ["14.5", "14.6", "15.1"] },
    { "id": 29, "tasks": ["15.2"] },
    { "id": 30, "tasks": ["16"] },
    { "id": 31, "tasks": ["17.1"] },
    { "id": 32, "tasks": ["17.2", "18.1"] },
    { "id": 33, "tasks": ["18.2"] },
    { "id": 34, "tasks": ["19"] },
    { "id": 35, "tasks": ["20.1", "20.3"] },
    { "id": 36, "tasks": ["20.2", "21.1"] },
    { "id": 37, "tasks": ["21.2"] },
    { "id": 38, "tasks": ["21.3", "21.4", "22.1"] },
    { "id": 39, "tasks": ["22.2", "22.3"] },
    { "id": 40, "tasks": ["22.4"] },
    { "id": 41, "tasks": ["23"] },
    { "id": 42, "tasks": ["24.1"] },
    { "id": 43, "tasks": ["24.2"] },
    { "id": 44, "tasks": ["24.3", "24.4"] },
    { "id": 45, "tasks": ["25.1"] },
    { "id": 46, "tasks": ["25.2", "26.1"] },
    { "id": 47, "tasks": ["26.2"] },
    { "id": 48, "tasks": ["27"] }
  ]
}
```
