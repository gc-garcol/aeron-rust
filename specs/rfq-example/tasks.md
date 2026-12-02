# Implementation Plan: RFQ Example

## Overview

This plan builds the RFQ example as a standalone Cargo project at `examples/rfq/` that consumes the port's crates
from the `v0.1.0` GitHub release. It goes bottom-up: project and gate wiring, the wire codec (locked down against the
vendored upstream schema), the pure RFQ engine, the clustered service with snapshots, the two binaries, and finally
end-to-end tests on a real 3-member cluster. Every implementation sub-task is followed by (or includes) its tests;
the important tests are not optional.

Property tests use `proptest` with at least 100 cases and carry the tag comment
`// Feature: rfq-example, Property {N}: {property_text}`.

## Definition of Done (applies to every task)

A task (or sub-task) is done only when all of the following hold on the exact tree being committed:

1. `scripts/gate.sh` passes, including its RFQ example steps (`cargo fmt --check`, `cargo clippy --all-targets -- -D
   warnings`, `cargo build`, `cargo test` with `--manifest-path examples/rfq/Cargo.toml`).
2. The task's own tests exist and pass (new tests for new behaviour; for a bug fix, a test that failed before).
3. No debug output, `todo!()`, `#[ignore]` without a stated reason, or commented-out code is left behind.

If any step fails, fix the cause and rerun the whole gate until it passes; only then tick the checkbox and commit the
code, tests, tick and README progress together (`rfq-example <id>: <title>`, Req/Property ids in the body) and push to
`origin main`. A CI failure found after the push is fixed in a follow-up commit before the next task starts.

## Tasks

- [x] 1. Set up the example project, release dependencies and gate
  - Create `examples/rfq/` with `Cargo.toml` (package `rfq-example`, edition 2021, empty `[workspace]`, git
    dependencies on `https://github.com/gc-garcol/aeron-rust` tag `v0.1.0` for `aeron-client`, `aeron-driver`,
    `aeron-cluster`, `aeron-cluster-client`, `aeron-sbe`; dev-deps `proptest = "=1.5.0"`, `roxmltree = "=0.21.2"`;
    `[lints.rust] unsafe_code = "forbid"`), committed `Cargo.lock`, `src/lib.rs` with empty modules
  - Vendor upstream `protocol-codecs.xml` into `examples/rfq/schema/` with its source and licence noted
  - Add `exclude = ["examples/rfq"]` to the root workspace
  - Add the four example steps to `scripts/gate.sh` and to the CI `check` job
  - Smoke test: a test that names `aeron_cluster::ClusteredService`, `aeron_cluster_client::AeronCluster` and
    `aeron_cluster::node::ClusterNodeConfig` from the release, proving the git dependencies resolve
  - _Requirements: 1.1, 1.2, 1.3, 1.5, 1.6, 1.7_

- [x] 2. Implement the RFQ protocol codec
  - [x] 2.1 Implement header, errors, fixed strings and enums
    - `MessageHeader`, `CodecError`, `FixedStr<N>` (`Cusip`, `Correlation`), all 9 enums with upstream values and
      strict `TryFrom<i32>`; little-endian read/write helpers with bounds checks
    - Unit tests: header encode/decode, every enum value both ways, unknown enum value, NUL padding and NUL-terminated
      decode, `TooLong`/`NonAscii` errors
    - **Property 4: Fixed string validation**
    - _Requirements: 2.2, 2.3, 2.4, 2.5_
  - [x] 2.2 Implement all 28 messages and `Message` encode/decode
    - One struct per message with offset and `BLOCK_LENGTH` constants per the Data Models table; `InstrumentsList`
      group; `Message::{template_id, encode, to_bytes, decode}`; atomic encode (nothing written on error)
    - Unit tests: each `CodecError` path (short header, wrong schema, unknown template, block too short, truncated
      body, truncated group, bad group block length, bad enum, non-ASCII), longer block from a newer version skipped
    - _Requirements: 2.1, 2.2, 2.5, 2.6, 2.7, 2.8_
  - [x] 2.3 Write schema-derived layout tests
    - Parse `schema/protocol-codecs.xml` with roxmltree; assert template ids, block lengths, field offsets/sizes and
      enum values of the codec equal the schema's; hand-checked byte vectors for `CreateRfqCommand`,
      `InstrumentsList` (2 entries), `RfqQuotedEvent` and `CreateRfqConfirmEvent`
    - **Property 3: Byte layout matches the upstream schema**
    - _Requirements: 2.2, 2.3, 2.4, 2.6, 18.3_
  - [x] 2.4 Write codec round-trip and robustness property tests
    - Generators for all 28 messages (`tests/common/gen.rs`)
    - **Property 1: Codec round-trip**
    - **Property 2: Decoder robustness**
    - _Requirements: 2.7, 2.8, 2.9, 2.10, 18.1_

- [x] 3. Implement the RFQ domain engine
  - [x] 3.1 Implement users, instruments and the RFQ state machine
    - `VALID_USERS`/`is_valid_user`; `Instruments` (BTreeMap, add-replace, set_enabled, sorted iteration);
      `RfqState::{can_transition, is_live}`; `Rfq` with `transition`, `price_setter`, `is_involved`
    - Unit tests: user set; instrument add/replace/enable/unknown; exhaustive 7x7 `can_transition` table; terminal
      states absorbing; `transition` refuses illegal moves and leaves the RFQ unchanged
    - _Requirements: 4.1, 5.1, 5.2, 5.3, 13.1, 13.3_
  - [x] 3.2 Implement `Effect`, `Command` and the instrument handlers
    - `Command::from_message` (None for non-commands incl. `InstrumentRecord`, `DisconnectRfqUserCommand`);
      `RfqEngine::new`, add/set-flag/list handlers with Reply effects; list sorted by cusip
    - Unit tests for each handler and reply; **Property 20: Instrument registry**
    - _Requirements: 3.1, 5.1, 5.2, 5.3, 5.5, 5.6_
  - [x] 3.3 Implement create, quote and cancel
    - Validation orders of Req 6.1, 7.1, 11.1; id counter; success effects (Reply, Broadcast, Schedule/CancelTimer)
    - Unit tests: one per result code of `CreateRfqResult`, `QuoteRfqResult`, `CancelRfqResult` with setups that pass
      every earlier check; first RFQ id 1; failed create consumes no id; `RfqQuotedEvent` real user ids (D6); cancel
      unknown user (D7); cancel from QUOTED/COUNTERED allowed (D8)
    - _Requirements: 4.2, 6.1, 6.2, 6.3, 6.4, 6.5, 7.1, 7.2, 7.3, 11.1, 11.2, 11.3_
  - [x] 3.4 Implement counter, accept and reject
    - Validation orders of Req 8.1, 9.1, 10.1 with the price-setter rule; reject ignores `price`
    - Unit tests: one per result code of `CounterRfqResult`, `AcceptRfqResult`, `RejectRfqResult`; multi-round
      negotiation; regression tests for D3 (alternating counters), D4 (own-price reject refused), D5 (own counter
      cannot be accepted)
    - _Requirements: 7.4, 8.1, 8.2, 8.3, 9.1, 9.2, 9.3, 10.1, 10.2, 10.3, 10.4_
  - [x] 3.5 Implement expiry and the disable-instrument cascade
    - `on_timer` per Req 12.1-12.3; CancelTimer on ACCEPTED/REJECTED/CANCELED; disable cancels live RFQs (D2)
    - Unit tests: expiry from CREATED/QUOTED/COUNTERED, timer on terminal RFQ, unknown timer id, cancel-timer on each
      terminal path, disable cascade order, re-disable and enable cancel nothing
    - _Requirements: 5.4, 12.1, 12.2, 12.3, 12.4, 12.5_
  - [x] 3.6 Write engine property tests with an independent oracle
    - `tests/common/oracle.rs` (expected result code from a read-only pre-state) and `arb_log`/`arb_input`
    - **Property 5: Validation order and failure atomicity**
    - **Property 6: Transition table**
    - **Property 7: RFQ immutability**
    - **Property 8: RFQ ids are unique and sequential**
    - **Property 9: Success effects**
    - **Property 10: Only the counterparty of the current price may act**
    - **Property 11: Expiry by timer**
    - **Property 12: Disabling an instrument cancels its live RFQs**
    - _Requirements: 4.2, 6.1-6.5, 7.1-7.4, 8.1-8.3, 9.1-9.3, 10.1-10.4, 11.1-11.3, 12.1-12.5, 13.1-13.4, 18.1, 18.2_

- [x] 4. Checkpoint - Ensure all tests pass
  - Run the full gate; review that every result code of every command has a unit test (Req 18.2).

- [x] 5. Implement the clustered service and snapshots
  - [x] 5.1 Implement `RfqService` and its effect application
    - `ClusteredService` impl per the design; decode → `Command` → engine → apply; Reply only to sender, Broadcast to
      all sessions ascending; diagnostics; no role branching
    - `tests/common/fake_cluster.rs` (`FakeCluster: Cluster` recording offers and timer requests)
    - Unit tests: reply vs broadcast with 3 sessions, `None` session, garbage payload, session open/close
    - **Property 16: Routing**
    - **Property 17: Unsupported input is inert**
    - **Property 18: Session lifecycle does not touch RFQs**
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 14.4_
  - [x] 5.2 Implement snapshot encode/decode and service restore
    - `snapshot::{encode, decode, SnapshotError}` per the Data Models layout; `on_take_snapshot`; `on_start` restores
      or panics with `rfq snapshot invalid: ...`
    - Unit tests: empty engine, engine with every RFQ state, each `SnapshotError` path
    - **Property 14: Snapshot round-trip and continuation equivalence**
    - **Property 15: Malformed snapshots are rejected**
    - _Requirements: 6.5, 15.1, 15.2, 15.3, 15.4, 15.5_
  - [x] 5.3 Write determinism property tests
    - **Property 13: Determinism** (leader vs follower instances, two leaders, same log)
    - _Requirements: 14.1, 14.2, 14.3, 18.1_

- [x] 6. Checkpoint - Ensure all tests pass
  - Run the full gate; the service is complete and verified without a network.

- [x] 7. Implement the binaries
  - [x] 7.1 Implement the admin command parser and formatter
    - `admin::{parse_line, describe, CorrelationIds, USAGE}` per the design
    - Unit tests: every command incl. defaults (`enabled`, expire 30 s), each malformed form (unknown command,
      missing/non-numeric args, cusip > 9 chars, bad side), `describe` for every message type and failure result
    - **Property 19: Admin parsing**
    - _Requirements: 17.2, 17.3, 17.4, 17.5, 17.6_
  - [x] 7.2 Implement the `rfq_admin` binary
    - Args `--user`, `USER_ID`, `--endpoints`; embedded media driver; stdin reader thread + main loop polling egress,
      printing `describe` and leader changes; offer retry while back-pressured; module doc with run commands
    - Test: argument/user-id resolution helper unit tests
    - _Requirements: 1.8, 17.1, 17.3, 17.5, 17.7_
  - [x] 7.3 Implement the `rfq_node` binary
    - Member id argument validation, `CLUSTER_MEMBERS` on non-colliding ports, base dir `target/rfq-example`,
      `fresh = false`, periodic status, `snapshot` stdin command; module doc with run commands
    - Test: member-spec and argument helpers unit tests (ports distinct from `cluster_node`'s, bad ids rejected)
    - _Requirements: 1.8, 16.1, 16.2, 16.3, 16.4_

- [ ] 8. Write end-to-end tests on a real cluster
  - [x] 8.1 Build the e2e harness and the happy-path test
    - `tests/e2e_cluster.rs` harness: free ports, 3 `ClusterNode`s with `RfqService`, embedded driver, clients for
      users 500 and 501, egress collector, status dump on failure, temp-dir cleanup
    - `happy_path`: add instrument, list, create, quote, counter, accept; Confirms only to the sender, both clients
      get every Broadcast in the same order
    - _Requirements: 3.3, 3.4, 18.4, 18.6_
  - [ ] 8.2 Write the expiry e2e test
    - `expiry_via_cluster_timer`: RFQ expires through a real cluster timer; later quote gets `INVALID_TRANSITION`
    - _Requirements: 12.1, 18.5_
  - [ ] 8.3 Write the snapshot and full-restart e2e test
    - `snapshot_and_full_restart`: snapshot via control toggle, stop all nodes, relaunch non-fresh; state, id counter
      and a pending expiry timer survive
    - _Requirements: 6.5, 15.2, 15.4, 16.2_
  - [ ] 8.4 Write the leader failover e2e test
    - `leader_failover_keeps_state`: stop the leader mid-negotiation; negotiation completes on the new leader
    - _Requirements: 14.3, 17.7_

- [ ] 9. Final checkpoint - Ensure all tests pass
  - Run the full gate and confirm CI is green on `main`; every Req 1-18 criterion is traced to a test or the gate.
