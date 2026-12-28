# Requirements Document

## Introduction

This document describes the requirements for a Rust port of the Aeron "Step-by-step RFQ server" tutorial
(https://aeron.io/docs/step-by-step-rfq-server/, reference code `aeron-io/aeron-cookbook-code/rfq`). The example is a
Request-For-Quote (RFQ) trading workflow running as a Clustered_Service on this repository's `aeron-cluster` crate,
with a command-line Admin_Client built on `aeron-cluster-client`. It shows how to build a real replicated state
machine on the port: message routing, static data, a per-RFQ state machine, cluster timers, replies vs broadcasts,
and (beyond the upstream sample) snapshot and recovery.

The behavioural reference is the upstream sample's cluster code (`Rfqs.java`, `Instruments.java`, the `states`
package and `protocol-codecs.xml`), read together with the tutorial pages. Where the tutorial text and the code differ,
or the code has an evident defect, this document states the chosen behaviour explicitly; such points are listed under
"Deviations from upstream" at the end.

The example is a downstream consumer of the port: it depends on the crates of the latest GitHub release
(`v0.1.0`) by git tag, the way the README tells users to, and lives in this repository as a standalone Cargo project.

The example's wire format is the upstream RFQ SBE schema (`protocol-codecs.xml`, schema id 101, version 1), so an
upstream client encoding that schema could talk to the Rust cluster.

## Glossary

- **Workspace**: The root Cargo workspace of this repository.
- **Release_Tag**: The latest published release of this repository on GitHub
  (https://github.com/gc-garcol/aeron-rust/releases), currently `v0.1.0`.
- **Release_Crates**: The port's crates (`aeron-client`, `aeron-driver`, `aeron-cluster`, `aeron-cluster-client`,
  ...) as published at the Release_Tag.
- **RFQ_Example**: The standalone Cargo project added by this spec: the RFQ protocol codecs, the RFQ domain, the RFQ
  Clustered_Service, the cluster node binary and the Admin_Client binary.
- **RFQ_Protocol**: The message set defined by the upstream RFQ SBE schema (schema id 101, version 1).
- **RFQ_Codec**: The Rust encoder/decoder for the RFQ_Protocol.
- **Message_Header**: The 8-byte SBE header (`blockLength`, `templateId`, `schemaId`, `version`, each `uint16`
  little-endian) preceding every RFQ_Protocol message.
- **Command**: An inbound RFQ_Protocol message sent by a client via Ingress (e.g. `CreateRfqCommand`).
- **Confirm**: An outbound RFQ_Protocol message sent only to the Cluster_Session that sent the Command
  (e.g. `CreateRfqConfirmEvent`, `AddInstrumentResult`, `InstrumentsList`).
- **Broadcast**: An outbound RFQ_Protocol message sent to every open Cluster_Session (e.g. `RfqCreatedEvent`).
- **Correlation**: The 36-character ASCII `uuidString` a client puts in a Command and the cluster echoes in the
  matching Confirm.
- **CUSIP**: A 9-character ASCII instrument identifier (`cusip` type).
- **Instrument**: Static data record: CUSIP, `enabled` flag, `minSize` (int32).
- **Instrument_Registry**: The in-cluster collection of Instruments keyed by CUSIP.
- **User**: A participant identified by an int32 user id. Valid users are hard-coded: 500, 501, 502.
- **User_Registry**: The in-cluster set of valid user ids.
- **RFQ**: One request for quote: rfq id, Correlation of its creation, `expireTimeMs`, quantity, requester side,
  CUSIP, requester user id, responder user id, current price, last counter user id, RFQ_State.
- **RFQ_Book**: The in-cluster collection of all RFQs plus the rfq id counter.
- **RFQ_State**: One of CREATED, QUOTED, COUNTERED, ACCEPTED, REJECTED, CANCELED, EXPIRED.
- **Terminal_State**: ACCEPTED, REJECTED, CANCELED or EXPIRED.
- **Live_RFQ**: An RFQ whose RFQ_State is CREATED, QUOTED or COUNTERED.
- **Requester**: The User who created the RFQ.
- **Responder**: The first User (other than the Requester) whose quote on the RFQ succeeded.
- **Price_Setter**: The User whose price is the RFQ's current price: the Responder after a quote, the countering
  User after a counter.
- **RFQ_Service**: The Clustered_Service implementing the RFQ logic (port of `AppClusteredService`).
- **Cluster_Time**: `Cluster::time()` of the log entry being processed, in milliseconds.
- **Expiry_Timer**: A cluster timer scheduled for an RFQ with deadline `expireTimeMs`.
- **RFQ_Node**: The example binary that runs one member of a local 3-member cluster hosting the RFQ_Service.
- **Admin_Client**: The example binary providing an interactive command-line REPL that sends Commands and prints
  Confirms and Broadcasts (port of the upstream `admin` module).
- **Clustered_Service**, **Cluster_Client**, **Cluster_Session**, **Ingress**, **Egress**, **Snapshot**: As defined in
  `specs/aeron-rust-port/requirements.md`.

## Requirements

### Requirement 1: Example Packaging and Build

**User Story:** As a developer learning the port, I want the RFQ example to use the published release the way a real
user would and to be checked by the standard gate, so that it shows real downstream usage and stays working.

#### Acceptance Criteria

1. THE RFQ_Example SHALL be a standalone Cargo project inside the repository, excluded from the root Workspace, that
   builds in two modes from the same source: by default (`examples/rfq/Cargo.toml`) on path dependencies to the crates
   of the same checkout, and (`examples/rfq/release/Cargo.toml`) exactly as a downstream user would, on git
   dependencies on `https://github.com/gc-garcol/aeron-rust` pinned to the Release_Tag.
2. THE RFQ_Example SHALL depend only on the Release_Crates it needs, the Rust standard library and external crates
   at the exact versions already pinned in the root `Cargo.toml` (e.g. `proptest`), and SHALL commit its own
   `Cargo.lock`.
3. THE RFQ_Example SHALL NOT require any change to the Release_Crates; any capability missing from the Release_Tag
   (e.g. codec generation for the RFQ schema) SHALL be implemented inside the RFQ_Example.
4. THE RFQ_Example SHALL keep the RFQ domain logic (Instrument_Registry, User_Registry, RFQ_Book, RFQ_State) free of
   any dependency on networking, the media driver or the Cluster trait, so that it is testable in isolation.
5. WHEN `scripts/gate.sh` runs, THE gate SHALL also run `cargo fmt --check`, `cargo clippy --all-targets -- -D
   warnings`, `cargo build` and `cargo test` for the RFQ_Example, and its end-to-end tests on the Release_Crates, and
   fail if any of them fails.
6. THE RFQ_Example SHALL contain no `unsafe` code; IF `unsafe` is nevertheless required, THEN THE RFQ_Example SHALL
   document each block with a `// SAFETY:` comment.
7. THE RFQ_Example SHALL use no async runtime and SHALL build on the Rust stable toolchain pinned in the repository
   (`rust-toolchain.toml`, `1.100.1`).
8. THE RFQ_Example SHALL include a module-level doc comment with the commands to start a 3-member cluster and the
   Admin_Client, in the style of the existing `cluster_node` and `cluster_client` examples.

### Requirement 2: RFQ Protocol Encoding

**User Story:** As an integrator, I want the Rust RFQ messages to be byte-identical to the upstream RFQ SBE schema, so
that upstream-encoded clients and the Rust cluster understand each other.

#### Acceptance Criteria

1. THE RFQ_Codec SHALL encode and decode every message of the upstream schema: `InstrumentRecord` (100),
   `AddInstrument` (101), `SetInstrumentEnabledFlag` (102), `AcceptRfqCommand` (103), `CancelRfqCommand` (104),
   `CounterRfqCommand` (105), `CreateRfqCommand` (106), `DisconnectRfqUserCommand` (107), `QuoteRfqCommand` (108),
   `RejectRfqCommand` (109), `RfqAcceptedEvent` (110), `RfqCanceledEvent` (111), `RfqCreatedEvent` (112),
   `RfqExpiredEvent` (114), `RfqQuotedEvent` (115), `RfqRejectedEvent` (116), `ListInstrumentsCommand` (117),
   `ListInstrumentsResult` (118), `InstrumentsList` (119), `AddInstrumentResult` (120),
   `SetInstrumentEnabledFlagResult` (121), `CreateRfqConfirmEvent` (122), `CancelRfqConfirmEvent` (123),
   `QuoteRfqConfirmEvent` (124), `CounterRfqConfirmEvent` (125), `RfqCounteredEvent` (126),
   `AcceptRfqConfirmEvent` (127), `RejectRfqConfirmEvent` (128).
2. THE RFQ_Codec SHALL write a Message_Header with schema id 101, version 1, the message's template id and its
   root block length, followed by the fields at the offsets implied by the schema's field order (no padding), in
   little-endian byte order.
3. THE RFQ_Codec SHALL encode the enums `BooleanType`, `RequestResult`, `Side`, `CreateRfqResult`, `CancelRfqResult`,
   `QuoteRfqResult`, `CounterRfqResult`, `AcceptRfqResult` and `RejectRfqResult` as int32 with the numeric values of
   the upstream schema.
4. THE RFQ_Codec SHALL encode the fixed-length character types `cusip` (9 bytes) and `uuidString` (36 bytes) as
   US-ASCII, padding values shorter than the field with NUL (0x00) bytes, and SHALL decode them by stopping at the
   first NUL byte.
5. IF a value to encode into a fixed-length character field is longer than the field or contains a non-ASCII
   character, THEN THE RFQ_Codec SHALL return an encoding error and write nothing.
6. THE RFQ_Codec SHALL encode the `InstrumentsList.values` repeating group with a `groupSizeEncoding` header
   (`blockLength` uint16, `numInGroup` uint16) followed by the entries.
7. IF a buffer is shorter than the Message_Header, or shorter than the header plus the block length it declares,
   THEN THE RFQ_Codec SHALL return a decoding error without panicking.
8. IF a buffer carries a schema id other than 101 or a template id not in the schema, THEN THE RFQ_Codec SHALL
   return a distinct decoding error identifying the schema id or template id.
9. FOR ALL valid messages m, decoding the encoding of m SHALL return m (round-trip).
10. FOR ALL byte sequences b, decoding b SHALL return either a message or an error and SHALL NOT panic.

### Requirement 3: Message Routing in the Cluster

**User Story:** As a developer, I want each inbound Command routed to exactly one handler, so that the service logic
stays simple and predictable (tutorial "Routing in the Cluster").

#### Acceptance Criteria

1. WHEN the RFQ_Service receives a session message, THE RFQ_Service SHALL decode its Message_Header and dispatch it
   to the single handler for its template id: `AddInstrument`, `SetInstrumentEnabledFlag`, `ListInstrumentsCommand`,
   `CreateRfqCommand`, `CancelRfqCommand`, `QuoteRfqCommand`, `CounterRfqCommand`, `AcceptRfqCommand` or
   `RejectRfqCommand`.
2. IF a session message fails to decode, or is an RFQ_Protocol message that is not a supported Command (including
   `DisconnectRfqUserCommand` and every event or confirm type), THEN THE RFQ_Service SHALL record a diagnostic,
   leave all state unchanged and send no Egress.
3. WHEN a handler produces a Confirm, THE RFQ_Service SHALL send it only to the Cluster_Session that sent the Command.
4. WHEN a handler produces a Broadcast, THE RFQ_Service SHALL send it to every Cluster_Session open at that log
   position, in ascending cluster session id order.
5. WHEN a handler produces both a Confirm and a Broadcast, THE RFQ_Service SHALL send the Confirm before the
   Broadcast.
6. IF a session message arrives without a Cluster_Session, THEN THE RFQ_Service SHALL apply its state change and
   skip the Confirm, while still sending any Broadcast.
7. THE RFQ_Service SHALL rely on the cluster's follower behaviour (no Egress on followers) and SHALL NOT branch its
   state changes on the member's role.

### Requirement 4: Users (Static Data)

**User Story:** As the tutorial author, I want a fixed set of users known to the cluster, so that the sample can
validate participants without a user-management system.

#### Acceptance Criteria

1. THE User_Registry SHALL treat exactly the user ids 500, 501 and 502 as valid.
2. WHEN an RFQ Command carries a user id not in the User_Registry, THE RFQ_Service SHALL reply with the
   `UNKNOWN_USER` result of that Command's result enum, as the first check of its validation order (Req 6-11).

### Requirement 5: Instruments (Static Data)

**User Story:** As an operator, I want to add, enable, disable and list instruments, so that RFQs can only be created
for known, tradable instruments.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `AddInstrument`, THE Instrument_Registry SHALL store an Instrument with the given
   CUSIP, `enabled` (true only if the value is `BooleanType.TRUE`) and `minSize`, replacing any existing Instrument
   with that CUSIP, and THE RFQ_Service SHALL reply `AddInstrumentResult` with the Command's Correlation and
   `RequestResult.SUCCESS`.
2. WHEN the RFQ_Service receives `SetInstrumentEnabledFlag` for a known CUSIP, THE Instrument_Registry SHALL set the
   Instrument's `enabled` flag, and THE RFQ_Service SHALL reply `SetInstrumentEnabledFlagResult` with
   `RequestResult.SUCCESS`.
3. IF `SetInstrumentEnabledFlag` names an unknown CUSIP, THEN THE RFQ_Service SHALL leave the Instrument_Registry
   unchanged and reply `SetInstrumentEnabledFlagResult` with `RequestResult.ERROR`.
4. WHEN `SetInstrumentEnabledFlag` disables an Instrument, THE RFQ_Service SHALL move every Live_RFQ on that CUSIP to
   CANCELED and broadcast one `RfqCanceledEvent` per canceled RFQ, in ascending rfq id order, after the
   `SetInstrumentEnabledFlagResult` reply.
5. WHEN the RFQ_Service receives `ListInstrumentsCommand`, THE RFQ_Service SHALL reply `InstrumentsList` with the
   Command's Correlation and one group entry per Instrument, ordered by ascending CUSIP.
6. THE RFQ_Service SHALL accept the `InstrumentRecord` message only inside its own Snapshot data, not as an Ingress
   Command.

### Requirement 6: Create RFQ

**User Story:** As a Requester, I want to create an RFQ for an instrument and quantity, so that responders can quote
on it.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `CreateRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `CreateRfqConfirmEvent` with the first failing result and rfq id -1: requester user id not in User_Registry →
   `UNKNOWN_USER`; CUSIP not in Instrument_Registry → `UNKNOWN_CUSIP`; `expireTimeMs` ≤ Cluster_Time →
   `RFQ_EXPIRES_IN_PAST`; Instrument disabled → `INSTRUMENT_NOT_ENABLED`; quantity < Instrument `minSize` →
   `INSTRUMENT_MIN_SIZE_NOT_MET`.
2. IF validation fails, THEN THE RFQ_Book SHALL remain unchanged and no Broadcast or Expiry_Timer SHALL be produced.
3. WHEN validation passes, THE RFQ_Book SHALL create an RFQ in state CREATED with rfq id equal to the previous rfq id
   counter plus one (the first RFQ has id 1), no Responder, no price and no last counter user.
4. WHEN an RFQ is created, THE RFQ_Service SHALL, in this order, reply `CreateRfqConfirmEvent` with the new rfq id and
   `SUCCESS`, broadcast `RfqCreatedEvent` (CUSIP, `expireTimeMs`, quantity, requester side, rfq id) and schedule an
   Expiry_Timer for the RFQ with deadline `expireTimeMs`.
5. THE RFQ_Book SHALL never reuse an rfq id, including after a failed creation or a restore from Snapshot.

### Requirement 7: Quote RFQ

**User Story:** As a Responder, I want to quote a price on an open RFQ, so that I gain exclusive rights to negotiate
it.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `QuoteRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `QuoteRfqConfirmEvent` with the first failing result and rfq id -1: responder user id not in User_Registry →
   `UNKNOWN_USER`; rfq id unknown → `UNKNOWN_RFQ`; RFQ already has a Responder → `ANOTHER_USER_RESPONDED`;
   responder user id equals the Requester → `CANNOT_QUOTE_OWN_RFQ`; RFQ_State is not CREATED →
   `INVALID_TRANSITION`.
2. WHEN validation passes, THE RFQ_Book SHALL set the RFQ's Responder to the quoting user, its price to the quoted
   price and its RFQ_State to QUOTED.
3. WHEN a quote succeeds, THE RFQ_Service SHALL reply `QuoteRfqConfirmEvent` with the rfq id and `SUCCESS`, then
   broadcast `RfqQuotedEvent` with the Command's Correlation, rfq id, price, Requester user id and Responder user id.
4. WHILE an RFQ has a Responder, THE RFQ_Book SHALL accept counter, accept and reject Commands on it only from the
   Requester or that Responder.

### Requirement 8: Counter RFQ

**User Story:** As a Requester or Responder, I want to propose a new price, so that we can negotiate.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `CounterRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `CounterRfqConfirmEvent` with the first failing result and rfq id -1: counter user id not in User_Registry →
   `UNKNOWN_USER`; rfq id unknown → `UNKNOWN_RFQ`; RFQ_State is not QUOTED or COUNTERED → `INVALID_TRANSITION`;
   counter user is neither Requester nor Responder → `CANNOT_COUNTER_RFQ_NOT_INVOLVED_WITH`; counter user is the
   Price_Setter → `CANNOT_COUNTER_OWN_PRICE`.
2. WHEN validation passes, THE RFQ_Book SHALL set the RFQ's price to the countered price, its last counter user to
   the countering user and its RFQ_State to COUNTERED.
3. WHEN a counter succeeds, THE RFQ_Service SHALL reply `CounterRfqConfirmEvent` with the rfq id and `SUCCESS`, then
   broadcast `RfqCounteredEvent` with the rfq id and new price.

### Requirement 9: Accept RFQ

**User Story:** As a Requester or Responder, I want to accept the other party's price, so that the trade is agreed.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `AcceptRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `AcceptRfqConfirmEvent` with the first failing result and rfq id -1: accept user id not in User_Registry →
   `UNKNOWN_USER`; rfq id unknown → `UNKNOWN_RFQ`; RFQ_State is not QUOTED or COUNTERED → `INVALID_TRANSITION`;
   accept user is neither Requester nor Responder → `CANNOT_ACCEPT_RFQ_NOT_INVOLVED_WITH`; accept user is the
   Price_Setter → `CANNOT_ACCEPT_OWN_PRICE`.
2. WHEN validation passes, THE RFQ_Book SHALL set the RFQ_State to ACCEPTED and record the accepting user.
3. WHEN an accept succeeds, THE RFQ_Service SHALL reply `AcceptRfqConfirmEvent` with the rfq id and `SUCCESS`, then
   broadcast `RfqAcceptedEvent` with the rfq id, accepting user id, Requester user id, Responder user id and price.

### Requirement 10: Reject RFQ

**User Story:** As a Requester or Responder, I want to reject the other party's price, so that the negotiation ends
without a trade.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `RejectRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `RejectRfqConfirmEvent` with the first failing result and rfq id -1: reject user id (`responderUserId` field) not
   in User_Registry → `UNKNOWN_USER`; rfq id unknown → `UNKNOWN_RFQ`; RFQ_State is not QUOTED or COUNTERED →
   `INVALID_TRANSITION`; reject user is neither Requester nor Responder → `CANNOT_REJECT_RFQ_NOT_INVOLVED_WITH`;
   reject user is the Price_Setter → `CANNOT_REJECT_OWN_PRICE`.
2. THE RFQ_Service SHALL ignore the `price` field of `RejectRfqCommand`.
3. WHEN validation passes, THE RFQ_Book SHALL set the RFQ_State to REJECTED and record the rejecting user.
4. WHEN a reject succeeds, THE RFQ_Service SHALL reply `RejectRfqConfirmEvent` with the rfq id and `SUCCESS`, then
   broadcast `RfqRejectedEvent` with the RFQ's creation Correlation, rfq id, rejecting user id, Requester user id,
   Responder user id and price.

### Requirement 11: Cancel RFQ

**User Story:** As a Requester, I want to cancel my RFQ before it is agreed, so that I can withdraw the request.

#### Acceptance Criteria

1. WHEN the RFQ_Service receives `CancelRfqCommand`, THE RFQ_Service SHALL validate it in this order and reply
   `CancelRfqConfirmEvent` with the first failing result and rfq id -1: cancel user id not in User_Registry →
   `UNKNOWN_USER`; rfq id unknown → `UNKNOWN_RFQ`; RFQ is not a Live_RFQ → `INVALID_TRANSITION`; cancel user is not
   the Requester → `CANNOT_CANCEL_USER_NOT_REQUESTER`.
2. WHEN validation passes, THE RFQ_Book SHALL set the RFQ_State to CANCELED.
3. WHEN a cancel succeeds, THE RFQ_Service SHALL reply `CancelRfqConfirmEvent` with the rfq id and `SUCCESS`, then
   broadcast `RfqCanceledEvent` with the rfq id, Requester user id and Responder user id (the int32 null value
   `i32::MIN` when there is no Responder).

### Requirement 12: RFQ Expiry via Cluster Timers

**User Story:** As a market participant, I want RFQs to expire automatically, so that stale requests do not stay open
(the "System" actor in the tutorial).

#### Acceptance Criteria

1. WHEN an Expiry_Timer fires for an RFQ that is a Live_RFQ, THE RFQ_Book SHALL set the RFQ_State to EXPIRED and THE
   RFQ_Service SHALL broadcast `RfqExpiredEvent` with the rfq id, Requester user id and Responder user id.
2. WHEN an Expiry_Timer fires for an RFQ in a Terminal_State, THE RFQ_Service SHALL leave state unchanged and send no
   Egress.
3. IF a timer event arrives with a correlation id that does not identify an RFQ's Expiry_Timer, THEN THE RFQ_Service
   SHALL record a diagnostic and leave state unchanged.
4. WHEN an RFQ enters a Terminal_State other than EXPIRED, THE RFQ_Service SHALL cancel its Expiry_Timer.
5. THE RFQ_Service SHALL derive each Expiry_Timer's correlation id deterministically from the RFQ, so that every
   member and every restore from Snapshot maps a timer event to the same RFQ.

### Requirement 13: RFQ State Machine

**User Story:** As a developer, I want the RFQ lifecycle encoded as an explicit state machine, so that illegal
transitions are impossible by construction.

#### Acceptance Criteria

1. THE RFQ_State machine SHALL allow exactly these transitions: CREATED → QUOTED, CREATED → CANCELED,
   CREATED → EXPIRED; QUOTED → COUNTERED, QUOTED → ACCEPTED, QUOTED → REJECTED, QUOTED → CANCELED,
   QUOTED → EXPIRED; COUNTERED → COUNTERED, COUNTERED → ACCEPTED, COUNTERED → REJECTED, COUNTERED → CANCELED,
   COUNTERED → EXPIRED.
2. WHILE an RFQ is in a Terminal_State, THE RFQ_Book SHALL leave it unchanged for every Command and timer event,
   and the Confirm result SHALL be the first failing check in that Command's validation order (Req 7.1-11.1).
3. IF any operation would perform a transition not listed in Req 13.1, THEN THE RFQ_Book SHALL leave the RFQ
   unchanged.
4. THE RFQ's Requester, CUSIP, quantity, side, `expireTimeMs` and creation Correlation SHALL never change after
   creation, and its Responder SHALL never change once set.

### Requirement 14: Determinism

**User Story:** As a cluster operator, I want every member to reach identical state from the same log, so that
failover is transparent (tutorial "Design Decisions").

#### Acceptance Criteria

1. THE RFQ_Service SHALL derive all state changes only from the log entries it receives (Commands, timer events,
   session open/close, Cluster_Time) and SHALL NOT read wall-clock time, random numbers, environment variables or
   files while processing them.
2. THE RFQ_Service SHALL use only collections with a deterministic iteration order for state that affects Egress or
   Snapshot content.
3. FOR ALL sequences of log entries, two RFQ_Service instances processing the same sequence SHALL end in equal state
   and produce the same ordered list of Egress messages.
4. WHEN a Cluster_Session closes, THE RFQ_Service SHALL leave all RFQs unchanged.

### Requirement 15: Snapshot and Recovery

**User Story:** As an operator, I want the RFQ state to survive restarts through cluster snapshots, so that recovery
does not depend on replaying the whole log (an extension over the upstream sample, which leaves snapshots
unimplemented).

#### Acceptance Criteria

1. WHEN the cluster requests a Snapshot, THE RFQ_Service SHALL return bytes containing every Instrument (as
   `InstrumentRecord` messages), every RFQ with all fields of the RFQ glossary entry, and the rfq id counter.
2. WHEN the RFQ_Service starts with Snapshot bytes, THE RFQ_Service SHALL restore state equal to the state at the
   time the Snapshot was taken.
3. IF Snapshot bytes are truncated or malformed, THEN THE RFQ_Service SHALL fail its start with a descriptive error
   rather than run with partial state.
4. WHEN an Expiry_Timer that was scheduled before a Snapshot fires after a restore from that Snapshot, THE
   RFQ_Service SHALL expire the RFQ exactly as without the restore.
5. FOR ALL reachable RFQ_Service states s, restoring from the Snapshot of s SHALL yield a state equal to s
   (round-trip).

### Requirement 16: Running the Cluster

**User Story:** As a developer, I want to start a local RFQ cluster with one command per member, so that I can try
the tutorial on my machine.

#### Acceptance Criteria

1. THE RFQ_Node SHALL take the member id (0, 1 or 2) as its argument and run that member of a local 3-member cluster
   hosting the RFQ_Service, using ports and a base directory that do not collide with the existing `cluster_node`
   example.
2. THE RFQ_Node SHALL keep its log and Snapshots across restarts and print its role, leader and commit position
   periodically, as the existing `cluster_node` example does.
3. IF the member id argument is missing or not in 0..=2, THEN THE RFQ_Node SHALL print usage and exit with a
   non-zero status.
4. THE RFQ_Node SHALL provide a way to trigger a Snapshot on the leader (for example a documented command or
   signal) so that Req 15 can be exercised by hand.

### Requirement 17: Admin Client REPL

**User Story:** As a tutorial user, I want an interactive client to drive the RFQ workflow, so that I can play
Requester and Responder from two terminals (port of the upstream `admin` module).

#### Acceptance Criteria

1. THE Admin_Client SHALL connect to the RFQ cluster via `aeron-cluster-client` using the members' ingress
   endpoints, with an embedded media driver, as the existing `cluster_client` example does.
2. THE Admin_Client SHALL read commands line by line from standard input and support: `instrument-add <cusip>
   <min-size> [enabled]`, `instrument-enable <cusip>`, `instrument-disable <cusip>`, `instrument-list`,
   `rfq-create <cusip> <quantity> <buy|sell> [expire-seconds]`, `rfq-quote <rfq-id> <price>`,
   `rfq-counter <rfq-id> <price>`, `rfq-accept <rfq-id>`, `rfq-reject <rfq-id>`, `rfq-cancel <rfq-id>`, `help` and
   `exit`.
3. THE Admin_Client SHALL take the acting user id from a `--user <id>` argument or, if absent, the `USER_ID`
   environment variable, and SHALL put it in the user id field of each RFQ Command.
4. WHEN the Admin_Client sends a Command, THE Admin_Client SHALL generate a Correlation unique within the process
   (36 ASCII characters) and compute `expireTimeMs` for `rfq-create` as current epoch milliseconds plus the given
   seconds (default 30).
5. WHILE connected, THE Admin_Client SHALL keep polling Egress (also while waiting for input) and print every Confirm and Broadcast in a
   one-line human-readable form, including result names for failures.
6. IF a command line is malformed (unknown command, missing or non-numeric argument, CUSIP longer than 9 characters),
   THEN THE Admin_Client SHALL print an error and the usage of that command without sending anything.
7. WHEN the cluster elects a new leader, THE Admin_Client SHALL keep working by following the leader through
   `aeron-cluster-client`, and print the leader change.

### Requirement 18: Testing

**User Story:** As a maintainer, I want automated tests for the example, so that regressions in the example or the
underlying crates are caught by the gate.

#### Acceptance Criteria

1. THE RFQ_Example SHALL have property-based tests (`proptest`, at least 100 cases, tagged
   `// Feature: rfq-example, Property {N}: {property_text}`) for codec round-trip, decoder robustness, state-machine
   transitions, determinism and Snapshot round-trip.
2. THE RFQ_Example SHALL have unit tests for every validation result of every Command in Requirements 5-12.
3. THE RFQ_Example SHALL have byte-level tests asserting the Message_Header, block length and field offsets of each
   message against values derived from the upstream schema.
4. THE RFQ_Example SHALL have an end-to-end test that runs the RFQ_Service in a real (in-process) cluster and a
   Cluster_Client and completes the scripted flow: add instrument, create RFQ (user 500), quote (user 501), counter
   (user 500), accept (user 501), asserting the Confirms and Broadcasts each client receives.
5. THE RFQ_Example SHALL have a test showing that an RFQ whose `expireTimeMs` passes is expired through a cluster
   timer and broadcast as `RfqExpiredEvent`.
6. WHEN the RFQ_Example's `cargo test` runs, THE tests of Req 18.1-18.5 SHALL need no network access beyond localhost
   (other than fetching the Release_Crates at build time) and no Java.

## Deviations from upstream

The upstream sample is the behavioural reference; these points intentionally differ and are flagged for review.

| # | Upstream (code or tutorial) | This spec | Req |
|---|---|---|---|
| D1 | Snapshots not implemented (`onTakeSnapshot` logs only) | Full Snapshot and restore | 15 |
| D2 | Tutorial says disabling an instrument cancels its in-progress RFQs; code does not | Disable cancels Live_RFQs and broadcasts `RfqCanceledEvent` | 5.4 |
| D3 | Counter/reject check `lastCounterUser != user && COUNTERED`, which only lets the last counterer counter again (inverted) | Only the non-Price_Setter may counter/accept/reject | 8.1, 9.1, 10.1 |
| D4 | Reject has no `return` after the own-price check, so it rejects anyway | Rejects with `CANNOT_REJECT_OWN_PRICE` | 10.1 |
| D5 | Accept in COUNTERED does not stop the Price_Setter accepting their own counter | `CANNOT_ACCEPT_OWN_PRICE` | 9.1 |
| D6 | `RfqQuotedEvent` carries the rfq id in both user id fields | Carries the real Requester and Responder ids | 7.3 |
| D7 | Cancel does not check the user id against Users | `UNKNOWN_USER` checked first | 11.1 |
| D8 | Tutorial: cancel only before a quote; code/state diagram: cancel from CREATED, QUOTED, COUNTERED | Follows the code | 11.1, 13.1 |
| D9 | State diagram: CREATED → REJECTED ("responder not interested"); code disallows it | Follows the code (disallowed) | 13.1 |
| D10 | COMPLETED state registered but never reached | Omitted | 13.1 |
| D11 | Expiry timer not cancelled when an RFQ ends; correlation ids from an unsnapshotted counter | Timer cancelled on terminal state; correlation id derived from the RFQ | 12.4, 12.5 |
| D12 | Instrument list order is hash-map order | Ascending CUSIP | 5.5 |
| D13 | Admin REPL uses picocli/JLine and a separate interaction agent thread | Plain stdin REPL: a std thread only reads lines; the main thread owns the cluster client | 17 |
