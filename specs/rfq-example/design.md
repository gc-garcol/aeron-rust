# Design Document

## Overview

The RFQ example ports the Aeron "Step-by-step RFQ server" (cookbook `rfq/`) to Rust on top of this port's crates as
published at release `v0.1.0`. It is a standalone Cargo project at `examples/rfq/` that uses the crates of the same
checkout. A second manifest, `examples/rfq/release/Cargo.toml`, builds the same source on the release by git tag, as the
README tells downstream users to do.

Sources studied (summarised here, not copied):

- Tutorial pages: requirements overview, design decisions, protocol, routing, static data, RFQ logic.
- Upstream code `aeron-cookbook-code/rfq`: `protocol-codecs.xml` (the wire schema), `Rfqs.java` (validation order),
  `states/*` (transition table), `Instruments.java`, `Users.java`, `ClusterClientResponderImpl.java` (reply vs
  broadcast), `TimerManager.java`, `SnapshotManager.java` (empty), `admin/` (REPL commands).
- This repo at `v0.1.0`: `aeron_cluster::{ClusteredService, Cluster, ClientSession, ToggleState}`,
  `aeron_cluster::node::{ClusterNode, ClusterNodeConfig}`, `aeron_cluster_client::{AeronCluster,
  AeronClusterContext, EgressListener}`, `aeron_driver::MediaDriver`, the `cluster_node`/`cluster_client` examples and
  the `rust_cluster.rs` test harness.

Key facts about the platform that shape the design:

| Fact (v0.1.0) | Consequence |
|---|---|
| `aeron-sbe` generates code only for its 4 vendored schemas and has no fixed-length `char` arrays | RFQ codecs are hand-written in the example (decision C1) |
| `ClusteredService::on_take_snapshot` returns `Vec<u8>`; `on_start` receives `Option<&[u8]>` | The service owns a simple byte snapshot format (C5) |
| Timers live in the consensus module and are included in its snapshot; `schedule_timer` never blocks | Timer correlation id = rfq id; no timer map to persist (C4) |
| `Cluster::offer` is a no-op returning `MOCKED_OFFER` on followers; `client_sessions()` iterates a `BTreeMap` | The service is role-agnostic; broadcasts iterate ascending session ids (Req 3.4, 3.7) |
| `Cluster::time()` is epoch milliseconds of the log entry | `expireTimeMs` compares directly with cluster time |
| `on_start` cannot return an error | A malformed snapshot panics with a descriptive message (Req 15.3) |

### Design decisions

- **C1 Hand-written codec at fixed offsets.** The schema is small and flat (28 messages, one repeating group, no var
  data). A table-driven hand-written codec is shorter than a generator, needs no build script, and is checked byte by
  byte against the vendored upstream XML in tests (Property 3). Extending `aeron-sbe` is ruled out by Req 1.3.
- **C2 Pure engine + thin service.** All business logic lives in `RfqEngine`, a pure struct whose methods take a
  decoded command and `now_ms` and return `Vec<Effect>`. The `ClusteredService` adapter only decodes, calls the
  engine and turns effects into `offer`/`schedule_timer`/`cancel_timer`. This makes every rule testable without a
  cluster and makes determinism a property of plain data (Req 1.4, 14).
- **C3 Explicit state enum with one transition function.** `RfqState::can_transition(to)` is the only place the
  table of Req 13.1 lives; every mutation goes through `Rfq::transition`, which refuses anything else.
- **C4 Timer correlation id = rfq id.** Deterministic on every member and across snapshot restore; the consensus
  module persists pending timers itself, so the service has nothing extra to store (Req 12.5, 15.4, D11).
- **C5 Snapshot = magic + counters + InstrumentRecord SBE messages + fixed RfqRecords.** Instruments reuse the
  upstream `InstrumentRecord` (Req 15.1); RFQs use an example-private fixed layout, since upstream defines none.
- **C6 Deterministic collections.** `BTreeMap<String, Instrument>` and `BTreeMap<i32, Rfq>`; no `HashMap` in state.
- **C7 Admin REPL = pure parser/formatter + thin binary.** `admin::parse_line` and `admin::describe` are pure and
  tested; the binary only wires stdin (reader thread + channel), the cluster client and stdout.

## Architecture

```mermaid
flowchart LR
  subgraph AdminProc["rfq_admin (per user)"]
    REPL[stdin thread] -->|lines| MAIN[main loop]
    MAIN -->|admin::parse_line| ENC[protocol::encode]
    ENC -->|offer| AC[AeronCluster]
    AC -->|poll_egress| DEC[protocol::decode] -->|admin::describe| OUT[stdout]
  end
  subgraph Node["rfq_node x3 (ClusterNode)"]
    LOG[(cluster log)] --> SVC[RfqService: ClusteredService]
    SVC -->|decode| ENG[RfqEngine]
    ENG -->|Vec<Effect>| SVC
    SVC -->|offer reply / broadcast| EG[egress]
    SVC -->|schedule/cancel timer| CM[consensus module]
    CM -->|TimerEvent in log| LOG
    SVC <-->|on_take_snapshot / on_start| SNAP[(snapshot bytes)]
  end
  AC -->|ingress| LOG
  EG --> AC
```

### Project layout (Req 1.1-1.8)

```
examples/rfq/
  Cargo.toml          # package rfq-example; own empty [workspace]; git deps tag v0.1.0
  Cargo.lock          # committed
  schema/protocol-codecs.xml   # vendored upstream schema (test oracle only)
  src/lib.rs          # pub mod protocol, domain, service, snapshot, admin
  src/protocol/       # mod.rs (header, errors, Message), types.rs (enums, FixedStr), messages.rs
  src/domain/         # mod.rs (Effect), users.rs, instruments.rs, rfq.rs (Rfq, RfqState), engine.rs
  src/service.rs      # RfqService: ClusteredService
  src/snapshot.rs     # encode/decode of engine state
  src/admin.rs        # REPL command parser, correlation ids, egress formatting
  src/bin/rfq_node.rs
  src/bin/rfq_admin.rs
  src/backup.rs, standby.rs, console.rs             # added later, not part of this spec: backup and standby
  src/bin/rfq_backup.rs, rfq_restore.rs, rfq_standby.rs
  tests/              # see Testing Strategy
```

`Cargo.toml` dependencies:

```toml
[dependencies]
aeron-client         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }
aeron-driver         = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }
aeron-cluster        = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }
aeron-cluster-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }
aeron-sbe            = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.1.0" }  # CloseReason
[dev-dependencies]
proptest  = "=1.5.0"
roxmltree = "=0.21.2"   # parses the vendored schema in layout tests
```

The root `Cargo.toml` adds `exclude = ["examples/rfq"]`; the example also declares an empty `[workspace]` so it is
its own workspace root. `rust-toolchain.toml` at the repo root applies (found by directory walk). Lints:
`unsafe_code = "forbid"` (Req 1.6) and clippy `-D warnings`.

### Gate and CI (Req 1.5)

`scripts/gate.sh` gains a block after the workspace steps:

```
step cargo fmt --manifest-path examples/rfq/Cargo.toml --all --check
step cargo clippy --manifest-path examples/rfq/Cargo.toml --all-targets -- -D warnings
step cargo build --manifest-path examples/rfq/Cargo.toml
step cargo test --manifest-path examples/rfq/Cargo.toml
```

The CI `check` job gets the same four steps (named "RFQ example ..."). A last step runs the end-to-end tests on the
release crates, `examples/rfq/release`, which fetches the release from GitHub; CI and developer machines have network access.

## Components and Interfaces

### protocol (Req 2)

```rust
pub const SCHEMA_ID: u16 = 101;
pub const SCHEMA_VERSION: u16 = 1;
pub struct MessageHeader { pub block_length: u16, pub template_id: u16, pub schema_id: u16, pub version: u16 }

pub enum CodecError {
    Truncated { needed: usize, available: usize },
    WrongSchema(u16),
    UnknownTemplate(u16),
    BlockTooShort { template_id: u16, block_length: u16 },
    UnknownEnumValue { type_name: &'static str, value: i32 },
    NonAscii,
    TooLong { max: usize, actual: usize },
}

pub struct FixedStr<const N: usize>(String);     // ASCII, no NUL, len <= N; constructor validates
pub type Cusip = FixedStr<9>;
pub type Correlation = FixedStr<36>;

pub enum BooleanType { False = 0, True = 1 }
pub enum Side { Buy = 0, Sell = 1 }
pub enum RequestResult { Success = 0, Error = 1 }
pub enum CreateRfqResult { Success, UnknownUser, UnknownCusip, InstrumentMinSizeNotMet, InstrumentNotEnabled, RfqExpiresInPast }
// CancelRfqResult, QuoteRfqResult, CounterRfqResult, AcceptRfqResult, RejectRfqResult: upstream names and values

pub struct CreateRfqCommand { pub correlation: Correlation, pub expire_time_ms: i64, pub quantity: i64,
                              pub requester_side: Side, pub cusip: Cusip, pub requester_user_id: i32 }
// ... one struct per message, fields in schema order, snake_case names

pub enum Message { InstrumentRecord(..), AddInstrument(..), /* all 28 */ }

impl Message {
    pub fn template_id(&self) -> u16;
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<usize, CodecError>;  // appends header + body
    pub fn to_bytes(&self) -> Result<Vec<u8>, CodecError>;
    pub fn decode(buf: &[u8]) -> Result<Message, CodecError>;
}
```

- Fields are written with `to_le_bytes` at offsets declared as constants per message
  (`CreateRfqCommand::CUSIP_OFFSET = 56`, `BLOCK_LENGTH = 69`, ...). The full table is in Data Models.
- Validation happens when a `FixedStr` is built (`FixedStr::new(&str) -> Result<_, CodecError>`), so an encoded
  message can never carry an invalid string, and `encode` writes nothing on error (Req 2.5): it encodes into a
  local buffer first and appends only on success.
- Decoding: header (8 bytes) → `schema_id == 101` else `WrongSchema` → known template else `UnknownTemplate` →
  `block_length >= BLOCK_LENGTH` else `BlockTooShort` → `len >= 8 + block_length (+ group)` else `Truncated` →
  fields read at fixed offsets from the body start; extra block bytes (newer versions) are skipped. Fixed strings read
  up to the first NUL and must be ASCII. Enums decode strictly (`UnknownEnumValue`).
- `InstrumentsList`: after the root block, `groupSizeEncoding {blockLength u16 = 17, numInGroup u16}` then entries
  at stride `blockLength` (>= 17 required).

### domain (Req 4-6, 7-13)

```rust
pub const VALID_USERS: [i32; 3] = [500, 501, 502];
pub fn is_valid_user(id: i32) -> bool;

pub struct Instrument { pub cusip: Cusip, pub enabled: bool, pub min_size: i32 }
pub struct Instruments(BTreeMap<String, Instrument>);   // add (replace), set_enabled -> bool, get, iter (sorted)

pub enum RfqState { Created, Quoted, Countered, Accepted, Rejected, Canceled, Expired }
impl RfqState {
    pub fn can_transition(self, to: RfqState) -> bool;   // the Req 13.1 table, nothing else
    pub fn is_live(self) -> bool;                          // Created | Quoted | Countered
}

pub const NULL_USER: i32 = i32::MIN;  pub const NULL_PRICE: i64 = i64::MIN;
pub struct Rfq {
    id: i32, correlation: Correlation, expire_time_ms: i64, quantity: i64, side: Side, cusip: Cusip,
    requester: i32, responder: i32, price: i64, last_counter_user: i32, closed_by: i32, state: RfqState,
}
impl Rfq {
    pub fn price_setter(&self) -> i32;            // last_counter_user if set, else responder
    pub fn is_involved(&self, user: i32) -> bool; // requester or responder
    fn transition(&mut self, to: RfqState) -> bool;  // refuses transitions outside the table (Req 13.3)
}

pub enum Effect {
    Reply(Message),                       // to the sender only
    Broadcast(Message),                   // to all sessions
    ScheduleTimer { correlation_id: i64, deadline_ms: i64 },
    CancelTimer { correlation_id: i64 },
    Diagnostic(String),                   // logged; never changes state
}

pub enum Command { AddInstrument(..), SetInstrumentEnabledFlag(..), ListInstruments(..), CreateRfq(..),
                   CancelRfq(..), QuoteRfq(..), CounterRfq(..), AcceptRfq(..), RejectRfq(..) }
impl Command { pub fn from_message(m: Message) -> Option<Command>; }   // None = not a supported command

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RfqEngine { instruments: Instruments, rfqs: BTreeMap<i32, Rfq>, last_rfq_id: i32 }
impl RfqEngine {
    pub fn new() -> Self;
    pub fn handle(&mut self, cmd: Command, now_ms: i64) -> Vec<Effect>;
    pub fn on_timer(&mut self, correlation_id: i64) -> Vec<Effect>;
    pub fn rfq(&self, id: i32) -> Option<&Rfq>;  pub fn rfqs(&self) -> impl Iterator<Item = &Rfq>;
    pub fn instruments(&self) -> &Instruments;   pub fn last_rfq_id(&self) -> i32;
}
```

Handlers follow the validation orders of Req 6.1-11.1 literally, as a sequence of early returns, each returning
`vec![Reply(confirm(-1, result))]` with no mutation. Success paths return, in this order: `Reply` (confirm),
`Broadcast` (event), then timer effects (`ScheduleTimer` on create, `CancelTimer { rfq id }` when the RFQ reaches
ACCEPTED/REJECTED/CANCELED). Disabling an instrument returns `Reply(SetInstrumentEnabledFlagResult)`, then per
cancelled live RFQ in ascending id: `Broadcast(RfqCanceledEvent)`, `CancelTimer`. Re-disabling or enabling cancels
nothing.

Validation summary (first failing check wins; rfq id `-1` on failure):

| Command | Checks in order |
|---|---|
| Create | user valid → cusip known → `expire > now` → instrument enabled → `quantity >= min_size` |
| Quote | user valid → rfq known → no responder yet → user != requester → state can go QUOTED |
| Counter | user valid → rfq known → state can go COUNTERED → involved → user != price setter |
| Accept | user valid → rfq known → state can go ACCEPTED → involved → user != price setter |
| Reject | user valid → rfq known → state can go REJECTED → involved → user != price setter |
| Cancel | user valid → rfq known → state can go CANCELED → user == requester |

"State can go X" is `rfq.state.can_transition(X)`; since only CREATED can go QUOTED, and QUOTED/COUNTERED are
exactly the states that can go COUNTERED/ACCEPTED/REJECTED, this matches Req 7.1-11.1.

### service (Req 3, 12, 14, 15)

```rust
pub struct RfqService { member_id: i32, engine: RfqEngine, diagnostics: u64 }
impl RfqService { pub fn new(member_id: i32) -> Self; pub fn engine(&self) -> &RfqEngine; }
impl ClusteredService for RfqService { ... }
```

- `on_start(snapshot)`: `Some(bytes)` → `snapshot::decode(bytes)` → engine; on error
  `panic!("rfq snapshot invalid: {e}")` (Req 15.3).
- `on_session_message(cluster, session, _ts, payload)`: `Message::decode` → `Command::from_message`; any failure →
  diagnostic, return (Req 3.2). Otherwise `engine.handle(cmd, cluster.time())` → `apply(effects)`.
- `on_timer_event(cluster, id, _)`: `engine.on_timer(id)` → `apply`.
- `apply`: `Reply(m)` → `cluster.offer(session.id, bytes)` only if `session` is `Some` (Req 3.6); `Broadcast(m)` →
  collect `cluster.client_sessions()` ids (ascending, BTreeMap order), offer to each (Req 3.4); timers →
  `schedule_timer`/`cancel_timer`; `Diagnostic` → `eprintln!` with member id, `diagnostics += 1`. Effects are applied
  in engine order, giving Confirm-before-Broadcast (Req 3.5). Encoding is infallible for engine-built messages; an
  error would be reported as a diagnostic.
- `on_session_open/close`: no state change (Req 14.4). `on_role_change`: print only. `on_take_snapshot`:
  `snapshot::encode(&engine)`.
- No branching on role (Req 3.7); no clock, randomness, env or file access in callbacks (Req 14.1).

### snapshot (Req 15)

`encode(&RfqEngine) -> Vec<u8>`, `decode(&[u8]) -> Result<RfqEngine, SnapshotError>`; layout in Data Models.
`decode` checks magic, counts, each `InstrumentRecord` via `protocol::Message::decode` (must be template 100), each
`RfqRecord` (enum values, `FixedStr` validity, state consistency: no responder in CREATED, a responder in QUOTED,
COUNTERED, ACCEPTED and REJECTED), duplicate ids/cusips, `last_rfq_id >= max id`, and no trailing bytes.

### admin (Req 17)

```rust
pub enum AdminCommand { Send(Message), Help, Exit }
pub struct ParseError { pub message: String, pub usage: &'static str }
pub fn parse_line(line: &str, user_id: i32, now_ms: i64, correlation: Correlation) -> Result<AdminCommand, ParseError>;
pub fn describe(m: &Message) -> String;           // one line, result names on failures
pub struct CorrelationIds { pid: u32, start_secs: u32, next: u64 }   // 36-char "xxxxxxxx-xxxx-4xxx-8xxx-xxxxxxxxxxxx"
pub const USAGE: &str;
```

`rfq_admin [--user <id>] [--endpoints <id=host:port,...>]`: user from `--user`, else `USER_ID`, else error and exit 2.
Main loop: `poll_egress` (prints via `describe`; `on_new_leader` prints the change), then `try_recv` a line from the
stdin thread, parse, offer (retry while back-pressured, polling egress), sleep 1 ms when idle. Exits on `exit` or
stdin EOF.

### rfq_node (Req 16)

Mirrors `cluster_node`: `CLUSTER_MEMBERS` on ports `202x0..202x4` (x = member+1), base dir
`target/rfq-example/member-<id>`, `fresh = false`, same election timeouts, factory
`Arc::new(|member, _| Box::new(RfqService::new(member)))`. Bad/missing id → usage on stderr, exit 2. A stdin thread
accepts `snapshot` (→ `node.set_control_toggle(ToggleState::Snapshot)`, effective on the leader) and prints status
every 2 s.

## Data Models

### Message layouts (schema id 101, version 1; header 8 bytes; offsets relative to body start)

`c36` = `uuidString`, `c9` = `cusip`, enums are `i32`.

| Id | Message | Fields (offset:type) | Block |
|---|---|---|---|
| 100 | InstrumentRecord | cusip 0:c9, enabled 9:i32, minSize 13:i32 | 17 |
| 101 | AddInstrument | correlation 0:c36, cusip 36:c9, enabled 45:i32, minSize 49:i32 | 53 |
| 102 | SetInstrumentEnabledFlag | correlation 0, cusip 36, enabled 45 | 49 |
| 103 | AcceptRfqCommand | correlation 0, rfqId 36, acceptUserId 40 | 44 |
| 104 | CancelRfqCommand | correlation 0, rfqId 36, cancelUserId 40 | 44 |
| 105 | CounterRfqCommand | correlation 0, rfqId 36, counterUserId 40, price 44:i64 | 52 |
| 106 | CreateRfqCommand | correlation 0, expireTimeMs 36:i64, quantity 44:i64, requesterSide 52, cusip 56:c9, requesterUserId 65 | 69 |
| 107 | DisconnectRfqUserCommand | correlation 0, userId 36 | 40 |
| 108 | QuoteRfqCommand | correlation 0, rfqId 36, responderUserId 40, price 44:i64 | 52 |
| 109 | RejectRfqCommand | correlation 0, rfqId 36, responderUserId 40, price 44:i64 | 52 |
| 110 | RfqAcceptedEvent | rfqId 0, acceptedByUserId 4, requesterUserId 8, responderUserId 12, price 16:i64 | 24 |
| 111 | RfqCanceledEvent | rfqId 0, requesterUserId 4, responderUserId 8 | 12 |
| 112 | RfqCreatedEvent | cusip 0:c9, expireTimeMs 9:i64, quantity 17:i64, requesterSide 25, rfqId 29 | 33 |
| 114 | RfqExpiredEvent | rfqId 0, requesterUserId 4, responderUserId 8 | 12 |
| 115 | RfqQuotedEvent | correlation 0, rfqId 36, price 40:i64, requesterUserId 48, responderUserId 52 | 56 |
| 116 | RfqRejectedEvent | correlation 0, rfqId 36, rejectedByUserId 40, requesterUserId 44, responderUserId 48, price 52:i64 | 60 |
| 117 | ListInstrumentsCommand | correlation 0 | 36 |
| 118 | ListInstrumentsResult | correlation 0, result 36 | 40 |
| 119 | InstrumentsList | correlation 0; group `values` (block 17: cusip 0, enabled 9, minSize 13) | 36 |
| 120 | AddInstrumentResult | correlation 0, result 36 | 40 |
| 121 | SetInstrumentEnabledFlagResult | correlation 0, result 36 | 40 |
| 122-125, 127, 128 | *Confirm events | correlation 0, rfqId 36, result 40 | 44 |
| 126 | RfqCounteredEvent | rfqId 0, price 4:i64 | 12 |

These numbers are not trusted by the tests: the layout test recomputes them from the vendored XML (Property 3).

### Snapshot bytes (little-endian)

```
magic        8   b"RFQSNAP1"
last_rfq_id  4   i32
n_instr      4   u32
n_instr x 25     InstrumentRecord SBE message (header 8 + block 17)
n_rfq        4   u32
n_rfq x 94       RfqRecord: id i32 | correlation c36 | expire_time_ms i64 | quantity i64 | side i32 | cusip c9 |
                 requester i32 | responder i32 | price i64 | last_counter_user i32 | closed_by i32 | state u8
```

State codes: 0 CREATED, 1 QUOTED, 2 COUNTERED, 3 ACCEPTED, 4 REJECTED, 5 CANCELED, 6 EXPIRED.

### Effects to Egress mapping

| Engine result | Egress |
|---|---|
| any command failure | Reply `*Confirm`/`*Result` with failure code, rfqId -1 |
| create ok | Reply `CreateRfqConfirmEvent(SUCCESS, id)`, Broadcast `RfqCreatedEvent`, ScheduleTimer(id, expire) |
| quote ok | Reply `QuoteRfqConfirmEvent`, Broadcast `RfqQuotedEvent(correlation of command, id, price, requester, responder)` |
| counter ok | Reply `CounterRfqConfirmEvent`, Broadcast `RfqCounteredEvent(id, price)` |
| accept ok | Reply `AcceptRfqConfirmEvent`, Broadcast `RfqAcceptedEvent`, CancelTimer(id) |
| reject ok | Reply `RejectRfqConfirmEvent`, Broadcast `RfqRejectedEvent(creation correlation, ...)`, CancelTimer(id) |
| cancel ok | Reply `CancelRfqConfirmEvent`, Broadcast `RfqCanceledEvent`, CancelTimer(id) |
| timer on live RFQ | Broadcast `RfqExpiredEvent` |
| add / set flag / list | Reply `AddInstrumentResult` / `SetInstrumentEnabledFlagResult` (+ cancels) / `InstrumentsList` |

## Error Handling

| Situation | Behaviour |
|---|---|
| Undecodable ingress payload, wrong schema, unknown template, bad enum, non-ASCII string | `Diagnostic`, no state change, no egress (Req 3.2) |
| Decodable but unsupported (events, confirms, `InstrumentRecord`, `DisconnectRfqUserCommand`) | same |
| Business rule failure | Confirm with failure code, rfqId -1, no state change (Req 6.2 etc.) |
| Timer for unknown id | `Diagnostic` (Req 12.3); for terminal RFQ: silent no-op (Req 12.2) |
| `offer` back-pressure / failure on leader | Ignored, as upstream (egress is best-effort; the log is authoritative) |
| Malformed snapshot | `on_start` panics with `rfq snapshot invalid: <SnapshotError>` (Req 15.3) |
| Admin input errors | Message + usage, nothing sent (Req 17.6); missing user id → exit 2 |
| Node bad args | Usage, exit 2 (Req 16.3) |

## Testing Strategy

All tests run under the example's `cargo test` (gate + CI). Property tests use `proptest` with
`ProptestConfig::with_cases(256)` (≥ 100) and carry `// Feature: rfq-example, Property {N}: {text}`.

### Generators (tests/common/gen.rs)

- `arb_fixed::<N>()`: ASCII strings without NUL, length 0..=N; plus `arb_bad_fixed` (too long / non-ASCII / NUL).
- `arb_message()`: every one of the 28 variants with arbitrary field values (including `i32::MIN`, negatives),
  groups of 0..20 entries.
- `arb_input()`: an input log entry, weighted toward meaningful sequences: commands drawn from a small universe
  (3 cusips, users {500, 501, 502, 499, 503}, rfq ids {-1, 0, 1..=last+2}, prices, quantities around min size,
  expiry around `now`), timer events for ids 0..=last+2, session open/close for sessions 1..4, clock advances, and
  raw garbage payloads.
- `arb_log()`: `Vec<arb_input()>` of length 0..200, plus `run(engine, log)` helper.

### Layers

1. **Codec unit + layout (tests/protocol_layout.rs).** Parses `schema/protocol-codecs.xml` with roxmltree, derives
   for each message: template id, block length, per-field offset/size/type, enum values; asserts the codec's
   constants match; fixed hand-checked byte vectors for `CreateRfqCommand`, `InstrumentsList` (2 entries),
   `RfqQuotedEvent` and one confirm. Error cases: each `CodecError` variant.
2. **Codec properties (tests/protocol_props.rs).** Properties 1-4.
3. **Domain unit tests (tests/engine_*.rs).** One test per result code per command (all 36 enum values that can be
   produced, plus each success), with precondition setups that also satisfy every earlier check, so the test proves
   order; exhaustive 7×7 transition table test; disable-cancel cascade; expiry and timer-cancel tests; instrument
   add/replace/enable/list tests; each deviation D2-D7 has a named regression test.
4. **Domain properties (tests/engine_props.rs).** Properties 5-12, using an independent oracle (`tests/common/
   oracle.rs`) that recomputes the expected result code from a read-only view of the pre-state.
5. **Service with a fake cluster (tests/service.rs).** `FakeCluster: Cluster` records offers `(session, bytes)`,
   timers, and lets tests set role, time and sessions. Covers routing (Properties 16-17), session close (Property
   18), determinism (Property 13), snapshot via `on_take_snapshot`/`on_start` (Properties 14-15).
6. **Admin (tests/admin.rs).** Parsing of every command, defaults, malformed inputs, correlation format/uniqueness,
   `describe` for every message (Property 19).
7. **End-to-end with real cluster nodes (tests/e2e_cluster.rs).** Three `ClusterNode`s with `RfqService` on free
   localhost ports in a temp dir and an embedded `MediaDriver`, plus two `AeronCluster` clients (users 500 and 501),
   reusing the harness pattern of `aeron-cluster-client/tests/rust_cluster.rs`:
   - `happy_path`: add instrument, list, create (500), quote (501), counter (500), accept (501); asserts each
     client's Confirms go only to it and both receive every Broadcast in the same order; Req 18.4.
   - `expiry_via_cluster_timer`: create with expiry now+1.5 s; both clients receive `RfqExpiredEvent`; a later quote
     gets `INVALID_TRANSITION`; Req 18.5, 12.1.
   - `snapshot_and_full_restart`: create two RFQs (one with expiry ~4 s ahead), snapshot via `ToggleState::Snapshot`,
     stop all nodes, relaunch non-fresh; a new client lists instruments, the next create gets the next id, and the
     pending RFQ expires after restore; Req 15.2, 15.4, 6.5.
   - `leader_failover_keeps_state`: stop the leader mid-negotiation; after the new leader is elected the client
     continues (accept succeeds, ids continue); Req 14.3.
   Each test has generous deadlines and prints node status on failure, as the existing harness does.

### Traceability

Every Req 2-17 criterion is covered by at least one unit/property test; Req 1 is covered by the gate itself; Req 18
is this section.

## Correctness Properties

### Property 1: Codec round-trip

*For all* messages `m` of the 28 types with valid field values, `Message::decode(&m.to_bytes()?) == Ok(m)`, and
`encoded length == 8 + block length (+ 4 + n × 17 for InstrumentsList)`.

**Validates: Requirements 2.1, 2.6, 2.9**

### Property 2: Decoder robustness

*For all* byte sequences `b`, `Message::decode(b)` returns `Ok` or `Err` without panicking; *for all* valid encodings
`e` and every proper prefix `p` of `e`, `decode(p)` is `Err(Truncated | ...)`; changing the schema id gives
`WrongSchema`, an unknown template id gives `UnknownTemplate`.

**Validates: Requirements 2.7, 2.8, 2.10**

### Property 3: Byte layout matches the upstream schema

*For all* messages `m`, the encoding starts with `(block_length, template_id, 101, 1)` as little-endian u16, and for
every field `f` the bytes at `8 + offset(f)` (offsets, sizes and enum values derived from the vendored
`protocol-codecs.xml`, not from the codec) decode, little-endian, to `m.f`; fixed strings occupy exactly their
length, NUL-padded.

**Validates: Requirements 2.2, 2.3, 2.4, 2.6**

### Property 4: Fixed string validation

*For all* strings `s`: if `s` is ASCII without NUL and `len(s) <= N` then `FixedStr::<N>::new(s)` succeeds and its
encoding is `s` followed by `N - len(s)` zero bytes; otherwise it fails with `TooLong` or `NonAscii` and no bytes are
written.

**Validates: Requirements 2.4, 2.5**

### Property 5: Validation order and failure atomicity

*For all* engine states `S` (reached by `arb_log`) and commands `c`, the result code in the Confirm returned by
`handle(c)` equals the oracle's first failing check for `c` in `S` (or SUCCESS); when it is not SUCCESS, the effects
are exactly one `Reply` with rfqId -1 and the engine state equals `S`.

**Validates: Requirements 4.2, 6.1, 6.2, 7.1, 8.1, 9.1, 10.1, 11.1, 13.2**

### Property 6: Transition table

*For all* logs, every observed change of an RFQ's state `a → b` is in the table of Req 13.1; once an RFQ is in a
terminal state its state never changes. The exhaustive unit test checks `can_transition` on all 49 pairs.

**Validates: Requirements 13.1, 13.2, 13.3**

### Property 7: RFQ immutability

*For all* logs, each RFQ's id, requester, cusip, quantity, side, expiry and creation correlation never change after
creation, and its responder changes at most once (from null to a user other than the requester).

**Validates: Requirements 7.2, 7.4, 13.4**

### Property 8: RFQ ids are unique and sequential

*For all* logs, the ids of successfully created RFQs are `1, 2, 3, ...` in creation order, failed creations consume
no id, and `last_rfq_id` equals the number of RFQs.

**Validates: Requirements 6.3, 6.5**

### Property 9: Success effects

*For all* states and commands that succeed, the effects are `[Reply(confirm SUCCESS with rfq id), Broadcast(event)]`
followed by the timer effect of the Effects table, with event fields equal to the RFQ after the change (including
real requester/responder ids in `RfqQuotedEvent`).

**Validates: Requirements 6.4, 7.3, 8.3, 9.3, 10.4, 11.3**

### Property 10: Only the counterparty of the current price may act

*For all* RFQs in QUOTED or COUNTERED and users `u`, counter/accept/reject by `u` succeed iff `u` is the requester or
responder and `u != price_setter`; after a counter, `price_setter` is the counterer and the price is the new price.

**Validates: Requirements 8.1, 8.2, 9.1, 9.2, 10.1, 10.3**

### Property 11: Expiry by timer

*For all* logs: every create schedules exactly one timer with correlation id = rfq id and deadline = expiry; a timer
event for a live RFQ makes it EXPIRED and yields exactly one `RfqExpiredEvent` broadcast; a timer event for a
terminal RFQ yields no effects; a timer for an unknown id yields only a diagnostic; every RFQ that reaches
ACCEPTED/REJECTED/CANCELED yields exactly one `CancelTimer(rfq id)`.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.5**

### Property 12: Disabling an instrument cancels its live RFQs

*For all* states and cusips `c`, after a successful disable of `c` no live RFQ has cusip `c`, the RFQs that were live
on `c` are CANCELED, and the effects are the `SUCCESS` reply followed by one `(RfqCanceledEvent, CancelTimer)` pair per
such RFQ in ascending id order; RFQs on other cusips are unchanged.

**Validates: Requirements 5.2, 5.3, 5.4**

### Property 13: Determinism

*For all* input logs `L`, two independent `RfqService` instances (one as leader, one as follower behind
`FakeCluster`) fed `L` end with equal engines and identical timer requests, and two leader instances emit identical
ordered `(session, bytes)` egress lists.

**Validates: Requirements 3.7, 14.1, 14.2, 14.3**

### Property 14: Snapshot round-trip and continuation equivalence

*For all* logs `L1, L2`: `decode(encode(E)) == E` for the engine `E` after `L1`; and a service restored from the
snapshot after `L1` then fed `L2` (including timer events for RFQs created in `L1`) produces the same egress, timer
requests and final engine as a service fed `L1 ++ L2` without a restore.

**Validates: Requirements 6.5, 15.1, 15.2, 15.4, 15.5**

### Property 15: Malformed snapshots are rejected

*For all* engines `E` and every proper prefix, every single-byte corruption of the magic/count/enum/state fields,
and any appended trailing byte of `encode(E)`, `decode` returns `Err` and never panics; `RfqService::on_start` with
such bytes panics with a message starting `rfq snapshot invalid`.

**Validates: Requirements 15.3**

### Property 16: Routing

*For all* session sets `S` (1-4 open sessions), senders `s ∈ S ∪ {None}` and commands, every Reply is offered only to
`s` (none when `s` is `None`), every Broadcast is offered once to each session of `S` in ascending id order, and all
Replies precede all Broadcasts of the same command.

**Validates: Requirements 3.3, 3.4, 3.5, 3.6**

### Property 17: Unsupported input is inert

*For all* payloads that fail to decode or decode to a non-command message, the service's engine is unchanged and no
egress or timer request is produced.

**Validates: Requirements 3.1, 3.2, 5.6**

### Property 18: Session lifecycle does not touch RFQs

*For all* states, opening or closing any session leaves the engine unchanged and produces no egress.

**Validates: Requirements 14.4**

### Property 19: Admin parsing

*For all* valid command lines (generated from the grammar of Req 17.2 with arbitrary valid arguments), `parse_line`
returns `Send(m)` where `m` carries the given user id in its user field, the supplied correlation, and for
`rfq-create` `expire_time_ms = now_ms + seconds × 1000` (default 30); *for all* malformed lines it returns
`ParseError` with the command's usage. Correlation ids are 36 ASCII chars and unique across 10,000 calls.

**Validates: Requirements 17.2, 17.3, 17.4, 17.6**

### Property 20: Instrument registry

*For all* sequences of add/set-flag/list commands, the registry equals a model `BTreeMap` (add replaces, set-flag on
unknown cusip changes nothing and replies ERROR), and `InstrumentsList` entries equal the model in ascending cusip
order.

**Validates: Requirements 5.1, 5.2, 5.3, 5.5**
