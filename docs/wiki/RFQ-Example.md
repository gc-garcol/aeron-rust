# RFQ Example

A complete replicated application on the cluster: a Request-For-Quote server ported from the Aeron cookbook's
[step-by-step RFQ server](https://aeron.io/docs/step-by-step-rfq-server/protocol/). It shows how to build on the
crates:

- a hand-written SBE protocol;
- a deterministic domain engine;
- a `ClusteredService` with timers and snapshots;
- a node binary, an interactive client and a cluster dashboard;
- end-to-end tests on a real 3-member cluster.

Source: [`examples/rfq`](https://github.com/gc-garcol/aeron-rust/tree/main/examples/rfq). The specification is in
[`specs/rfq-example`](https://github.com/gc-garcol/aeron-rust/tree/main/specs/rfq-example).

## Concepts

| Term | Meaning |
|------|---------|
| User | One of `500`, `501`, `502`; any other id gets `UNKNOWN_USER` |
| Instrument | Identified by a CUSIP (up to 9 ASCII characters), with a minimum size and an enabled flag |
| Requester | The user who created the RFQ |
| Responder | The first other user whose quote succeeded |
| Price setter | Whoever set the current price; only the *other* side may counter, accept or reject it |

RFQ states:

```mermaid
stateDiagram-v2
    [*] --> CREATED: rfq-create
    CREATED --> QUOTED: rfq-quote
    QUOTED --> COUNTERED: rfq-counter
    COUNTERED --> COUNTERED: rfq-counter
    QUOTED --> ACCEPTED: rfq-accept
    COUNTERED --> ACCEPTED: rfq-accept
    QUOTED --> REJECTED: rfq-reject
    COUNTERED --> REJECTED: rfq-reject
    CREATED --> CANCELED: rfq-cancel / instrument disabled
    QUOTED --> CANCELED: rfq-cancel / instrument disabled
    COUNTERED --> CANCELED: rfq-cancel / instrument disabled
    CREATED --> EXPIRED: timer
    QUOTED --> EXPIRED: timer
    COUNTERED --> EXPIRED: timer
```

Each command gets a reply (a `*Result` or `*ConfirmEvent`) on the sender's session only. A failed command replies
with rfq id `-1` and changes nothing. Every state change is broadcast (an `Rfq*Event`) to all connected sessions, in
the same order for everyone.

## Running the cluster

From the repository root, one terminal per member:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 0
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 2
```

This builds the example on the crates in the same checkout, so a change under `crates/` takes effect on the next run.
To run it on the published release instead, as your own project would, use the other manifest:

```sh
cargo run --manifest-path examples/rfq/release/Cargo.toml --bin rfq_node -- 0
```

Each member prints its role every 2 seconds:

```text
member 1: Some(Leader) term=1 leader=Some(1) commit=96 sessions=0 snapshots=0
```

- Member `m` listens on UDP ports `202m0`-`202m4` and serves the dashboard on TCP port `202m9`, so the cluster can run next to the `cluster_node` example (`201m*`).
- Each member keeps its log, archive and snapshots in `target/rfq-example/member-<m>` and resumes from them on
  restart.
- Delete `target/rfq-example` to start from an empty state.
- Commands in the node terminal:
  - `snapshot` takes a cluster snapshot (send it to the leader);
  - `exit` stops the member.

### Dashboard

Open <http://localhost:20219> (or `20229`, `20239`: every member serves the same page).

![Dashboard after the leader was killed and started again](https://raw.githubusercontent.com/gc-garcol/aeron-rust/main/docs/images/cluster-dashboard.png)

| Part | Shows |
|------|-------|
| Health | `Healthy`; `Degraded` (a leader, but not every member follows it); `Electing a leader`; `No quorum` |
| Member cards | Role, term, leader, election state, commit and log positions, sessions, snapshots, last error |
| Roles | Who led, followed, was in an election or was down over the last 2 minutes |
| Events | Role changes, members stopping and starting, snapshots |

The history starts when the page is opened. The page only reads: it polls `http://localhost:202m9/status`, a JSON
object, on every member. The port is bound to `127.0.0.1` and answers localhost pages only.

## Using the admin client

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500
USER_ID=501 cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin
```

`--endpoints 0=host:port,1=...` points the client at another cluster. The client embeds its own media driver, so
nothing else needs to run.

| Command | Effect |
|---------|--------|
| `instrument-add <cusip> <min-size> [true\|false]` | Add or replace an instrument (enabled by default) |
| `instrument-enable <cusip>` / `instrument-disable <cusip>` | Toggle it; disabling cancels its live RFQs |
| `instrument-list` | List instruments in CUSIP order |
| `rfq-create <cusip> <quantity> <buy\|sell> [expire-seconds]` | Create an RFQ, expiring in 30 s by default |
| `rfq-quote <rfq-id> <price>` | Quote someone else's RFQ |
| `rfq-counter <rfq-id> <price>` | Propose a new price (not your own current price) |
| `rfq-accept <rfq-id>` / `rfq-reject <rfq-id>` | End the negotiation on the other side's price |
| `rfq-cancel <rfq-id>` | Requester only, while the RFQ is live |
| `help`, `exit` | |

A malformed line prints what is wrong and the command's usage; nothing is sent.

### Walkthrough

Two terminals, users 500 and 501. Lines starting with `<` are output, shown in both terminals for broadcasts.

```text
[500] instrument-add AAA 10
< add instrument: SUCCESS
[500] rfq-create AAA 100 buy
< create RFQ 1: ok
< RFQ 1 created: BUY 100 AAA (expires at 1796222406004 ms)
[501] rfq-quote 1 99
< quote RFQ 1: ok
< RFQ 1 quoted at 99 by user 501 (requester 500)
[500] rfq-accept 1        # or counter it
< accept RFQ 1: ok
< RFQ 1 accepted at 99 by user 500 (requester 500, responder 501)
```

Things to try:

- `rfq-create AAA 5 buy` is below the minimum size: `create RFQ failed: INSTRUMENT_MIN_SIZE_NOT_MET`.
- `rfq-create AAA 100 sell 3` and wait: `RFQ 2 expired` is broadcast by a cluster timer.
- Stop the leader's `rfq_node`. The clients print `new leader: member N`, and the negotiation continues where it
  was.
- Type `snapshot` on the leader, stop all three nodes and start them again. Instruments, RFQs, the id counter and
  pending expiries are all restored.

## How it is built

```mermaid
flowchart LR
    A[rfq_admin] -- SBE ingress --> L[(leader)]
    L -- log --> F1[(follower)] & F2[(follower)]
    subgraph member
      S[RfqService] --> E[RfqEngine]
    end
    L -. egress: replies + broadcasts .-> A
```

- **`protocol`**:
  - codecs for the 28 messages of schema 101 at the schema's fixed offsets;
  - the vendored `protocol-codecs.xml` is the test oracle for every offset.
- **`domain::RfqEngine`**:
  - `handle(command, now_ms)` and `on_timer(id)` return effects: `Reply`, `Broadcast`, `ScheduleTimer`,
    `CancelTimer`;
  - no I/O, no wall clock, and `BTreeMap`s only, so every member computes the same state.
- **`service::RfqService`**:
  - decodes ingress, uses `cluster.time()` as the clock and applies effects;
  - on followers `offer` is a no-op, so there is no role branching;
  - expiry timers use the rfq id as the correlation id.
- **`snapshot`**: the `RFQSNAP1` header, then instruments, then RFQ records. Restore validates every record.

To write your own service the same way, see the [[Cluster Guide]].

## Testing

```sh
cargo test --manifest-path examples/rfq/Cargo.toml
```

150 tests:

| Area | Tests |
|------|-------|
| Codecs | 38, including byte-layout checks against the XML schema and round-trip and robustness properties |
| Engine | 61, covering every result code plus `proptest` properties against an independent oracle |
| Service | 23, covering effect routing, snapshot round-trip and determinism across leader and followers |
| Admin and node | 16, covering parsing, formatting and arguments |
| Dashboard | 8, covering the status JSON, the HTTP server and who may read it |
| End-to-end | 4 on a real 3-member cluster: happy path, expiry, snapshot plus full restart, leader failover |

## Differences from upstream

The port fixes several upstream issues:

- full snapshots;
- disabling an instrument cancels its RFQs;
- the price-setter rules are enforced;
- `RfqQuotedEvent` carries real user ids;
- cancel validates the user;
- expiry timers are cancelled when an RFQ ends;
- instruments are listed in CUSIP order.

See the [example README](https://github.com/gc-garcol/aeron-rust/tree/main/examples/rfq#differences-from-upstream).

## Use curl

Newer than `v0.3.0`: run it from the `main` branch.

`rfq_http` is a client that takes the same commands over HTTP:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_http
```

```sh
curl "localhost:20290/commands?user=500" -d "instrument-add AAA 10"     # add instrument: SUCCESS
curl "localhost:20290/commands?user=500" -d "rfq-create AAA 100 buy"    # create RFQ 1: ok
curl "localhost:20290/commands?user=501" -d "rfq-quote 1 99"            # quote RFQ 1: ok
curl "localhost:20290/commands?user=500" -d "rfq-accept 1"              # accept RFQ 1: ok
curl localhost:20290/events                                             # what all users were told
```

`rfq-create` answers the id to use in the next commands. An RFQ expires after 30 seconds; add a number of seconds to give
it longer: `rfq-create AAA 100 buy 600`.

| Request | Answer |
|---------|--------|
| `POST /commands?user=<id>` with a command line as the body | The cluster's reply |
| `GET /events` | The last 100 broadcasts, oldest first |

| Status | Meaning |
|--------|---------|
| `200` | Done |
| `400` | Not a valid command; the body says how it is used |
| `409` | The cluster refused it, e.g. `create RFQ failed: INSTRUMENT_MIN_SIZE_NOT_MET` |
| `504` | No reply within 5 seconds, e.g. during an election. The command may still have been taken: look at `/events` |

Each member also answers with its status as JSON:

```sh
curl localhost:20219/status     # 20229 and 20239 for members 1 and 2
```

The client is an example: it listens on localhost only and has no login, so the caller says which user it is.

## Backup and standby

`rfq_backup` backs up this cluster, `rfq_restore` builds new members from the backup, and `rfq_standby` can take over when
the cluster is lost. The [README](https://github.com/gc-garcol/aeron-rust/tree/main/examples/rfq#backup-and-standby)
shows how. See also the [[Cluster Guide]].
