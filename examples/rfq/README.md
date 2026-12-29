# RFQ example

A Request-For-Quote server on Aeron Cluster, written in Rust. It is a port of the Aeron cookbook's
[step-by-step RFQ server](https://aeron.io/docs/step-by-step-rfq-server/protocol/)
([upstream code](https://github.com/aeron-io/aeron-cookbook-code/tree/main/rfq)): same SBE protocol (schema id 101),
same commands and result codes, with the upstream bugs fixed (see [Differences from upstream](#differences-from-upstream)).

The full how-to is on the wiki: [RFQ Example](https://github.com/gc-garcol/aeron-rust/wiki/RFQ-Example).

## What it does

Users `500`, `501` and `502` trade instruments identified by a CUSIP:

1. Anyone adds instruments (`instrument-add`), with a minimum size, and enables or disables them.
2. A **requester** creates an RFQ: instrument, quantity, buy/sell and an expiry.
3. Another user **quotes** a price and becomes the **responder**.
4. The two counter each other's price until one side **accepts** or **rejects** the other's price.
5. The requester may **cancel** while the RFQ is live. Live RFQs **expire** through a cluster timer. Disabling an
   instrument cancels its live RFQs.

Each command gets a reply only on the sender's session. Every state change is broadcast to all connected sessions in
the same order. The state is replicated on 3 members, survives a leader failover, and is saved in cluster snapshots.

## Run it

Three cluster members, one terminal each, from the repository root:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 0
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 2
```

By default the example uses the crates in [`crates/`](../../crates) of the same checkout. There are two modes, with the
same source, data directories and ports:

| Mode | Manifest | Aeron crates |
|------|----------|--------------|
| Local (default) | `examples/rfq/Cargo.toml` | This checkout, including uncommitted changes |
| Release | `examples/rfq/release/Cargo.toml` | The published release, pulled from GitHub by tag |

In your own project, use the dependencies of the release manifest.

Open the dashboard on <http://localhost:20219>. Stop a member with Ctrl-C and start it again to see an election and the
member catching up.

![Dashboard after the leader was killed and started again](../../docs/images/cluster-dashboard.png)

Every member serves the same page, so it stays available on ports `20229` and `20239` when member 0 is down. It polls
each member's status, `http://localhost:202m9/status` (JSON). It is read-only and reachable from this machine only.

Then one admin client per user:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 501   # or USER_ID=501
```

A negotiation:

```text
[500] instrument-add AAA 10
< add instrument: SUCCESS
[500] rfq-create AAA 100 buy
< create RFQ 1: ok
< RFQ 1 created: BUY 100 AAA (expires at ... ms)       # both users see the broadcasts
[501] rfq-quote 1 99
< RFQ 1 quoted at 99 by user 501 (requester 500)
[500] rfq-counter 1 98
< RFQ 1 countered at 98
[501] rfq-accept 1
< RFQ 1 accepted at 98 by user 501 (requester 500, responder 501)
```

Type `help` in `rfq_admin` for every command, or [use curl](#use-curl). Type `snapshot` in the leader's `rfq_node` terminal to take a snapshot.
Each member keeps its files in `target/rfq-example/member-<id>`. Delete that directory to start from an empty state.

| Binary | Ports | Options |
|--------|-------|---------|
| `rfq_node <0-2>` | `202m0..202m4` for member `m` (ingress, consensus, log, catch-up, archive), TCP `202m9` (dashboard) | none |
| `rfq_admin` | ephemeral egress port, embedded media driver | `--user <id>` (or `USER_ID`), `--endpoints <id=host:port,...>` |
| `rfq_http` | TCP `20290`, ephemeral egress port, embedded media driver | `--endpoints <id=host:port,...>` |
| `rfq_backup` | `20241`, `20243` | none |
| `rfq_restore <0-2>` | none | none |
| `rfq_standby` | `20250..20254` | none |

The last three are for [backup and standby](#backup-and-standby).

## Use curl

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

A backup copies the cluster and keeps following it. New members can be built from it, and a standby can take over.

### Back up

With the three members [running](#run-it), in another terminal:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_backup
```

```text
backup: BackingUp source=0 (leader) term=0 log=512 snapshots=0
```

`log` is the position up to which the backup has the log. The backup is not a member: it does not vote and the cluster
does not wait for it. Stop the member it copies from, and it goes on with another one. Type `exit` to stop it; it
continues where it stopped when started again.

Type `snapshot` in the leader's terminal, and the backup has the snapshot within 10 seconds (`snapshots=2`: one of the
consensus module and one of the service).

### Build a new node from the backup

Cluster membership is fixed, as in Aeron 1.53. A new node either replaces a lost member, with its id and addresses, or
belongs to a new cluster. A fourth member cannot join the running three.

#### Replace a lost member

Say member 1 lost its disk:

```sh
# stop member 1 (Ctrl-C), then
rm -rf target/rfq-example/member-1
# type exit in the rfq_backup terminal, then
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_restore -- 1
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
```

The member starts from the backup and gets what is newer from the leader. Restore while the other two members run and
have a leader: the new member does not remember its votes, nor what it had acknowledged.

#### Start a new cluster

When all members are lost, restore each of them before starting any:

```sh
for m in 0 1 2; do
  cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_restore -- $m
done
```

Then start the three `rfq_node`. The cluster continues from the end of the backup. What was committed after that is lost.

`rfq_restore` refuses while the backup is running, and when the member still has data. The backup itself is not changed.

### Run a standby

`rfq_backup` only stores the log. `rfq_standby` also applies it to an RFQ service, so the state is ready when the cluster
is lost.

This is not a port. Aeron's Cluster Standby is a commercial product; this is a small design of our own on top of
`ClusterBackup`, in [`src/standby.rs`](src/standby.rs).

With the three members running:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_standby
```

```text
standby: BackingUp source=0 (follower) term=0 log=864 snapshots=0 | service at 864: 1 instruments, 1 rfqs
```

Type `rfqs` to list the RFQs it knows. To take over, stop all three members and type `promote`. The standby becomes the
only member of a new cluster, with everything it had copied. Clients connect to it by its address:

```sh
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_admin -- --user 500 --endpoints 0=localhost:20250
```

Before you rely on this design:

- **You decide when to promote.** The standby does not take over by itself, because it cannot tell a lost cluster from a
  lost network. If the old cluster still runs, there are two that no longer agree. `promote` refuses while the standby
  still receives the log.
- **The last commands may be missing.** The cluster does not wait for the standby.
- **One member has no failover.** To go back to three, stop the standby and build three members from its directory with
  `restore_member`.

### In your own code

- `aeron_cluster::node::ClusterBackup` runs a backup. `ClusterBackupConfig` says where the members are and how often to
  look for new snapshots.
- `aeron_cluster::node::restore_member(backup_dir, member_dir)` builds a member. Launch its `ClusterNode` with
  `fresh = false`; the default, `true`, deletes the directory first.
- `ClusterBackupConfig::events_listener` gets the copied log and snapshots as they arrive. The standby is such a
  listener.

[`src/backup.rs`](src/backup.rs), [`src/standby.rs`](src/standby.rs) and the binaries show them in use.

## Layout

| Path | Contents |
|------|----------|
| `schema/protocol-codecs.xml` | Upstream SBE schema, vendored as the test oracle |
| `release/` | Manifest for the release crates |
| `src/protocol/` | Hand-written codecs for the 28 messages at the schema's fixed offsets |
| `src/domain/` | `RfqEngine`: a pure, deterministic state machine that returns effects (reply, broadcast, timers) |
| `src/service.rs` | `RfqService`: the `ClusteredService` that decodes ingress, runs the engine and applies its effects |
| `src/snapshot.rs` | Snapshot format (`RFQSNAP1`) and restore validation |
| `src/admin.rs` | Command-line parsing and egress formatting for `rfq_admin` |
| `src/http_client.rs` | The client for `curl`: HTTP requests to cluster commands and back |
| `src/dashboard.rs`, `src/dashboard.html` | Cluster dashboard and member status over HTTP, with `std` only |
| `src/backup.rs`, `src/standby.rs` | Backups of the cluster, and the standby that can take over |
| `src/console.rs` | Commands typed into the terminal of `rfq_backup` and `rfq_standby` |
| `src/bin/` | `rfq_node`, `rfq_admin`, `rfq_http`, `rfq_backup`, `rfq_restore`, `rfq_standby` |

## Tests

```sh
cargo test --manifest-path examples/rfq/Cargo.toml
```

The tests cover:

- byte-level codec tests checked against the vendored schema;
- engine unit tests for every result code;
- `proptest` properties (at least 100 cases each) against an independent oracle, including round-trip, robustness,
  validation order, determinism and snapshot round-trip;
- service tests on a fake cluster;
- dashboard tests over HTTP;
- end-to-end tests on a real 3-member cluster: happy path, expiry, snapshot plus full restart, and leader failover;
- a standby that follows a real cluster and takes over.

`scripts/gate.sh` runs fmt, clippy and the tests for this example as well as the workspace.

## Differences from upstream

| Upstream | Here |
|----------|------|
| No snapshots | Full snapshot and restore |
| Disabling an instrument leaves its RFQs live | It cancels them (`RfqCanceledEvent`) |
| Counter/accept/reject price-setter checks are inverted or missing | Only the side that did not set the current price may counter, accept or reject |
| `RfqQuotedEvent` carries the rfq id as user ids | Carries the real requester and responder |
| Cancel does not validate the user | `UNKNOWN_USER` is checked first |
| Expiry timer stays armed after an RFQ ends | Cancelled on every terminal state |
| Instrument list in hash order | Ascending CUSIP |
| picocli/JLine REPL | Plain stdin REPL |

The full list with rationale is the table at the end of [`specs/rfq-example/requirements.md`](../../specs/rfq-example/requirements.md).
