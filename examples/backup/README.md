# Backup example

Backs up the 3-member cluster of the [RFQ example](../rfq), builds new members from the backup, and runs a standby that
can take over.

It always uses the crates in [`crates/`](../../crates) of this checkout: no release contains `ClusterBackup` yet.

| Binary | What it does | Files | Ports |
|--------|--------------|-------|-------|
| `rfq_backup` | Copies the cluster's log and snapshots and keeps following them | `target/rfq-example/backup` | `20241`, `20243` |
| `rfq_restore <0-2>` | Builds that member of the RFQ cluster from the backup | `target/rfq-example/member-<id>` | none |
| `rfq_standby` | A backup that also runs the RFQ service, and can take over | `target/rfq-example/standby` | `20250` to `20254` |

Run everything from the repository root, on one machine.

## Back up

Start the three members as the [RFQ example](../rfq#run-it) describes, then in another terminal:

```sh
cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_backup
```

```text
backup: BackingUp source=0 (leader) term=0 log=512 snapshots=0
```

`log` is the position up to which the backup has the log. The backup is not a member: it does not vote and the cluster
does not wait for it. Stop the member it copies from, and it goes on with another one. Type `exit` to stop it; it
continues where it stopped when started again.

Type `snapshot` in the leader's terminal, and the backup has the snapshot within 10 seconds (`snapshots=2`: one of the
consensus module and one of the service).

## Build a new node from the backup

Cluster membership is fixed, as in Aeron 1.53. A new node either replaces a lost member, with its id and addresses, or
belongs to a new cluster. A fourth member cannot join the running three.

### Replace a lost member

Say member 1 lost its disk:

```sh
# stop member 1 (Ctrl-C), then
rm -rf target/rfq-example/member-1
# type exit in the rfq_backup terminal, then
cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_restore -- 1
cargo run --manifest-path examples/rfq/Cargo.toml --bin rfq_node -- 1
```

The member starts from the backup and gets what is newer from the leader. Restore while the other two members run and
have a leader: the new member does not remember its votes, nor what it had acknowledged.

### Start a new cluster

When all members are lost, restore each of them before starting any:

```sh
for m in 0 1 2; do
  cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_restore -- $m
done
```

Then start the three `rfq_node`. The cluster continues from the end of the backup. What was committed after that is lost.

`rfq_restore` refuses while the backup is running, and when the member still has data. The backup itself is not changed.

## Run a standby

`rfq_backup` only stores the log. `rfq_standby` also applies it to an RFQ service, so the state is ready when the cluster
is lost.

This is not a port. Aeron's Cluster Standby is a commercial product; this is a small design of our own on top of
`ClusterBackup`, in [`src/standby.rs`](src/standby.rs).

With the three members running:

```sh
cargo run --manifest-path examples/backup/Cargo.toml --bin rfq_standby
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

## In your own code

- `aeron_cluster::node::ClusterBackup` runs a backup. `ClusterBackupConfig` says where the members are and how often to
  look for new snapshots.
- `aeron_cluster::node::restore_member(backup_dir, member_dir)` builds a member. Launch its `ClusterNode` with
  `fresh = false`; the default, `true`, deletes the directory first.

- `ClusterBackupConfig::events_listener` gets the copied log and snapshots as they arrive. The standby is such a
  listener.

[`src/bin/`](src/bin) and [`src/standby.rs`](src/standby.rs) show them in use.
