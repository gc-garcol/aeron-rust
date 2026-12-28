# Backup example

Backs up the 3-member cluster of the [RFQ example](../rfq) and builds new members from the backup.

It always uses the crates in [`crates/`](../../crates) of this checkout: no release contains `ClusterBackup` yet.

| Binary | What it does | Files | Ports |
|--------|--------------|-------|-------|
| `rfq_backup` | Copies the cluster's log and snapshots and keeps following them | `target/rfq-example/backup` | `20241`, `20243` |
| `rfq_restore <0-2>` | Builds that member of the RFQ cluster from the backup | `target/rfq-example/member-<id>` | none |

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

## In your own code

- `aeron_cluster::node::ClusterBackup` runs a backup. `ClusterBackupConfig` says where the members are and how often to
  look for new snapshots.
- `aeron_cluster::node::restore_member(backup_dir, member_dir)` builds a member. Launch its `ClusterNode` with
  `fresh = false`; the default, `true`, deletes the directory first.

[`src/bin/`](src/bin) shows both.
