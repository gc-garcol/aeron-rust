# Archive replication example

A backup replicates the recording of an archive host. A client reads the first 20 numbers from the host, leaves it, and
goes on from the backup with number 21: nothing is lost or repeated. It is a Rust version of the
[replication sample](https://aeron.io/docs/aeron-archive/replication-sample/) of the Aeron documentation
([upstream code](https://github.com/aeron-io/aeron-cookbook-code/tree/main/archive-replication)), and builds on the
[multi-host example](../archive-multi-host), whose host it uses unchanged.

```mermaid
flowchart LR
    H[archive-host<br>writes and records] -- replication --> B[archive-backup<br>records a copy]
    H -- "1 to 20" --> C[archive-client]
    B -- "from 21 on" --> C
```

## Run it

On three hosts, in Docker. In `examples/archive-replication`:

```sh
docker compose up --build
```

Or on this machine, in three terminals at the repository root:

```sh
cargo run --manifest-path examples/archive-replication/Cargo.toml --bin archive_host
cargo run --manifest-path examples/archive-replication/Cargo.toml --bin archive_backup
cargo run --manifest-path examples/archive-replication/Cargo.toml --bin archive_client
```

The client, after 20 seconds:

```text
client: received 19 from the Host
client: received 20 from the Host
client: leaves the host after 20, at position 1280
replaying recording 0 from position 1280 to 127.0.0.1:56738
client: received 21 from the Backup
client: received 22 from the Backup
```

| Variable | Default | Meaning |
|----------|---------|---------|
| `ARCHIVEHOST`, `CONTROLPORT` | `localhost`, `17000` | The archive host, and the UDP port on which its archive takes requests |
| `BACKUPHOST`, `BACKUPCONTROLPORT` | `localhost`, `17010` | The same for the backup |
| `THISHOST` | `localhost` | Name or address of the backup or the client itself, as the others reach it |
| `DATA` | `target/archive-replication` | Directory for the drivers and archives. Host and backup delete earlier recordings in it |

## How it works

- **The backup asks its own archive to replicate** ([`src/backup.rs`](src/backup.rs)): `AeronArchive::replicate` names the
  recording and the control channel of the other archive. The two archives do the rest, and the copy follows the
  recording for as long as it is written.
- **A position means the same in both copies.** The client remembers `Header::position` of the last message
  ([`src/client.rs`](src/client.rs)). That is where the next message starts, so it is the start position of the replay from
  the backup.
- **The backup may be behind.** The client waits until the backup has recorded up to its position before it asks for the
  replay.
- **The archive of the backup needs addresses that the host reaches**: `ArchiveContext::replication_channel` for the data
  and `replication_response_channel` for the answers. The default is `localhost`.

## Differences from upstream

- The replication channel uses any free port instead of port 17002, and there are no recording events (port 17001), as in
  the multi-host example.
- The client waits for a backup that is behind. Upstream asks for the replay at once.
- The client does not switch when it loses the host before number 20: it ends with an error.

## Tests

```sh
cargo test --manifest-path examples/archive-replication/Cargo.toml
```

runs all three on their own addresses and checks that the client gets every number once, from the right archive.
