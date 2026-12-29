# Archive multi-host example

One host writes a stream and records it in its archive. A client on another host finds the recording and has it replayed
to itself: from the start, and then on as the host records more. It is a Rust version of the
[multi-host sample](https://aeron.io/docs/aeron-archive/multi-host-sample/) of the Aeron documentation
([upstream code](https://github.com/aeron-io/aeron-cookbook-code/tree/main/archive-multi-host)).

```mermaid
flowchart LR
    subgraph archive-host
        P[Publication<br>aeron:ipc, stream 100] --> A[Archive]
    end
    subgraph archive-client
        C[Archive client]
        S[Subscription<br>UDP, stream 200]
    end
    C -- "requests, port 17000" --> A
    A -- "answers, any free port" --> C
    A -- "replay, any free port" --> S
```

## Run it

On two hosts, in Docker. In `examples/archive-multi-host`:

```sh
docker compose up --build
```

Or on this machine, in two terminals at the repository root:

```sh
cargo run --manifest-path examples/archive-multi-host/Cargo.toml --bin archive_host
cargo run --manifest-path examples/archive-multi-host/Cargo.toml --bin archive_client
```

```text
host: recording 0 started
host: appended 1, recorded up to position 64
client: connected to the archive on localhost:17000
replaying recording 0 from position 0 to 127.0.0.1:53542
client: received 1
host: appended 2, recorded up to position 128
client: received 2
```

Start the client later, and it still gets every number from 1 on. Start it first, and it waits for the host.

| Variable | Default | Meaning |
|----------|---------|---------|
| `ARCHIVEHOST` | `localhost` | Name or address of the archive host |
| `CONTROLPORT` | `17000` | UDP port on which the archive takes requests |
| `THISHOST` | `localhost` | Name or address of the client, as the archive host reaches it |
| `DATA` | `target/archive-multi-host` | Directory for the driver and the archive. The host deletes earlier recordings in it |

## What matters with two hosts

- **The archive listens on an address of its host.** `ArchiveContext::control_channel` names it, not `localhost`
  ([`src/host.rs`](src/host.rs)).
- **The archive sends to the client.** Answers and replays go to channels that the client chooses, so they name the address
  of the client. With port 0 the driver picks a free port ([`src/remote.rs`](src/remote.rs)):
  - `AeronArchive::connect` tells the archive the port for its answers;
  - for a replay, subscribe first, then pass the port of `Subscription::resolved_endpoint` to `start_replay`.
- **Firewalls** must let UDP through in both directions.

## Differences from upstream

- The archive of this project does not publish recording events, so there is no port 17001. The host shows its progress
  with recording signals and the recording position.
- The client ends with an error when the replay ends, for example because the host stopped.

## Tests

```sh
cargo test --manifest-path examples/archive-multi-host/Cargo.toml
```

runs the host and the client on two addresses and checks that no number is lost, repeated or out of order.
