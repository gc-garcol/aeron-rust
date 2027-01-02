# Multi-Destination-Cast example

One publication reaches any number of subscribers over UDP unicast: the media driver of the publisher sends a copy to
each. It works where the network has no UDP multicast, as in most clouds. It is a Rust version of the
[Multi-Destination-Cast sample](https://aeron.io/docs/aeron/multi-destination-cast/) of the Aeron documentation
([upstream code](https://github.com/aeron-io/aeron-cookbook-code/tree/main/aeron-mdc)).

```mermaid
flowchart LR
    S1[mdc-subscriber-1] -. "I am here<br>port 13000" .-> P[mdc-publisher]
    S2[mdc-subscriber-2] -. "I am here<br>port 13000" .-> P
    P -- "data" --> S1
    P -- "data" --> S2
```

## Run it

On three hosts, in Docker. In `examples/mdc`:

```sh
docker compose up --build
```

Or on this machine, each in its own terminal at the repository root. Every subscriber needs its own name:

```sh
cargo run --manifest-path examples/mdc/Cargo.toml --bin publisher
cargo run --manifest-path examples/mdc/Cargo.toml --bin subscriber -- 1
cargo run --manifest-path examples/mdc/Cargo.toml --bin subscriber -- 2
```

```text
publisher: waiting for subscribers
publisher: appended 1
subscriber 1: received 1
publisher: appended 2
subscriber 1: received 2
subscriber 2: received 2
```

| Variable | Default | Meaning |
|----------|---------|---------|
| `MDCHOST`, `CONTROLPORT` | `localhost`, `13000` | The publisher, and its UDP port that subscribers contact |
| `THISHOST` | `localhost` | Name or address of a subscriber, as the publisher reaches it |
| `FC` | none | Flow control of the publisher, such as `min,g:/2` |
| `GTAG` | none | Group of a subscriber, for `tagged` flow control |
| `DESTINATIONS` | none | Makes the publisher manual: `host:port` of each subscriber, separated by commas |
| `ENDPOINTPORT` | none | Makes a subscriber wait on this port for a manual publisher |
| `DATA` | `target/mdc` | Directory for the files of the media drivers |

## Dynamic or manual

The channels are in [`src/lib.rs`](src/lib.rs).

| | Publication | Subscription |
|---|-------------|--------------|
| Dynamic | `aeron:udp?control-mode=dynamic\|control=PUBLISHER:13000` | `aeron:udp?endpoint=SUBSCRIBER:0\|control=PUBLISHER:13000\|control-mode=dynamic` |
| Manual | `aeron:udp?control-mode=manual` | `aeron:udp?endpoint=SUBSCRIBER:13001` |

- **Dynamic**: subscribers know the publisher and add themselves. Only the publisher needs a fixed port. A
  subscriber that is silent for 5 seconds is removed.
- **Manual**: the publisher knows the subscribers, and adds and removes them with `Aeron::add_destination` and
  `remove_destination` ([`src/publisher.rs`](src/publisher.rs)).

To try manual on this machine:

```sh
ENDPOINTPORT=13001 cargo run --manifest-path examples/mdc/Cargo.toml --bin subscriber -- 1
ENDPOINTPORT=13002 cargo run --manifest-path examples/mdc/Cargo.toml --bin subscriber -- 2
DESTINATIONS=localhost:13001,localhost:13002 cargo run --manifest-path examples/mdc/Cargo.toml --bin publisher
```

## Who sets the pace

| `FC` | The publisher goes as fast as |
|------|-------------------------------|
| `max`, the default | The fastest subscriber. Slower ones can lose messages |
| `min` | The slowest subscriber, so a stuck one holds up all |
| `tagged,g:101` | The slowest of the subscribers with `GTAG=101`. Others can lose messages |

`min,g:/2` and `tagged,g:101/2` also make the publisher wait until two such subscribers are connected.

## Good to know

- **A subscriber starts where the stream is when it connects.** To get earlier messages too, record the stream: see the
  [archive example](../archive-multi-host).
- **The publisher sends one copy per subscriber**, so its network traffic grows with their number. UDP multicast sends one
  copy for all.

## Differences from upstream

- The publisher waits while nobody is connected, so the first subscriber gets number 1. Upstream counts on and those
  numbers are lost.
- Subscribers take any free port, as on the documentation page. The upstream code uses port 12001.
- Manual destinations and the settings for flow control are additions.

## Tests

```sh
cargo test --manifest-path examples/mdc/Cargo.toml
```

runs a publisher and up to three subscribers, each with its own media driver. It checks dynamic and manual destinations,
subscribers that join later, the number of copies sent, and `min` and `tagged` flow control.
