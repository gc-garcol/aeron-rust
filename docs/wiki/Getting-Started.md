# Getting Started

## Add the crates

The crates are published from GitHub, not crates.io. Pin them to a release tag
([releases](https://github.com/gc-garcol/aeron-rust/releases)); all crates share one version.

```toml
[dependencies]
aeron-driver = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.0" }
aeron-client = { git = "https://github.com/gc-garcol/aeron-rust", tag = "v0.2.0" }
```

Requires Rust `1.100.1` or newer.

| You want to | Depend on |
|-------------|-----------|
| Publish/subscribe (needs a media driver) | `aeron-client`, plus `aeron-driver` to embed the driver |
| Record and replay streams | `aeron-archive` (server), `aeron-archive-client` |
| Run a replicated service | `aeron-cluster` |
| Send requests to a cluster | `aeron-cluster-client` |

Use `branch = "main"` instead of `tag` to follow unreleased changes, or `rev = "<sha>"` for a commit.

## Run a media driver

Every Aeron client talks to a media driver through a shared directory. Embed one in the process, or
run the Java/C driver; they are interchangeable.

```rust
use aeron_driver::config::prop;
use aeron_driver::{DriverConfig, MediaDriver, Properties};

let mut props = Properties::new();
props
    .set(prop::AERON_DIR, "/dev/shm/aeron-app")
    .set(prop::DIR_DELETE_ON_START, "true")
    .set(prop::THREADING_MODE, "SHARED");
let driver = MediaDriver::launch(DriverConfig::from_properties(&props)?)?;
```

## Publish and subscribe

```rust
use aeron_client::{Aeron, Context};

let aeron = Aeron::connect(Context::new("/dev/shm/aeron-app"))?;
let publication = aeron.add_publication("aeron:udp?endpoint=localhost:40123", 1001)?;
let subscription = aeron.add_subscription("aeron:udp?endpoint=localhost:40123", 1001)?;

let result = publication.offer(b"hello")?;           // OfferResult::Position(_) on success
subscription.poll(|bytes, _header| println!("{bytes:?}"), 10);
```

`offer` never blocks: retry on `BackPressured`, `NotConnected` or `AdminAction`. Messages larger than
the MTU are fragmented; reassemble them with `FragmentAssembler`.
