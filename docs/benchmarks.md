# Benchmarks

Latency and throughput of the Rust implementation: IPC, UDP and a 3-member cluster. The numbers below are from one small
cloud host. They show what to expect there and how settings compare, not the best the code can do. They are not compared
with the C and Java implementations yet.

## Run it

```sh
cargo bench -p aeron-benches --bench suite -- --label my-host --runs 5 --seconds 5   # about 20 minutes
```

Leave the host idle meanwhile. The results go to `benches/results/my-host`: `report.md` with all tables, `runs.csv` with
every run, `histograms.csv` with the latency distributions, and `environment.txt`. `--only ipc`, `udp` or `cluster` runs
a part.

## Method

- **Processes.** The client, its media driver, the process that answers and each cluster member are separate processes. A
  member runs its own driver and archive.
- **One client loop** measures all of them, so the layers can be compared.
- **Latency** is the round trip. `ping-pong` sends the next message after the echo of the last one. `rate-N` sends `N`
  messages per second whether or not echoes return, and measures from the time each message was due, so a stall counts
  for every message it delays (no coordinated omission).
- **Throughput** of IPC and UDP is one way, until the receiver confirms that it got every message. For the cluster it is
  commands echoed per second with up to 256 on their way; latency is then mostly queueing.
- **Runs.** Every scenario runs 5 times for 5 seconds, after a warmup. All scenarios run once before any runs again.
  Tables show the median and the range of the runs, never the best one.
- **Cluster.** A command is replicated to and recorded by the members and committed before the service echoes it.
  Recordings are not forced to disk (`file_sync_level` 0, as upstream by default).

## Results

Intel Xeon at 2.60 GHz, 4 virtual CPUs, 15 GB, Linux 6.18, Rust 1.100.1, commit `0a9f3e4`, on 2026-12-29. Microseconds.
[Full report](../benches/results/cloud-4vcpu/report.md), with 288 and 1344 bytes and more percentiles.

### IPC and UDP, 32 bytes

| | Messages/s | p50 | p99 | p99.9 |
|---|--:|--:|--:|--:|
| IPC ping-pong | 2,872,805 (2,279,690-2,902,012) | 0.29 (0.29-0.34) | 0.40 (0.39-0.50) | 3.79 (3.30-4.56) |
| IPC at 100,000/s | 100,000 | 0.37 (0.24-0.38) | 19.7 (14.7-22.7) | 322 (46.3-671) |
| IPC one way | 45,452,439 (41,174,060-46,527,522) | | | |
| UDP ping-pong | 193,366 (151,484-197,090) | 4.68 (4.60-5.64) | 12.9 (12.0-22.7) | 30.6 (27.7-40.9) |
| UDP at 100,000/s | 100,000 | 5.05 (4.93-5.19) | 33.7 (30.1-36.6) | 359 (95.8-552) |
| UDP one way | 6,223,994 (6,131,258-6,595,454) | | | |

UDP goes through the loopback interface of one host: there is no network in these numbers.

### Cluster, 32-byte commands

| Commands/s | Default p50 | Default p99 | Low-latency p50 | Low-latency p99 |
|--:|--:|--:|--:|--:|
| 1,000 | 957 (939-1,015) | 1,359 (1,342-1,551) | 95.7 (77.7-108) | 184 (148-260) |
| 10,000 | 859 (845-940) | 1,313 (1,277-1,671) | 66.5 (59.1-82.0) | 155 (131-375) |
| 50,000 | 738 (725-772) | 1,167 (1,125-1,231) | 109 (90.9-132) | 212 (192-331) |
| 100,000 | 817 (779-950) | 1,420 (1,242-1,983) | 111 (99.4-207) | 321 (217-1,656) |
| 150,000 | 869 (805-1,017) | 1,853 (1,628-19,932) | 141 (124-240) | 697 (516-1,212) |

| | Default | Low-latency |
|---|--:|--:|
| Ping-pong, commands/s | 1,107 (1,099-1,138) | 14,946 (9,438-16,822) |
| Throughput, 32 bytes, commands/s | 222,508 (191,660-225,424) | 515,195 (377,057-585,984) |
| Throughput, 1024 bytes, commands/s | 63,660 (42,106-69,165) | 67,766 (56,696-71,028) |
| CPUs used by the three members | 1.1 to 2.2 | 3.1 to 3.4 |

By default the threads of a member sleep when they find no work, which is most of the latency of a command. The
low-latency settings yield instead, and give the driver of the member larger buffers:

```rust
config.idle_sleep = Duration::ZERO;
config.archive_idle_sleep = Duration::ZERO;
config.driver_properties = vec![
    ("aeron.shared.idle.strategy".into(), "yield".into()),
    ("aeron.term.buffer.length".into(), "1m".into()),
    ("aeron.ipc.term.buffer.length".into(), "1m".into()),
];
```

They keep three threads per member busy all the time, so use them where a member has cores to itself.

## Limits

- **Four virtual CPUs for everything.** The low-latency cluster has more busy threads than CPUs, so they wait for each
  other. Percentiles from p99.9 up probably show the scheduler and other load on the host more than the code, and vary a
  lot between runs.
- **One host.** A real cluster has a network between its members, and no contention for CPUs between them.
- **Large commands** (1024 bytes) reach about 65,000 per second with either setting, so something other than sleeping
  limits them. This is not analysed yet.
- Threads are not pinned to CPUs.

## Earlier results

These were measured with the older `cluster` benchmark, which runs the client and all members in one process with the
default settings, so they do not compare with the tables above.

Results on an Apple M4 (10 cores, 16 GB, macOS 27.2.1, Rust 1.100.1) with 32-byte commands, on 2026-12-29. Each column
is the median run, with the range of all runs in brackets:

| | `throughput --window 256` | `rate --rate 100000` |
|---|--:|--:|
| Runs x commands | 5 x 100,000 | 3 x 10,000,000 |
| Commands per second | **184,555** (173,235 to 192,021) | 100,000 (the offered load) |
| Payload | 5.9 MB/s | 3.2 MB/s |
| Mean latency | 1.39 ms (1.33 to 1.48) | 1.01 ms (0.91 to 1.22) |
| Standard deviation | 0.17 ms (0.12 to 0.24) | 1.64 ms (0.84 to 2.72) |
| p50 | 1.36 ms (1.32 to 1.42) | **0.86 ms** (0.85 to 0.88) |
| p99 | 1.85 ms (1.68 to 2.22) | 2.87 ms (1.50 to 13.13) |
| p99.9 | 3.22 ms (1.88 to 3.22) | 27.19 ms (18.85 to 41.30) |
| p99.99 | 3.56 ms (1.95 to 3.56) | 35.84 ms (25.13 to 54.31) |
| p99.99999 | too few commands | 38.33 ms (29.54 to 56.51) |
| Maximum | 3.56 ms (2.00 to 3.56) | 38.34 ms (29.55 to 56.52) |
