# Auction example

Live auctions on a 3-member Aeron Cluster: list an item, bid on the items of others, and watch prices move on a trading
screen. With distributed traces, metrics and logs, a backup and a standby, and a k6 benchmark.

![The trading screen](../../docs/images/auction.png)

```text
browsers ── HTTP, WebSocket ── auction_gateway ── ingress ─> Aeron Cluster: auction_node 0, 1, 2
                                               <─ egress ──        │
                                                                   │ log, from any member
                                                                   ├──> auction_backup
                                                                   └──> auction_standby
every program ── OTLP ── OpenTelemetry Collector ──┬── Tempo       traces
                                                   ├── Prometheus  metrics
                                                   └── Loki        logs ── all shown in Grafana
```

## Run it

Everything in Docker, from this directory:

```sh
docker compose --profile app up -d --build
```

Or the programs on this machine, which is faster, and only the observability stack in Docker:

```sh
docker compose up -d
./run.sh                # OTEL=0 ./run.sh runs without Docker; STANDBY=1 adds the standby
```

The two use the same ports, so run one at a time. The auctions are kept; to start over, use `FRESH=1 ./run.sh`, or
`docker compose --profile app --profile standby down -v`, which also deletes the metrics, traces and logs.

| Address | What |
|---------|------|
| <http://localhost:20490> | The auctions |
| <http://localhost:20491> | Grafana: dashboard, traces and logs |
| <http://localhost:20419> | [Cluster dashboard](../../crates/aeron-cluster-dashboard), also on `20429` and `20439`. Shows the backup and the standby while they run |
| <http://localhost:20492> | Prometheus |

For a market with some traders in it, install [k6](https://k6.io) and run:

```sh
k6 run k6/market.js
```

Then choose a name, list an item, and bid. To bid against yourself, open a private window with another name.

**There is no login.** The caller says who it is, and Grafana lets everybody in. All ports are on localhost only; keep it
that way.

## Rules

- A bid is at least the start price, then at least one step above the leading bid.
- Sellers cannot bid on their own items. They can cancel while there is no bid.
- A bid in the last 10 seconds moves the end to 10 seconds after the bid.
- The end is a cluster timer. The highest bid wins.

There may be 1,000 open auctions. The latest 50 bids of each and the last 500 ended auctions are kept.

## API

Amounts are cents.

```sh
curl localhost:20490/api/auctions -H 'Content-Type: application/json' \
  -d '{"seller":"sam","title":"Camera","category":"electronics","start_price":10000,"min_increment":500,"duration_secs":300}'
curl localhost:20490/api/auctions/1/bids -H 'Content-Type: application/json' -d '{"bidder":"bea","amount":10000}'
curl localhost:20490/api/auctions/1
```

| Request | Answer |
|---------|--------|
| `GET /api/auctions` | All auctions |
| `POST /api/auctions` | Lists an item |
| `GET /api/auctions/<id>` | One auction with its bids |
| `POST /api/auctions/<id>/bids` | Bids |
| `POST /api/auctions/<id>/cancel` with `{"user":"sam"}` | Cancels |
| `GET /api/health` | `200` when connected to the cluster, else `503` |
| `GET /ws` | WebSocket: all auctions, then every change |

A refused command answers `4xx` with `error` and `message`, and with `min_next_bid` when the bid was too low. `504` means
no reply within 5 seconds, e.g. during an election: the command may still have been taken. Sending the same bid again is
safe, as it is too low if the first one counted.

## Traces, metrics and logs

![One command in the gateway, the members and the standby](../../docs/images/auction-trace.png)

The gateway puts the W3C trace context into the command. The cluster log carries it to every member, so one trace shows
the HTTP request, the round trip through the cluster, and the command being applied on each member and the standby.
After a bid, *View trace* in the page opens it. Followers apply a command when they learn that it is committed, which with
little traffic is some time after the reply.

Telemetry stays outside of the replicated state, and a member that replays its log after a restart does not send it again.

- **Traces**: every request, unless its `traceparent` says otherwise. The usual `OTEL_TRACES_SAMPLER` works too.
- **Logs**: the commands that are traced, ended auctions, elections. Grafana links them to their traces and back.
- **Metrics**: latency and outcome of commands, time to apply them, log positions, leader, how far the standby is behind.

![Grafana after a benchmark and the loss of the leader](../../docs/images/auction-grafana.png)

## Break it

With Docker (`docker compose --profile app kill node1`) or `./run.sh` (`pkill -9 -f 'auction_node 1'`), stop the leader,
which the page names at the top. Another member takes over in a few seconds. Start the member again:

```sh
docker compose --profile app up -d node1
# or
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:20493 AUCTION_DIR=../../target/auction-example target/release/auction_node 1
```

## Backup and standby

`auction_backup` copies the log and the snapshots. `auction_standby` also applies them, so it can take over. Neither
votes, and the cluster does not wait for them: what was committed just before a disaster may be missing. The standby is a
design of this project, not a port; see the [RFQ example](../rfq#run-a-standby), which also explains the limits.

### Take over with the standby

```sh
docker compose --profile app --profile standby up -d      # or: STANDBY=1 ./run.sh
curl localhost:20459/status

docker compose --profile app kill node0 node1 node2       # or: pkill -9 -f auction_node
curl -X POST localhost:20459/promote
```

The gateway notices and connects to the standby within about 15 seconds; open pages go on by themselves. `promote`
refuses while the standby still receives the log. **You decide when to promote**: the standby cannot tell a lost cluster
from a lost network. After it, do not start the old members again: there would be two clusters that no longer agree.
Start over to try again.

### Build members from the backup

From the repository root, with the members on this machine (`cargo build --release` in this directory first):

```sh
PATH="$PWD/examples/auction/target/release:$PATH"
auction_backup                                  # leave it running next to the cluster

# member 1 lost its disk: stop it and auction_backup, then
rm -rf target/auction-example/member-1
auction_restore 1
auction_node 1
```

When all members are lost, restore all three before starting any. `auction_restore` refuses while the backup runs or the
member still has data.

## Benchmark

```sh
k6 run k6/bids.js                                    # 1,000 bids/s for 30 s, 100 auctions, 20 viewers
k6 run -e RATE=4000 -e DURATION=60s k6/bids.js
```

To see it in Grafana too:

```sh
K6_PROMETHEUS_RW_SERVER_URL=http://localhost:20492/api/v1/write K6_PROMETHEUS_RW_TREND_STATS="p(50),p(95),p(99)" \
  k6 run -o experimental-prometheus-rw k6/bids.js
```

`./run.sh` with the standby, telemetry on, and k6, all on one Apple M4 (10 cores), 20 s per rate, 1% of the bids traced:

| Bids/s | Accepted | Median | p95 | p99 | No answer |
|-------:|---------:|-------:|----:|----:|----------:|
| 1,000 | 100.00% | 1.1 ms | 1.8 ms | 4.4 ms | 0 |
| 4,000 | 99.99% | 1.0 ms | 3.8 ms | 15.1 ms | 0 |
| 8,000 | 98.90% | 1.4 ms | 18.9 ms | 33.7 ms | 0 |

The time is that of the whole HTTP request; an accepted bid is on a majority of the members by then. Refused bids were
overtaken by a higher one. This is one short run per rate on a shared machine, so take it as an order of magnitude.
With macOS in Low Power Mode the median was 2.6 to 4.5 ms, and in Docker Desktop 8.5 ms at 500 bids/s.

Every member keeps about two thirds of a core busy even without load, because its media driver polls.

## How it is built

| File | What |
|------|------|
| [`src/domain.rs`](src/domain.rs) | The rules: a state machine without I/O |
| [`src/protocol.rs`](src/protocol.rs) | Messages, with the trace context |
| [`src/service.rs`](src/service.rs), [`src/snapshot.rs`](src/snapshot.rs) | The clustered service and its snapshot |
| [`src/gateway/`](src/gateway) | HTTP and WebSocket, one cluster session, and a copy of the auctions for reading |
| [`src/standby.rs`](src/standby.rs) | The standby |
| [`src/telemetry.rs`](src/telemetry.rs) | OpenTelemetry |
| [`web/`](web) | The page, without a build step |
| [`observability/`](observability) | Collector, Tempo, Loki, Prometheus and Grafana |

Messages to clients are best effort in Aeron Cluster, so every change has a number. When the gateway misses one, or the
leader changes, it loads the state again. It also asks for the last number every second: when the last change is the one
that is missing, no later one shows the gap. This adds one small message per second to the cluster log.
