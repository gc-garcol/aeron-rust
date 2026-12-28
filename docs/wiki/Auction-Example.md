# Auction Example

Live auctions on a 3-member Aeron Cluster: list an item, bid on the items of others, and watch prices move on a trading
screen. It shows a cluster behind a web gateway, with traces, metrics and logs, a backup, a standby and a benchmark.

![The trading screen](https://raw.githubusercontent.com/gc-garcol/aeron-rust/main/docs/images/auction.png)

Source and full documentation: [`examples/auction`](https://github.com/gc-garcol/aeron-rust/tree/main/examples/auction).

## Run it

In `examples/auction`, everything in Docker:

```sh
docker compose --profile app up -d --build
```

Or the programs on this machine, and only the observability stack in Docker:

```sh
docker compose up -d
./run.sh
```

| Address | What |
|---------|------|
| `localhost:20490` | The auctions |
| `localhost:20491` | Grafana: dashboard, traces and logs |
| `localhost:20419` | Cluster dashboard |

`k6 run k6/market.js` adds some traders. There is no login: keep the ports on localhost.

## How it is built

```mermaid
flowchart LR
    B[Browsers] -- HTTP, WebSocket --> G[auction_gateway]
    G -- ingress --> N0[auction_node 0]
    N0 -- log --> N1[auction_node 1]
    N0 -- log --> N2[auction_node 2]
    N0 -. copies the log .-> K[auction_backup]
    N0 -. copies the log .-> S[auction_standby]
```

- The rules are a state machine without I/O. Bids are ordered by the cluster log, and auctions end on cluster timers.
- The gateway has one cluster session. It keeps a copy of the auctions for reading and sends every change to the pages.
- Messages to clients are best effort, so every change has a number. When one is missing, or the leader changes, the
  gateway loads the state again.

## Traces, metrics and logs

The gateway puts the W3C trace context into the command, and the cluster log carries it to every member. One trace shows
the HTTP request, the round trip through the cluster, and the command being applied on each member and the standby.

![Trace of one command](https://raw.githubusercontent.com/gc-garcol/aeron-rust/main/docs/images/auction-trace.png)

All programs send OpenTelemetry to a collector, which passes it to Tempo, Prometheus and Loki. Grafana shows them:

![Grafana](https://raw.githubusercontent.com/gc-garcol/aeron-rust/main/docs/images/auction-grafana.png)

## Backup, standby and benchmark

The [example README](https://github.com/gc-garcol/aeron-rust/tree/main/examples/auction#readme) shows how to stop the
leader, let the standby take over after the loss of the cluster, build members from the backup, and run the k6 benchmark
with its results. See also the [[Cluster Guide]].
