#!/usr/bin/env bash
# The whole example on this machine: three members and the gateway. Ctrl-C stops them.
#
#   ./run.sh            http://localhost:20490
#   OTEL=0 ./run.sh     without exporting traces, metrics and logs (no docker compose needed)
#   STANDBY=1 ./run.sh  also the standby, http://localhost:20459/status
#   FRESH=1 ./run.sh    forgets the auctions of earlier runs
set -euo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"

if [[ "${OTEL:-1}" == 1 ]]; then
    export OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:20493}"
    export GRAFANA_URL="${GRAFANA_URL:-http://localhost:20491}"
fi
export AUCTION_DIR="$ROOT/target/auction-example"
if [[ "${FRESH:-0}" == 1 ]]; then
    rm -rf "$AUCTION_DIR"
fi

cargo build --release --bins
pids=()
stop() {
    trap - EXIT INT TERM
    kill "${pids[@]}" 2>/dev/null || true
    wait
}
trap stop EXIT INT TERM
for id in 0 1 2; do
    target/release/auction_node "$id" &
    pids+=($!)
done
if [[ "${STANDBY:-0}" == 1 ]]; then
    target/release/auction_standby &
    pids+=($!)
fi
target/release/auction_gateway &
pids+=($!)
wait
