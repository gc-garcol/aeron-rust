#!/usr/bin/env bash
# Definition-of-Done gate for every task (specs/aeron-rust-port/tasks.md): the same steps as
# the CI `check` job. Exits non-zero on the first failing step.
#
# Usage: scripts/gate.sh [--interop]
#   --interop  also run the ignored upstream interop suite (tasks touching interop/).
set -euo pipefail
cd "$(dirname "$0")/.."

step() {
    echo "==> $*"
    if ! "$@"; then
        echo "GATE FAILED: $*" >&2
        exit 1
    fi
}

step cargo fmt --all --check
step cargo clippy --workspace --all-targets -- -D warnings
step cargo build --workspace
step cargo test --workspace

# RFQ example: a standalone project on the crates of this checkout (specs/rfq-example, Req 1.5).
RFQ=examples/rfq/Cargo.toml
step cargo fmt --manifest-path "$RFQ" --all --check
step cargo clippy --manifest-path "$RFQ" --all-targets -- -D warnings
step cargo build --manifest-path "$RFQ"
step cargo test --manifest-path "$RFQ"
# The same example on the published release crates.
step cargo test --manifest-path examples/rfq/release/Cargo.toml

# Backup example: the same steps, on the RFQ example and the crates of this checkout.
BACKUP=examples/backup/Cargo.toml
step cargo fmt --manifest-path "$BACKUP" --check
step cargo clippy --manifest-path "$BACKUP" --all-targets -- -D warnings
step cargo build --manifest-path "$BACKUP"
step cargo test --manifest-path "$BACKUP"

# Auction example: the same steps, on the crates of this checkout.
AUCTION=examples/auction/Cargo.toml
step cargo fmt --manifest-path "$AUCTION" --check
step cargo clippy --manifest-path "$AUCTION" --all-targets -- -D warnings
step cargo build --manifest-path "$AUCTION"
step cargo test --manifest-path "$AUCTION"

if [[ "${1:-}" == "--interop" ]]; then
    step cargo test -p aeron-interop -- --ignored --test-threads=1
fi

echo "GATE PASSED"
