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

if [[ "${1:-}" == "--interop" ]]; then
    step cargo test -p aeron-interop -- --ignored --test-threads=1
fi

echo "GATE PASSED"
