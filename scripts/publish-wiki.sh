#!/usr/bin/env bash
# Publishes docs/wiki/ to the repository's GitHub wiki.
# The wiki's git repository exists once a first page was created on github.com.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git clone -q https://github.com/gc-garcol/aeron-rust.wiki.git "$work/wiki"
rm -f "$work"/wiki/*.md
cp docs/wiki/*.md "$work/wiki/"
cd "$work/wiki"
git add -A
if git diff --cached --quiet; then
    echo "wiki up to date"
    exit 0
fi
git commit -q -m "Update from docs/wiki ($(git -C "$OLDPWD" rev-parse --short HEAD))"
git push -q origin HEAD
echo "wiki published"
