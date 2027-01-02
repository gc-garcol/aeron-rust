#!/usr/bin/env bash
# Releases the workspace as version X.Y.Z: sets the version of every crate, points the docs at
# the new tag, moves the CHANGELOG's Unreleased notes under the version, runs the gate, then
# commits, tags `vX.Y.Z` and pushes. The tag triggers the GitHub Release workflow.
#
# Usage: scripts/release.sh X.Y.Z
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:-}"
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "usage: scripts/release.sh X.Y.Z" >&2
    exit 1
fi
tag="v$version"

[[ "$(git branch --show-current)" == "main" ]] || { echo "release from main" >&2; exit 1; }
[[ -z "$(git status --porcelain --untracked-files=no)" ]] || { echo "working tree not clean" >&2; exit 1; }
git fetch -q origin main
[[ "$(git rev-parse HEAD)" == "$(git rev-parse origin/main)" ]] || {
    echo "main is not in sync with origin/main" >&2
    exit 1
}
if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    echo "tag $tag already exists" >&2
    exit 1
fi

current=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
echo "==> $current -> $version"

# 1. Version of every crate (they inherit [workspace.package].version).
if [[ "$current" != "$version" ]]; then
    sed -i.bak "/^\[workspace.package\]/,/^\[/s/^version = \".*\"/version = \"$version\"/" Cargo.toml
    rm -f Cargo.toml.bak
    cargo update -q --workspace
fi

# 2. Docs point at the new tag.
for f in README.md docs/wiki/*.md; do
    sed -i.bak -E "s/tag = \"v[0-9]+\.[0-9]+\.[0-9]+\"/tag = \"$tag\"/g" "$f"
    rm -f "$f.bak"
done

# 3. CHANGELOG: Unreleased notes become this version's section.
if ! grep -q "^## \[$version\]" CHANGELOG.md; then
    today=$(date +%Y-%m-%d)
    awk -v v="$version" -v d="$today" '
        /^## \[Unreleased\]/ { print; print ""; print "## [" v "] - " d; next }
        { print }
    ' CHANGELOG.md > CHANGELOG.md.tmp && mv CHANGELOG.md.tmp CHANGELOG.md
    previous=$(git describe --tags --abbrev=0 2>/dev/null || true)
    sed -i.bak "s|^\[Unreleased\]: .*|[Unreleased]: https://github.com/gc-garcol/aeron-rust/compare/$tag...HEAD|" CHANGELOG.md
    if [[ -n "$previous" ]]; then
        link="[$version]: https://github.com/gc-garcol/aeron-rust/compare/$previous...$tag"
    else
        link="[$version]: https://github.com/gc-garcol/aeron-rust/releases/tag/$tag"
    fi
    awk -v l="$link" '/^\[Unreleased\]: / { print; print l; next } { print }' CHANGELOG.md > CHANGELOG.md.tmp
    mv CHANGELOG.md.tmp CHANGELOG.md
    rm -f CHANGELOG.md.bak
fi

# 4. Gate, commit, tag, push.
# (The gate's build writes the new version to the examples' Cargo.lock.)
scripts/gate.sh
git add -A Cargo.toml Cargo.lock examples/rfq/Cargo.lock examples/auction/Cargo.lock examples/archive-*/Cargo.lock examples/mdc/Cargo.lock README.md CHANGELOG.md docs/wiki
if ! git diff --cached --quiet; then
    git commit -q -m "Release $tag"
fi
git tag -a "$tag" -m "Release $tag"
git push -q origin main
git push -q origin "$tag"
echo "==> released $tag"
