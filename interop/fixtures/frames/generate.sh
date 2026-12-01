#!/usr/bin/env bash
# Regenerates the frame fixtures in this directory using upstream Aeron (Req 5.9).
# Requires Java 11+ and network access to Maven Central on first run.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
version="$(sed -n 's/^version = "\(.*\)"/\1/p' "$root/reference-version.toml")"
cache="$root/target/upstream"
jar="$cache/aeron-all-$version.jar"

if [[ ! -f "$jar" ]]; then
    mkdir -p "$cache"
    curl -sSfL -o "$jar" "https://repo1.maven.org/maven2/io/aeron/aeron-all/$version/aeron-all-$version.jar"
fi

java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp "$jar" "$here/FrameFixtureGenerator.java" "$here"
