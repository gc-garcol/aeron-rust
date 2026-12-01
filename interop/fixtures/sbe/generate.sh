#!/usr/bin/env bash
# Regenerates the SBE fixtures in this directory with the upstream Java codecs (Req 16.1).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
version="$(sed -n 's/^version = "\(.*\)"/\1/p' "$root/reference-version.toml")"
jar="$root/target/upstream/aeron-all-$version.jar"
if [[ ! -f "$jar" ]]; then
    mkdir -p "$(dirname "$jar")"
    curl -sSfL -o "$jar" "https://repo1.maven.org/maven2/io/aeron/aeron-all/$version/aeron-all-$version.jar"
fi
java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp "$jar" "$here/SbeFixtureGenerator.java" "$here"
