#!/usr/bin/env bash
set -euo pipefail

# Build committed snapshots without switching branches or touching local changes.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
if (( $# == 0 )); then
  set -- master HEAD
fi
versions=()
for ref in "$@"; do
  sha=$(git rev-parse --verify --end-of-options "$ref^{commit}")
  version=${ref##*/}
  version=${version#crl-release-}
  src="$tmp/src-${#versions[@]}"
  mkdir "$src"
  git archive "$sha" | tar -x -C "$src"
  binary="$tmp/meta.$sha.test"
  echo "Building $version ($sha)"
  if [[ "$version" == "24.1" ]]; then
    GOTOOLCHAIN=go1.22.12 "${GO:-go}" test -C "$src" -c -o "$binary" ./internal/metamorphic
  else
    "${GO:-go}" test -C "$src" -c -o "$binary" ./internal/metamorphic
  fi
  versions+=(-version "$version,$sha,$binary")
done

runner=()
if [[ -n "${STRESS:-}" ]]; then
  runner=(stress -p 1)
fi
"${runner[@]}" "${GO:-go}" test ./internal/metamorphic/crossversion \
  -test.v -test.timeout "${TIMEOUT:-30m}" -test.run 'TestMetaCrossVersion$' \
  -args -seed "${SEED:-0}" -factor "${FACTOR:-10}" -artifacts ./artifacts "${versions[@]}"
