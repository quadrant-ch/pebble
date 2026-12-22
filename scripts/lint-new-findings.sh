#!/usr/bin/env bash
# Report lint findings that the working tree introduces relative to a base
# revision. Both revisions are checked with the same tools and the working
# tree's lint profile, and findings are matched by rule, file, message and
# source line, so moved code does not produce new findings.
#
# Usage: scripts/lint-new-findings.sh [BASE]
#
# BASE defaults to $LINT_BASE, then to the merge base with origin/dev. Reports
# are kept in $LINT_REPORT_DIR, or in a new temporary directory. The complexity
# audit is compared too when the complexity CLI is installed.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"

base=${1:-${LINT_BASE:-}}
if [[ -z "$base" ]]; then
  base=$(git merge-base HEAD origin/dev)
fi
base=$(git rev-parse --verify --end-of-options "$base^{commit}")

reports=${LINT_REPORT_DIR:-$(mktemp -d)}
mkdir -p "$reports"
src=$(mktemp -d)
trap 'rm -rf "$src"' EXIT

echo "Base $base"
echo "Head $(git rev-parse HEAD) with working tree changes"
echo "Reports in $reports"
golangci-lint version
"${GO:-go}" version

# Check the base revision with the working tree's profile.
git archive "$base" | tar -x -C "$src"
cp .golangci.yml "$src/.golangci.yml"

lint() {
  local dir=$1 out=$2
  shift 2
  local status=0
  (
    cd "$dir"
    golangci-lint run --max-issues-per-linter=0 --max-same-issues=0 \
      --uniq-by-line=false --output.text.path=stderr \
      --output.sarif.path="$out" "$@" ./... >"$out.log" 2>&1
  ) || status=$?
  # golangci-lint exits with 1 when it reports findings.
  if ((status > 1)); then
    echo "golangci-lint failed in $dir with status $status:" >&2
    tail -n 50 "$out.log" >&2
    return 1
  fi
}

"${GO:-go}" build -C internal/devtools -o "$src/.lintdiff" ./cmd/lintdiff
lintdiff() {
  "$src/.lintdiff" "$@"
}

status=0
compare() {
  lintdiff "$@" || status=1
}

for profile in default invariants devtools; do
  args=()
  dir=.
  case $profile in
    invariants) args=(--build-tags=invariants) ;;
    devtools) dir=internal/devtools ;;
  esac
  echo "Linting $profile"
  lint "$src/$dir" "$reports/base-$profile.sarif" "${args[@]}"
  lint "$root/$dir" "$reports/head-$profile.sarif" "${args[@]}"
  compare -tool "$profile" \
    -base "$reports/base-$profile.sarif" -base-root "$src" \
    -head "$reports/head-$profile.sarif" -head-root "$root"
done

if command -v complexity >/dev/null; then
  echo "Auditing with $(complexity --version)"
  # The audit exits with a failure status when it reports findings.
  complexity audit --strict --json --cwd "$src" >"$reports/base-audit.json" || true
  complexity audit --strict --json --cwd "$root" >"$reports/head-audit.json" || true
  compare -format audit -tool audit \
    -base "$reports/base-audit.json" -base-root "$src" \
    -head "$reports/head-audit.json" -head-root "$root"
else
  echo "Skipping the complexity audit because the complexity CLI is not installed"
fi

exit "$status"
