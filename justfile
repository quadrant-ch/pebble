# Example: just PKG=./sstable TESTS='^TestReader$' test
export GO := env("GO", "go")
export PKG := env("PKG", "./...")
export TAGS := env("TAGS", "invariants")
export TESTS := env("TESTS", ".")
export COVER_PROFILE := env("COVER_PROFILE", "coverprofile.out")
export STRESSFLAGS := env("STRESSFLAGS", "")
export PATH := `go env GOBIN | grep . || echo "$(go env GOPATH)/bin"` + ":" + env("PATH")

default:
    @just --list

test:
    "$GO" test -tags "$TAGS" -run "$TESTS" $PKG

testcoverage:
    "$GO" test -tags "$TAGS" -run "$TESTS" -coverprofile "$COVER_PROFILE" $PKG

testrace:
    "$GO" test -tags "$TAGS" -race -timeout 20m -run "$TESTS" $PKG

testasan:
    ASAN_OPTIONS=detect_leaks=0 "$GO" test -tags "$TAGS slowbuild" -asan -timeout 20m -run "$TESTS" $PKG

testmsan:
    CC=clang "$GO" test -tags "$TAGS slowbuild" -msan -timeout 20m -run "$TESTS" $PKG

testnocgo:
    CGO_ENABLED=0 "$GO" test -tags "$TAGS" -run "$TESTS" $PKG

testobjiotracing:
    "$GO" test -tags "$TAGS pebble_obj_io_tracing" -run "$TESTS" ./objstorage/objstorageprovider/objiotracing

# Run Pebble's checks and the strict Go profile.
lint: pebble-lint golangci-lint

pebble-lint:
    "$GO" test -tags "$TAGS" -run "$TESTS" ./internal/lint

# Report all findings, even when another module or build already failed.
golangci-lint:
    #!/usr/bin/env bash
    set -eu
    status=0
    check() {
      echo "Linting $PWD $*"
      golangci-lint run --max-issues-per-linter=0 --max-same-issues=0 --uniq-by-line=false "$@" ./... || status=$?
    }
    check
    check --build-tags=invariants
    cd internal/devtools
    check
    exit "$status"

# Fail on lint and audit findings that are new relative to a base revision.
[positional-arguments]
lint-new-findings *base:
    scripts/lint-new-findings.sh "$@"

# Review call relationships across both modules.
[positional-arguments]
complexity *args:
    complexity --toon "$@" .

# Treat workflow warnings as failures.
complexity-audit:
    complexity audit --strict

stress:
    "$GO" test -tags "$TAGS" -exec "stress $STRESSFLAGS" -timeout 0 -v -run "$TESTS" $PKG

stressrace:
    "$GO" test -tags "$TAGS" -race -exec "stress $STRESSFLAGS" -timeout 0 -v -run "$TESTS" $PKG

stressmeta:
    "$GO" test -tags "$TAGS" -exec "stress $STRESSFLAGS -p 3" -timeout 0 -v -run '^TestMeta$' ./internal/metamorphic

# Compare the upstream mirror with the current commit, or supply refs oldest first.
[positional-arguments]
crossversion-meta *refs:
    ./scripts/run-crossversion-meta.sh "$@"

[positional-arguments]
stress-crossversion *refs:
    STRESS=1 ./scripts/run-crossversion-meta.sh "$@"

test-s390x-qemu version="1.26":
    qemu-s390x-static --version
    docker run --rm -v "$PWD:/pebble" -w /pebble --platform=linux/s390x golang:{{ quote(version) }} go test -tags "$TAGS slowbuild" -timeout 60m ./...

gen-bazel:
    echo 'workspace(name = "com_github_quadrant_ch_pebble_v2")' > WORKSPACE
    "$GO" run github.com/bazelbuild/bazel-gazelle/cmd/gazelle@v0.37.0 update --go_prefix=github.com/quadrant-ch/pebble/v2 --repo_root=.

clean-bazel:
    git clean -dxf -- WORKSPACE BUILD.bazel '**/BUILD.bazel'

generate:
    "$GO" generate $PKG

# Regenerate nondeterministic fixtures only when needed.
generate-test-data:
    "$GO" run -tags make_incorrect_manifests ./tool/make_incorrect_manifests.go
    "$GO" run -tags make_test_find_db ./tool/make_test_find_db.go
    "$GO" run -tags make_test_sstables ./tool/make_test_sstables.go
    "$GO" run -tags make_test_remotecat ./tool/make_test_remotecat.go

testdocs:
    @echo "Serving docs at http://localhost:8000/local-test.html?local=true"
    python3 -m http.server 8000 -d docs

mod-update:
    "$GO" get -u
    "$GO" mod tidy

clean:
    "$GO" list $PKG | sed "s,^.*/,,;s/$/.test/" | xargs rm -f

git-clean-check:
    scripts/check-workspace-clean.sh

mod-tidy-check: git-clean-check
    "$GO" mod tidy
    scripts/check-workspace-clean.sh

format:
    "$GO" install -C internal/devtools github.com/cockroachdb/crlfmt
    crlfmt -w -tab 2 .

format-check: git-clean-check
    just format
    scripts/check-workspace-clean.sh
