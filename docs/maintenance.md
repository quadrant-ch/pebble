# Maintaining the fork

This runbook describes how to build, verify, update and release this fork
without relying on the upstream repository, its CI or its infrastructure. It
must stay usable if upstream stops publishing source or accepting changes.

## Source and build provenance

| Item | Where it is recorded |
| --- | --- |
| Last reviewed upstream commit | The `master` branch, a fast-forward mirror of upstream development |
| Compatibility baseline | The signed tag `upstream/v2.1.7` |
| License and notices | [LICENSE](../LICENSE) and the per-file copyright headers |
| Toolchain | The `go` directive in [go.mod](../go.mod) and the CI Go version |
| Dependencies | `go.mod` and `go.sum` in the root and `internal/devtools` modules |
| Lint tools | golangci-lint 2.16.0, and the tools pinned in `internal/devtools/go.mod` |

Pebble is distributed under the BSD 3-Clause license. Keep the license file
and existing copyright headers. Add a header with the current year and
"The Pebble Authors" to new files. Ask a maintainer before including code
whose license or redistribution terms are unclear.

The build depends only on public Go modules. Test fixtures are checked in. CI
runs on GitHub Actions, and `just` recipes reproduce each CI job locally.

### Archive and restore the source

Archive a verified commit together with every module it needs, so that the
build works if the upstream repository or the module proxy is unavailable.
Keep archives outside Git.

```sh
rev=$(git rev-parse HEAD)
out=$(mktemp -d)
git archive --format=tar.gz -o "$out/pebble-$rev.tar.gz" "$rev"
git bundle create "$out/pebble.bundle" --all
GOMODCACHE="$out/modcache" go mod download
GOMODCACHE="$out/modcache" go -C internal/devtools mod download
(cd "$out" && sha256sum pebble-*.tar.gz pebble.bundle > SHA256SUMS)
```

To restore and check the build in an isolated directory without network
access:

```sh
dir=$(mktemp -d)
tar -xzf "$out/pebble-$rev.tar.gz" -C "$dir"
cd "$dir"
GOMODCACHE="$out/modcache" GOPROXY=off GOFLAGS=-mod=mod go build ./...
GOMODCACHE="$out/modcache" GOPROXY=off go test -tags invariants ./...
GOMODCACHE="$out/modcache" GOPROXY=off go -C internal/devtools build ./...
```

When the installed Go is older than the version in `go.mod`, `go mod
download` also stores that toolchain in the module cache, so the offline
build can use it. The cache for one revision takes about 1.3 GB.

## Upstream changes

- A scheduled workflow fast-forwards `master` from upstream. Never force it.
  If the fast-forward fails because upstream rewrote history, disappeared or
  changed its license, stop syncing, keep the last mirrored commit and record
  what happened.
- Integrate upstream changes on `dev` deliberately, one reviewed change or
  group at a time. Prefer cherry-picks of specific fixes over merges of the
  whole mirror.
- For each candidate change, check that the source is available under the
  same license, and review its effect on storage formats, durability,
  recovery and concurrency. Run the tests listed below. Note how to back it
  out.
- Keep the upstream author on integrated commits. Record each accepted,
  deferred or backported upstream change in
  [upstream-changes.md](upstream-changes.md) with the upstream commit or pull
  request and the reason. Commit messages are subject lines only.
- Never import code that is not publicly available under a compatible
  license.

## Routine maintenance

Review these regularly and keep a short backlog with evidence, affected
versions and the test that covers each item:

- dependency advisories (`govulncheck ./...`) and new module releases;
- upstream fixes, especially for corruption, WAL ordering, stale reads,
  resource leaks and concurrency;
- Go releases and the end of support for the version in `go.mod`;
- failed or flaky CI runs;
- recovery drills and benchmark trends.

Prioritize by the plausible effect on stored data. Wait at least two weeks
after a dependency release before adopting it unless it fixes a known issue.

### Lint findings

Until the strict profile passes, `just lint-new-findings` compares a change
with its base revision and rejects any finding that the change introduces.
CI runs it on every push and pull request. Fix findings rather than
suppressing them. If a suppression is unavoidable, scope it to one statement
with a `//nolint:<linter> // <reason>` comment so that `git grep nolint`
finds it. Exceptions in `.golangci.yml` need a stated reason: the fix would
make the code worse, would make upstream backports hard, or the code can not
change. They are scoped to the v2 fork; a v3 package starts without them.

## Release evidence

Run these checks for every change:

```sh
just test
just TAGS= test
just testnocgo
just TAGS= testrace
just lint
just lint-new-findings
just mod-tidy-check format-check
```

Before a release, also run:

```sh
just testobjiotracing generate
just git-clean-check
just crossversion-meta upstream/v2.1.7 HEAD
RELEASE_REF=upstream/v2.1.7 scripts/crossversion_smoke_test.sh
just complexity-audit
```

The cross-version run builds the metamorphic test from each ref and checks
that stores written by the older binary are read correctly by the newer one.
The smoke test confirms that the cross-version harness still detects an
intentional compatibility bug.

Run storage and recovery tests natively on Linux amd64 and arm64, which are
the production targets. macOS arm64 is a development target.

Compare benchmarks against the previous release on the same machine, Go
version, build tags and parallelism, with nothing else running:

```sh
go test -run '^$' -bench '^(BenchmarkMergingIterV2Heap|BenchmarkIteratorSeekGE|BenchmarkDataBlockIter)$' \
  -benchmem -count=10 . ./sstable ./sstable/colblk > new.txt
benchstat old.txt new.txt
```

Investigate repeatable regressions in throughput, latency or allocations,
especially in changed code. Add a focused benchmark when a change affects a
path the sample does not cover.

### Compatibility and recovery

Database format upgrades are permanent. A release must not raise the format
of an existing store unless the caller asks for it. Before each release:

1. Create stores with the previous release and with the candidate, using
   synthetic data and a logical digest computed outside the database.
2. Kill the writer after synced writes, then reopen copies of the store and
   of a checkpoint with each binary. Synced writes must survive.
3. Reopen the candidate's output with the previous release on copies, to
   confirm that rollback works at the shared format.
4. Restore a checkpoint and verify its contents against the digest.

Treat lost synced writes, torn batches, silent corruption, unexpected format
changes or an unverified restore path as release blockers. Keep the failing
case and the last good commit.

## Releases

Prepare releases on `dev`, merge them to `main` through a pull request and tag
them on `main`. Record in the release notes the upstream commit the release is
based on, the Go version, the minimum and default database formats, and any
change to supported formats or upgrade paths.
