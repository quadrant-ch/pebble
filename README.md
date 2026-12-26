# Pebble

[![Maintained by Quadrant.systems](https://img.shields.io/badge/maintained_by-Quadrant.systems-263449)](https://www.quadrant.systems)
[![CI on dev](https://github.com/quadrant-ch/pebble/actions/workflows/ci.yaml/badge.svg?branch=dev)](https://github.com/quadrant-ch/pebble/actions/workflows/ci.yaml)
[![Go 1.27.5](https://img.shields.io/badge/Go-1.27.5-00ADD8?logo=go&logoColor=white)](go.mod)
[![License BSD 3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue)](LICENSE)
[![Releases](https://img.shields.io/github/v/release/quadrant-ch/pebble)](https://github.com/quadrant-ch/pebble/releases)

**An independently maintained, open-source, embedded key-value store for Go.**

Pebble is a persistent key-value store inspired by LevelDB and RocksDB.
Originally developed by Cockroach Labs, it uses a log-structured merge tree
and supports atomic batches, snapshots, checkpoints, range keys and efficient
iteration.

[Quadrant.systems](https://www.quadrant.systems) maintains this independent
fork of Pebble.

## Why this fork exists

In September 2026, Cockroach Labs announced that it would move development
of CockroachDB and Pebble to private repositories. The company cited concerns
about the use of AI to reproduce proprietary software.

We believe the building blocks of infrastructure should remain open,
inspectable and independently maintainable.

A storage engine is a particularly long-lived dependency. An application may
need to read data written decades earlier. When a store fails to open, its
maintainers need to be able to inspect the code that wrote it, reproduce the
failure and ship a fix, even if the original vendor has moved on.

We created this fork because we depend on Pebble and want to keep trusting it
for years to come. We intend to develop and maintain it in the open.

## Our priorities

These priorities guide our decisions, in order of importance.

1. **Protect data integrity.** Prevent silent corruption and preserve writes
   acknowledged as durable.
2. **Make recovery predictable.** Test what happens when a process crashes,
   an operation is interrupted or a storage device fails.
3. **Preserve compatibility.** Keep supported databases readable and document
   how to migrate when a format changes.
4. **Keep the code maintainable.** Reduce unnecessary complexity and make
   critical storage behavior easy to inspect and test.
5. **Improve performance.** Measure throughput, latency, memory use and disk
   usage against reproducible workloads.

## How this fork differs from upstream

Upstream Pebble was developed primarily for CockroachDB. We focus on Pebble
as a standalone embedded storage engine for Go applications.

| Area | Our direction |
| --- | --- |
| Development | Public development and independent releases |
| Go module | `github.com/quadrant-ch/pebble/v2` |
| Versioning | Independent semantic versioning, starting with `v2.2.0` |
| Compatibility | Pebble v2 storage formats, with upstream `v2.1.7` as the initial reference |
| Code quality | Strict static analysis and review of complex code paths |
| Testing | Invariant checks, randomized operation sequences, fault injection and recovery tests |
| Performance | Reproducible benchmarks based on real storage workloads |

We expect the implementations to diverge. We will review relevant changes
from the public upstream repository and integrate them selectively. We will
evaluate CockroachDB-specific features individually, keeping those that
contribute to Pebble's reliability, performance or usefulness as an embedded
store. We have no plans to reproduce CockroachDB's private implementation
or pursue feature parity with it.

## Project status

We started from the public upstream `master` branch, and `v2.2.0` was the first
release of this fork. `v2.3.0` uses Go 1.27.5. It finds more damage in
manifests and logs, and fixes how checkpoints are made beside commits. In our
benchmarks without cgo, a point read of cached data takes 7 to 89 % less time
than in `v2.2.0`, depending on the number of levels, and 13 to 74 % more than
in upstream `v2.1.7`. A point read of data that is not in the block cache takes
7 to 38 % more than in `v2.2.0`. The difference is largest in a program with a
small heap on one processor. Against `v2.1.7` it is up to 17 % more with 16 or
more parallel readers. The release notes have the details. [Upstream
changes](docs/upstream-changes.md) describes each difference from upstream.
Upstream `v2.1.7` is our reference for compatibility testing.

Upstream Pebble has a substantial history of production use. This fork must
establish its own track record. Before adopting it for production, test your
workload and practice restoring a backup with the exact version you plan to
deploy.

## Getting started

Use Go 1.27.5 or later. To try the development branch, substitute `@dev` for
`@v2.3.0` in the command below.

```sh
mkdir pebble-demo
cd pebble-demo
go mod init example.com/pebble-demo
go get github.com/quadrant-ch/pebble/v2@v2.3.0
```

Save the following as `main.go` in the demo directory.

```go
package main

import (
	"fmt"
	"log"

	"github.com/quadrant-ch/pebble/v2"
)

func main() {
	db, err := pebble.Open("demo", &pebble.Options{})
	if err != nil {
		log.Fatal(err)
	}
	key := []byte("hello")
	if err := db.Set(key, []byte("world"), pebble.Sync); err != nil {
		log.Fatal(err)
	}
	value, closer, err := db.Get(key)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s %s\n", key, value)
	if err := closer.Close(); err != nil {
		log.Fatal(err)
	}
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}
}
```

Run the example from the demo directory.

```sh
go mod tidy
go run .
```

It prints `hello world`. The database remains in the `demo` directory.
The value returned by `Get` is valid until you close its associated closer.

## Features and architecture

- **Reads and writes.** Atomic batches, indexed batches with read-your-writes
  semantics, merge operators, point deletes and range deletion tombstones.
- **Iteration.** Forward and reverse iteration, prefix seeks, lower and upper
  bounds, and interleaved point and range keys.
- **Storage.** Block-based SSTables, table filters, block property filters,
  SSTable ingestion, level-based compaction and manual compaction.
- **Consistent views.** Snapshots for point-in-time reads, read views for short
  ones without the main lock, and checkpoints for creating a database copy that
  can be opened independently.

Pebble uses L0 sublevels and flush splitting to allow concurrent compactions.
A copy-on-write B-tree holds file metadata. Block property filters let
iterators skip tables, index blocks and data blocks that cannot match a query.

See [Memory management](docs/memory.md) and
[Implementation differences from RocksDB](docs/rocksdb.md) for more detail.

## Compatibility

The v2 line prioritizes the APIs and storage behavior we rely on at
Quadrant.systems. We support other use cases on a best-effort basis.
We do not maintain compatibility with the Pebble v1 Go API.

### Database and table formats

The Go module version, database format major version and individual SSTable
formats are separate. A supported v2 database can still contain older
SSTables. We intend to preserve the ability to read those tables.

The current minimum database format is `FormatFlushableIngest` (13).
New databases use that minimum when no format is specified. See
[format_major_version.go](format_major_version.go) for the format definitions
and migration behavior.

Stores below the minimum format, including those written by Pebble v1
releases that predate the format version marker, fail to open with an error
and are left unchanged. To keep such a store, convert a copy offline with a
pinned release that supports both its format and the minimum format, verify
the copy logically and keep the original.

In format 13, recovery cannot always distinguish a damaged write-ahead log
from an interrupted final write. A successful reopen alone cannot prove
that every acknowledged write survived disk corruption. Keep verified
backups and check application data after recovery.

Since `v2.3.0`, `Open` returns a corruption error for some damaged manifests
that older versions opened without one. If this happens, copy the store before
you try anything else, and restore a verified backup.

**Database format upgrades are permanent.** Setting
`Options.FormatMajorVersion` when opening a store or calling
`DB.RatchetFormatMajorVersion` can make it unreadable by older binaries.
Keep a verified backup and test the upgrade and recovery procedure on a copy
before upgrading a live store.

We plan to reserve incompatible changes to supported storage formats for an
explicitly adopted major release with a documented migration path.

**Do not open a RocksDB database directly with this fork.** Pebble v2 does
not support RocksDB databases. Unsupported features can cause incorrect
results or data corruption.

### Platform targets

| Platform | Support target |
| --- | --- |
| Linux amd64 and arm64 | Production |
| macOS arm64 | Development |
| Other platforms | Best effort |

## Development and testing

| Branch | Purpose |
| --- | --- |
| `main` | Release branch |
| `dev` | Active development |
| `master` | Mirror of the public upstream development branch |

We prepare releases through pull requests from `dev` to `main`. The reference
tag `upstream/v2.1.7` identifies the original compatibility baseline.

On `dev`, use Go 1.27.5 to match CI and run `just` to list available recipes.

```sh
just test
just TAGS= test
just TAGS= testrace
just testnocgo
just pebble-lint
```

The first command enables invariant checks. The second runs the suite without
them. The remaining commands exercise the race detector, test with CGO
disabled and run Pebble's lint checks.

## License and acknowledgements

Pebble is distributed under the [BSD 3-Clause license](LICENSE).

We are grateful to the engineers at Cockroach Labs and the wider community
who designed, implemented and improved Pebble. Their work made this
independent continuation possible.

Pebble builds on the Go port of LevelDB and draws on the original LevelDB
and RocksDB designs.
