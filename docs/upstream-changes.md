# Upstream changes

This log records upstream Pebble changes that the fork integrated on `dev`
after the mirror base, or that it deliberately left out. Commits keep the
upstream author. Each entry names the public upstream commit or pull request,
so the change can be compared with its source.

Mirror base: upstream `master` at `e09f2be8290cca17cbc2edcf3ee6efc04935df06`.

## Integrated

### Read consistency (cockroachdb/pebble#6264)

Merged upstream into `crl-release-26.2` (#6264), `crl-release-25.4` (#6265)
and `crl-release-25.2` (#6266), but not into `master` at the mirror base. The
fork ported the 26.2 commits and adapted them to the master read path, where
`Get` goes through `newIter`.

| Upstream commit | Upstream subject | Adaptation |
| --- | --- | --- |
| `e014faaa4604ca4c9d7d146f40cb3fd152f150e9` | db: capture EFOS read state under its mutex in ScanInternal | None. Prerequisite for the commits below. |
| `9dd3f04184fb383ad25abb8550d457f83f187b49` | pebble: test that Get loads its seqnum after pinning the version | `Get` leaves the seqnum unset so that `newIter` loads it after pinning the read state. |
| `fe611170794d5ce39ec1c7fe20f7e11859b1190d` | pebble: don't start a flush until its seqnums are published | Import paths only. |
| `a32c2b807ad6ecd555473051ed7645b9473e7342` | pebble: load the read seqnum together with the read state | The `get.go` change is not needed because `Get` uses `newIter`. |
| `59120297bf609d7f62ab631a89e5d3b8532abc06` | pebble: publish an ingest's seqnums when installing its tables | `ingestApply` keeps the separate excise seqnum from master. |
| `e10f3a3334c3207ec7e50fc4a49398dd7cc6fac7` | pebble: assert that compaction inputs are published | Import paths only. |
| `426c6516b5b07ece2b4f704fc802f1e9c8f18692` | pebble: add tests for the visibleSeqNum publish-window race | Import paths only. |

The fork adds `read_consistency_test.go`, which runs the three affected
schedules on formats 13 and 24 with both iterator stacks.

### Unmerged upstream pull requests

These fix confirmed issues that were still open upstream. The fork adapted
each pull request, wrote its own regression tests, and kept the pull request
author on the commit that carries the adapted code.

| Issue | Pull request and head | Adaptation |
| --- | --- | --- |
| #6283, a failed first read of a compaction input deletes the inputs | #6284 `27191add62cc6981a431dbd9cabf677975b4b266` | Returns early only on an error, so empty inputs keep their state updates. The fork also fixes the same error drop in the excise bound computation. |
| #6273, a failed Open crashes in a background worker | #6274 `b600ec204e298b70ea50f8207e460d890cfee71a` | Used as is, apart from import paths. The fork's test holds the table stats read with a hook instead of sleeping. |
| #6203, file copies discard the destination close error | #6205 `ef28f0a38eaf0cc7cbb15f8c0d75e9ef0fd29964`, #6235 `bfcda4f82527eb7ed8330ec9609fc82b55b7273e` | One shared copy helper. The MANIFEST copy and `syncingFile.Close` now also report and close correctly. |
| #6197, a failed OPTIONS copy leaks a file descriptor | #6201 `194fd1c69078bd3d372ee21bed34cf092a5fd15c` | Used as is, apart from error wrapping. |
| #6267, the WAL synced offset omits full blocks | #6269 `a87941a94f6c348f76a1f0bea70e00b9d3e49eca` | Uses the existing flushed byte counter and publishes the offset before notifying waiters. |
| #6268, the first WAL after Open uses recyclable chunks | #6271 `3277dca0be8fc2babb23c38e5c33373c353017aa` | Same reordering in Open. The migration moved into a helper. |

## Left out

| Upstream change | Reason |
| --- | --- |
| `go fix` slicesbackward, unsafefuncs and embedlit rewrites | Not upstream commits, but tool rewrites that would diverge from upstream source. They change element copies, slice re-reads under locks, unsafe pointer code on hot paths, and composite literals in core types. Deferred until each site is reviewed with benchmarks. |
