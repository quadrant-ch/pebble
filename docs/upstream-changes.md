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

### Indexed batch refresh

Merged upstream into `crl-release-26.2` and `crl-release-25.4`, but not into
`master` at `cc74a0dc6fc2cc5f6009e608d2debcc4f0c1ae8d`. One commit carries all
three changes.

| Upstream commit | Upstream subject | Adaptation |
| --- | --- | --- |
| `48b632cd29bd150cc8b6a1f1910f64cc2f4c72e1` | pebble: fix incorrect TrySeekUsingNext across an indexed-batch refresh | The test keeps the rest of the fork's harness. |
| `aa9dc27c8e93ad635f586243e392a17832192d11` | pebble: fix TrySeekUsingNext merge-drop across an indexed-batch refresh | Shorter comments. |
| `a476aa13e41337e4152ef5817cc6f4b18f39cce2` | pebble: disable TrySeekUsingNext when a refreshed batch may rewind | The check applies only to the V1 iterator stack, because V2 handles the case itself. The fork wrote its own regression test. |

### Point reads stop early

Upstream `e39ebe210d372cd68a69db2c256e8bebc6285916` made `Get` seek in every
level. The fork keeps that commit, but `getIter` in `get.go` reads the levels
from the newest and stops when older versions can no longer change the result.
Only a merge operand needs older versions. This uses the levels of the V1
iterator stack. On the V2 stack, `Get` seeks in every level.

### Other merged fixes

| Upstream commit | Upstream subject | Adaptation |
| --- | --- | --- |
| `1d3c2c48958ee5779225f7728750fa9c367b6171` (`crl-release-26.2`) | db, sstable: clear pooled iterator fields with typed stores | The change of the old `getIter` is not needed. Not in `master` at the mirror base. |
| `33618aa8d458670214d4089c83b4d3a0aecc6af3` (#6231, `crl-release-26.2`) | wal: fix recordQueue.push zeroing its own entry | None. The fork wrote its own regression test. |
| `cc74a0dc6fc2cc5f6009e608d2debcc4f0c1ae8d` (#6272, `master`) | db: use matching synthetic seqnum for external iter rangedels | None. The fork wrote a shorter regression test. |

### Unmerged upstream pull requests

These fix confirmed issues that were still open upstream when the fork
integrated them. The fork adapted each pull request, wrote its own regression
tests, and kept the pull request author on the commit that carries the adapted
code.

| Issue | Pull request and head | Adaptation |
| --- | --- | --- |
| #6283, a failed first read of a compaction input deletes the inputs | #6284 `27191add62cc6981a431dbd9cabf677975b4b266` | Returns early only on an error, so empty inputs keep their state updates. The fork also fixes the same error drop in the excise bound computation. Upstream has since merged #6284 into `master` as `0649f64e4ed24ba0f7afaa27723bd940f286b245`. The fork's code covers that version, and its tests now include the failed range deletion read that upstream added. |
| #6273, a failed Open crashes in a background worker | #6274 `b600ec204e298b70ea50f8207e460d890cfee71a` | Used as is, apart from import paths. The fork's test holds the table stats read with a hook instead of sleeping. |
| #6203, file copies discard the destination close error | #6205 `ef28f0a38eaf0cc7cbb15f8c0d75e9ef0fd29964`, #6235 `bfcda4f82527eb7ed8330ec9609fc82b55b7273e` | One shared copy helper. The MANIFEST copy and `syncingFile.Close` now also report and close correctly. |
| #6197, a failed OPTIONS copy leaks a file descriptor | #6201 `194fd1c69078bd3d372ee21bed34cf092a5fd15c` | Used as is, apart from error wrapping. |
| #6267, the WAL synced offset omits full blocks | #6269 `a87941a94f6c348f76a1f0bea70e00b9d3e49eca` | Uses the existing flushed byte counter and publishes the offset before notifying waiters. |
| #6268, the first WAL after Open uses recyclable chunks | #6271 `3277dca0be8fc2babb23c38e5c33373c353017aa` | Same reordering in Open. The migration moved into a helper. |

Failed flushes are retried after a delay (#6139). The fork wrote its own change
after it reviewed #6166 `29e854f1fffa049e5fe99da64976f9ec112eee5c`, which does
not apply to the fork's flush scheduling. The fork chose its own limits for the
delay, and Close does not have to wait for the goroutine that delays the retry.

### Deletions in Open

Upstream `8c6f425c9bfcd412b8523325334f0d0c4c382135` and
`7cb70d4224deaceabd917d1b98357e7874beefa7` moved the deletions of Open before its
first flush, which used to write a new manifest first. A process that ended
between the write and the sync of a version edit, or because that sync failed,
followed by a power loss during the next Open, then lost synced writes. The fork
writes the recovered version into a new manifest before it deletes a file that
the last version edit made obsolete. Older WAL files still go first, because they
can free the space that Open needs. If the disk has no room for the new manifest,
Open returns an error and an operator must free space.

A marker file also stays until the directory entry of the next one is synced.

### Format of a new store

Upstream creates each store at the lowest supported format and then upgrades it one
format at a time, with two syncs for each step. In the fork, a new store starts at
`Options.FormatMajorVersion`, and Open writes the format version marker once. The
event `FormatUpgrade` does not run for a new store.

If the creation of a store stops after the manifest and before the format version
marker, the next Open upgrades that store one format at a time.

### Write stalls on L0

A write that waits for L0 also picks compactions. After a failed compaction its
key range is blocked for some time, and nothing else picked a compaction when
that time was over, so every write waited until a restart. Upstream still has this.

### Damaged manifests

Open returns a corruption error for a damaged manifest record that has a later
record behind it. Upstream takes each damaged record of a manifest for its end and
drops the edits behind it. The fork uses that each record of a manifest is synced
before the next one. A small record behind each version edit protects the last
edit too. The reader follows the length in the header of the damaged record to the
record behind it. It can trust that length only if the header is in one 512-byte
sector, because a crash leaves such a header whole or as zeros. So each record is
padded until the header of the next record does not cross a sector border. A manifest
of an older version has no padding and no small records, until Open writes the first
new one. Most of the code is in `record/damage.go` and `version_set.go`.

Open also refuses a manifest that lost every edit behind its snapshot. The snapshot
has no last sequence number, so upstream opens such a store without an error, hides
the records with higher numbers, and gives new writes lower numbers than old ones.
The fork checks that no table has a higher number than the last one of the manifest,
and that a snapshot with tables has an edit behind it. A store that an older engine
opened after such damage can be refused too, because its numbers stay wrong.

Some other damage in the last block of a manifest is still not found:

- Zeros or noise over the header of a record.
- A changed bit in the two length bytes of a header. The reader follows the wrong
  length and can take the record for the end of the manifest. Open then drops every
  edit behind it without an error. The small record behind the last edit does not
  help, and its own header has the same gap. A store opened for writing can then
  delete the tables of the dropped edits. This is a normal disk fault that any store
  can have. A damaged type byte is found.

### Checksums of a table

`sstable.Reader.ValidateBlockChecksums` also reads the value blocks and the tiering
histogram. Upstream leaves them out, so a damaged value block of a table passes
there. The engine writes value blocks from database format 15 on, and before it only
if `EnableValueBlocks` returns true. An ingested table can have them in any format.

### Logs

The reader of a log no longer takes a damaged log number for the end of the log. It
also stops at a record that a crash lost in the last bytes of a block. Upstream
goes on with the next block there, so it can keep a later write without an earlier
one if neither was synced.

`Checkpoint` copies only the bytes of the live log that were written when it copies
the log. Upstream reads behind them, where commits of the same moment can look like
damage in a log with synced offsets. It also returns an error if a log ends inside a
damaged record that the store has written. Upstream makes a shorter copy without an
error. A log that a disk cut exactly between two records still gives a shorter copy.
With WAL failover, the size of the live log is not known. A checkpoint then reads it
without a limit, as upstream does: damage at its end is found only if a synced offset
proves it, and commits of the same moment can still look like damage.

### Memory without cgo

Upstream `6e11586b0c15fd29b9e410b16666ca4b6eca3bba` made builds without cgo take the memory of blocks and
memtables from pools. It rounds each size up to a power of two, and a released
buffer goes to the next user at once. The fork allocates the exact size, and the
garbage collector takes the memory back. So each block that is read from a file
costs an allocation, and a program with a small heap collects garbage more often. A
cache then needs less memory for the same blocks, and a wrong use of a cached block after its release cannot read or change
another one. This does not hold for a memtable, because the next one can take its
memory, as in upstream.

### Reads of compressed blocks

A read of a compressed block needs a buffer for the bytes of the file, until the block
is decompressed. The fork can take this buffer from a small pool if the block has at
most 4096 bytes in the file, with its trailer. Larger blocks, blocks that are probably
not compressed, and the reads of compactions work as in upstream. The pooled buffer is
cleared before each use, so a short read never shows bytes of an older block. If the
file returns an error, the buffer does not go back to the pool.

The next read can use the buffer as soon as this one ends. So a file or a remote
storage that a caller supplies must not write to it after its `ReadAt` returned
without an error. The code is in `sstable/block`.

### Iterators over many levels

With the default iterator stack, an iterator, and so each `Get`, has built-in room
for 24 levels. Upstream has room for 10 and allocates memory for all levels again
above that, which is common while L0 grows. An iterator over 10 levels or fewer needs
about 16 KB more memory than upstream. The close of an iterator clears only the room
that it used.

### A view for short reads

`DB.NewReadView` returns a `ReadView`, which upstream does not have. It reads one
state with several calls, like a `Snapshot`. To open a view and to use its state needs
no main lock, and its close starts no compaction. Two things can take the main lock,
as they do without a view: the close of an iterator, also of the one behind a `Get`,
if its sampled reads ask for a compaction, and the release of the last reference on
an old state. An excise does not change what a view reads. After its close, a view
returns `ErrClosed` and does not panic.

A view shows commits whose sync still runs. If a power loss must not take back what
a caller reads, the caller opens the view first and then waits for these syncs. A
view has no time limit. Until it closes, it holds its memtables, their reservation in
the block cache and the files that compactions replaced, as an open iterator does.
The code is in `read_view.go`.

## Left out

| Upstream change | Reason |
| --- | --- |
| `go fix` slicesbackward, unsafefuncs and embedlit rewrites | Not upstream commits, but tool rewrites that would diverge from upstream source. They change element copies, slice re-reads under locks, unsafe pointer code on hot paths, and composite literals in core types. Deferred until each site is reviewed with benchmarks. |
| #6242 `324c1b38e539affc7c2a4fd1cc02f1948ef2469a`, compactions with deletable value mergers | Not merged upstream. It changes the contract of `DeletableValueMerger`, so the fork waits for the upstream review. |
| #6174 `61c81d979a952b7892f402d8649fdec898c4bddc`, the WAL failover monitor after the switch limit | Not merged upstream. It affects failover statistics and the choice of the directory, not the records in the WAL. |
| `e95f567c04af4d10f73c9aa61ff9d6ddbfbaf1ed` (#6277, `crl-release-26.2`), seeks with a synthetic prefix | Affects only tables read with a synthetic prefix and a comparer whose suffixes do not sort by their bytes. Deferred until a release needs it. |
| `973c67f1a4b01180a8a9b35a4607e0656411f704`, `932b30bda3d98fd45ce256a3a34a9b8b9701a8bc` and `ad3f05558691d1d69178082afd3017e50f541d6b` (#6251, `crl-release-26.2`), merge failures contained to one key | Adds statistics and keeps the operands of a failed merge. Deferred until a release needs it. |
