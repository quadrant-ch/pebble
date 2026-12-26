// Copyright 2018 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package pebble

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
	"github.com/quadrant-ch/pebble/v2/internal/manifest"
	"github.com/quadrant-ch/pebble/v2/internal/testkeys"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// TestRangeDel runs data-driven tests of range deletions.
func TestRangeDel(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var d *DB
	defer func() {
		if d != nil {
			require.NoError(t, closeAllSnapshots(d))
			require.NoError(t, d.Close())
		}
	}()

	datadriven.RunTest(t, "testdata/range_del", func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "define":
			if d != nil {
				if err := closeAllSnapshots(d); err != nil {
					return err.Error()
				}
				if err := d.Close(); err != nil {
					return err.Error()
				}
			}

			opts := &Options{
				DisableAutomaticCompactions: true,
				Logger:                      testutils.Logger{T: t},
			}
			var err error
			if d, err = runDBDefineCmd(td, opts); err != nil {
				return err.Error()
			}

			d.mu.Lock()
			// Disable the "dynamic base level" code for this test.
			d.mu.versions.picker.forceBaseLevel1()
			s := fmt.Sprintf("mem: %d\n%s", len(d.mu.mem.queue), d.mu.versions.currentVersion().String())
			d.mu.Unlock()
			return s

		case "wait-pending-table-stats":
			return runWaitForTableStatsCmd(td, d)

		case "compact":
			if err := runCompactCmd(t, td, d); err != nil {
				return err.Error()
			}
			d.mu.Lock()
			// Disable the "dynamic base level" code for this test.
			d.mu.versions.picker.forceBaseLevel1()
			s := d.mu.versions.currentVersion().String()
			d.mu.Unlock()
			return s

		case "get":
			return runGetCmd(t, td, d)

		case "iter":
			snap := Snapshot{
				db:     d,
				seqNum: base.SeqNumMax,
			}
			if td.HasArg("seq") {
				var n uint64
				td.ScanArgs(t, "seq", &n)
				snap.seqNum = base.SeqNum(n)
			}
			iter, _ := snap.NewIter(nil)
			return runIterCmd(td, iter, true)

		default:
			return "unknown command: " + td.Cmd
		}
	})
}

// TestFlushDelay tests that range deletions and range keys trigger a flush
// after the configured delay.
func TestFlushDelay(t *testing.T) {
	defer leaktest.AfterTest(t)()
	synctest.Test(t, func(t *testing.T) {
		opts := &Options{
			FS:                    vfs.NewMem(),
			Comparer:              testkeys.Comparer,
			FlushDelayDeleteRange: 10 * time.Millisecond,
			FlushDelayRangeKey:    10 * time.Millisecond,
			FormatMajorVersion:    internalFormatNewest,
			Logger:                testutils.Logger{T: t},
		}
		d, err := Open("", opts)
		require.NoError(t, err)

		// Ensure that all the various means of writing a rangedel or range key
		// trigger their respective flush delays.
		cases := []func(){
			func() {
				require.NoError(t, d.DeleteRange([]byte("a"), []byte("z"), nil))
			},
			func() {
				b := d.NewBatch()
				require.NoError(t, b.DeleteRange([]byte("a"), []byte("z"), nil))
				require.NoError(t, b.Commit(nil))
			},
			func() {
				b := d.NewBatch()
				op := b.DeleteRangeDeferred(1, 1)
				op.Key[0] = 'a'
				op.Value[0] = 'z'
				require.NoError(t, op.Finish())
				require.NoError(t, b.Commit(nil))
			},
			func() {
				b := d.NewBatch()
				b2 := d.NewBatch()
				require.NoError(t, b.DeleteRange([]byte("a"), []byte("z"), nil))
				require.NoError(t, b2.SetRepr(b.Repr()))
				require.NoError(t, b2.Commit(nil))
				require.NoError(t, b.Close())
			},
			func() {
				b := d.NewBatch()
				b2 := d.NewBatch()
				require.NoError(t, b.DeleteRange([]byte("a"), []byte("z"), nil))
				require.NoError(t, b2.Apply(b, nil))
				require.NoError(t, b2.Commit(nil))
				require.NoError(t, b.Close())
			},
			func() {
				require.NoError(t, d.RangeKeySet([]byte("a"), []byte("z"), nil, nil, nil))
			},
			func() {
				require.NoError(t, d.RangeKeyUnset([]byte("a"), []byte("z"), nil, nil))
			},
			func() {
				require.NoError(t, d.RangeKeyDelete([]byte("a"), []byte("z"), nil))
			},
			func() {
				b := d.NewBatch()
				require.NoError(t, b.RangeKeySet([]byte("a"), []byte("z"), nil, nil, nil))
				require.NoError(t, b.Commit(nil))
			},
			func() {
				b := d.NewBatch()
				require.NoError(t, b.RangeKeyUnset([]byte("a"), []byte("z"), nil, nil))
				require.NoError(t, b.Commit(nil))
			},
			func() {
				b := d.NewBatch()
				require.NoError(t, b.RangeKeyDelete([]byte("a"), []byte("z"), nil))
				require.NoError(t, b.Commit(nil))
			},
			func() {
				b := d.NewBatch()
				b2 := d.NewBatch()
				require.NoError(t, b.RangeKeySet([]byte("a"), []byte("z"), nil, nil, nil))
				require.NoError(t, b2.SetRepr(b.Repr()))
				require.NoError(t, b2.Commit(nil))
				require.NoError(t, b.Close())
			},
			func() {
				b := d.NewBatch()
				b2 := d.NewBatch()
				require.NoError(t, b.RangeKeySet([]byte("a"), []byte("z"), nil, nil, nil))
				require.NoError(t, b2.Apply(b, nil))
				require.NoError(t, b2.Commit(nil))
				require.NoError(t, b.Close())
			},
		}

		for _, f := range cases {
			d.mu.Lock()
			flushed := d.mu.mem.queue[len(d.mu.mem.queue)-1].flushed
			d.mu.Unlock()
			f()
			<-flushed
		}
		require.NoError(t, d.Close())
	})
}

// TestFlushDelayStress tests delayed flushes under random operations.
func TestFlushDelayStress(t *testing.T) {
	defer leaktest.AfterTest(t)()
	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewPCG(0, uint64(time.Now().UnixNano())))
		opts := &Options{
			FS:                    vfs.NewMem(),
			Comparer:              testkeys.Comparer,
			FlushDelayDeleteRange: time.Millisecond,
			FlushDelayRangeKey:    time.Millisecond,
			FormatMajorVersion:    internalFormatNewest,
			MemTableSize:          8192,
			Logger:                testutils.Logger{T: t},
		}

		runs := 25
		if buildtags.SlowBuild {
			runs = 5
		}
		for range runs {
			d, err := Open("", opts)
			require.NoError(t, err)

			now := time.Now().UnixNano()
			writers := runtime.GOMAXPROCS(0)
			var wg sync.WaitGroup
			for i := range writers {
				rng := rand.New(rand.NewPCG(0, uint64(now)+uint64(i)))
				wg.Go(func() {
					const ops = 100

					var k1, k2 [32]byte
					for range ops {
						switch rng.IntN(3) {
						case 0:
							randStr(k1[:], rng)
							randStr(k2[:], rng)
							require.NoError(t, d.DeleteRange(k1[:], k2[:], nil))
						case 1:
							randStr(k1[:], rng)
							randStr(k2[:], rng)
							require.NoError(t, d.RangeKeySet(k1[:], k2[:], []byte("@2"), nil, nil))
						case 2:
							randStr(k1[:], rng)
							randStr(k2[:], rng)
							require.NoError(t, d.Set(k1[:], k2[:], nil))
						default:
							panic("unreachable")
						}
					}
				})
			}
			//nolint:forbidigo // The fake clock of the bubble advances in this sleep, which triggers delayed flushes.
			time.Sleep(time.Duration(rng.IntN(10)+1) * time.Millisecond)
			wg.Wait()
			require.NoError(t, d.Close())
		}
	})
}

// Verify that range tombstones at higher levels do not unintentionally delete
// newer keys at lower levels. This test sets up one such scenario. The base
// problem is that range tombstones are not truncated to sstable boundaries on
// disk, only in memory.
func TestRangeDelCompactionTruncation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	runTest := func(formatVersion FormatMajorVersion) {
		// Use a small target file size so that there is a single key per sstable.
		d, err := Open("", &Options{
			FS: vfs.NewMem(),
			TargetFileSizes: [manifest.NumLevels]int64{
				0: 100,
				1: 80,
				2: 1,
			},
			DebugCheck:         DebugCheckLevels,
			FormatMajorVersion: formatVersion,
			Logger:             testutils.Logger{T: t},
		})
		require.NoError(t, err)
		defer func() { _ = d.Close() }()

		d.mu.Lock()
		d.mu.versions.dynamicBaseLevel = false
		d.mu.Unlock()

		lsm := func() string {
			d.mu.Lock()
			s := d.mu.versions.currentVersion().String()
			d.mu.Unlock()
			return s
		}
		expectLSM := func(expected string) {
			t.Helper()
			expected = strings.TrimSpace(expected)
			actual := strings.TrimSpace(lsm())
			if expected != actual {
				t.Fatalf("expected\n%s\nbut found\n%s", expected, actual)
			}
		}

		require.NoError(t, d.Set([]byte("a"), bytes.Repeat([]byte("b"), 100), nil))
		snap1 := d.NewSnapshot()
		defer func() { _ = snap1.Close() }()
		// Flush so that each version of "a" ends up in its own L0 table. If we
		// allowed both versions in the same L0 table, compaction could trivially
		// move the single L0 table to L1.
		require.NoError(t, d.Flush())
		require.NoError(t, d.Set([]byte("b"), bytes.Repeat([]byte("c"), 100), nil))

		snap2 := d.NewSnapshot()
		defer func() { _ = snap2.Close() }()
		require.NoError(t, d.DeleteRange([]byte("a"), []byte("d"), nil))

		// Compact to produce the L1 tables.
		require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
		expectLSM(`
L1:
  000008:[a#12,RANGEDEL-b#inf,RANGEDEL]
  000009:[b#12,RANGEDEL-d#inf,RANGEDEL]
`)

		// Compact again to move one of the tables to L2.
		require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
		expectLSM(`
L1:
  000008:[a#12,RANGEDEL-b#inf,RANGEDEL]
L2:
  000009:[b#12,RANGEDEL-d#inf,RANGEDEL]
`)

		// Write "b" and "c" to a new table.
		require.NoError(t, d.Set([]byte("b"), []byte("d"), nil))
		require.NoError(t, d.Set([]byte("c"), []byte("e"), nil))
		require.NoError(t, d.Flush())
		expectLSM(`
L0.0:
  000011:[b#13,SET-c#14,SET]
L1:
  000008:[a#12,RANGEDEL-b#inf,RANGEDEL]
L2:
  000009:[b#12,RANGEDEL-d#inf,RANGEDEL]
`)

		// "b" is still visible at this point as it should be.
		if _, closer, err := d.Get([]byte("b")); err != nil {
			t.Fatalf("expected success, but found %v", err)
		} else {
			require.NoError(t, closer.Close())
		}

		keys := func() string {
			iter, _ := d.NewIter(nil)
			defer func() { _ = iter.Close() }()
			var buf bytes.Buffer
			var sep string
			for iter.First(); iter.Valid(); iter.Next() {
				fmt.Fprintf(&buf, "%s%s", sep, iter.Key())
				sep = " "
			}
			return buf.String()
		}

		if expected, actual := `b c`, keys(); expected != actual {
			t.Fatalf("expected %q, but found %q", expected, actual)
		}

		// Compact the L0 table. This will compact the L0 table into L1 and do to the
		// sstable target size settings will create 2 tables in L1. Then L1 table
		// containing "c" will be compacted again with the L2 table creating two
		// tables in L2. Lastly, the L2 table containing "c" will be compacted
		// creating the L3 table.
		require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
		expectLSM(`
L1:
  000008:[a#12,RANGEDEL-b#inf,RANGEDEL]
L2:
  000012:[b#13,SET-c#inf,RANGEDEL]
L3:
  000013:[c#14,SET-d#inf,RANGEDEL]
`)

		// The L1 table still contains a tombstone from [a,d) which will improperly
		// delete the newer version of "b" in L2.
		if _, closer, err := d.Get([]byte("b")); err != nil {
			t.Errorf("expected success, but found %v", err)
		} else {
			require.NoError(t, closer.Close())
		}

		if expected, actual := `b c`, keys(); expected != actual {
			t.Errorf("expected %q, but found %q", expected, actual)
		}
	}

	// TODO(jackson): Create a datadriven test and exercise it on
	// TableFormatPebblev5 and later format major versions. This test is tightly
	// coupled to the current estimated sizes and won't produce the necessary
	// input LSM structure on later format major versions.
	versions := []FormatMajorVersion{
		FormatMinSupported,
		FormatFlushableIngestExcises,
	}
	for _, version := range versions {
		t.Run(fmt.Sprintf("version-%s", version), func(_ *testing.T) {
			runTest(version)
		})
	}
}

// This is an alternate scenario to the one created in
// TestRangeDelCompactionTruncation that would result in the bounds for an
// sstable expanding to overlap its left neighbor if we failed to truncate an
// sstable's boundaries to the compaction input boundaries.
func TestRangeDelCompactionTruncation2(t *testing.T) {
	defer leaktest.AfterTest(t)()
	// Use a small target file size so that there is a single key per sstable.
	d, err := Open("", &Options{
		FS: vfs.NewMem(),
		TargetFileSizes: [manifest.NumLevels]int64{
			0: 200,
			1: 200,
			2: 1,
		},
		DebugCheck: DebugCheckLevels,
		Logger:     testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { _ = d.Close() }()

	lsm := func() string {
		d.mu.Lock()
		s := d.mu.versions.currentVersion().String()
		d.mu.Unlock()
		return s
	}
	expectLSM := func(expected string) {
		t.Helper()
		expected = strings.TrimSpace(expected)
		actual := strings.TrimSpace(lsm())
		if expected != actual {
			t.Fatalf("expected\n%s\nbut found\n%s", expected, actual)
		}
	}

	require.NoError(t, d.Set([]byte("b"), bytes.Repeat([]byte("b"), 100), nil))
	snap1 := d.NewSnapshot()
	defer func() { _ = snap1.Close() }()
	// Flush so that each version of "b" ends up in its own L0 table. If we
	// allowed both versions in the same L0 table, compaction could trivially
	// move the single L0 table to L1.
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("b"), bytes.Repeat([]byte("c"), 100), nil))
	snap2 := d.NewSnapshot()
	defer func() { _ = snap2.Close() }()
	require.NoError(t, d.DeleteRange([]byte("a"), []byte("d"), nil))

	require.NoError(t, d.Compact(context.Background(), []byte("b"), []byte("b\x00"), false))
	expectLSM(`
L0.0:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L6:
  000009:[b#12,RANGEDEL-d#inf,RANGEDEL]`)

	require.NoError(t, d.Set([]byte("c"), bytes.Repeat([]byte("d"), 100), nil))
	require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
	expectLSM(`
L0.0:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L6:
  000012:[b#12,RANGEDEL-c#inf,RANGEDEL]
  000013:[c#13,SET-d#inf,RANGEDEL]`)
}

// TODO(peter): rewrite this test, TestRangeDelCompactionTruncation, and
// TestRangeDelCompactionTruncation2 as data-driven tests.
func TestRangeDelCompactionTruncation3(t *testing.T) {
	defer leaktest.AfterTest(t)()
	// Use a small target file size so that there is a single key per sstable.
	d, err := Open("tmp", &Options{
		Cleaner: ArchiveCleaner{},
		FS:      vfs.NewMem(),
		TargetFileSizes: [manifest.NumLevels]int64{
			0: 200,
			1: 200,
			2: 1,
		},
		DebugCheck: DebugCheckLevels,
		Logger:     testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { _ = d.Close() }()

	d.mu.Lock()
	d.mu.versions.dynamicBaseLevel = false
	d.mu.Unlock()

	lsm := func() string {
		d.mu.Lock()
		s := d.mu.versions.currentVersion().String()
		d.mu.Unlock()
		return s
	}
	expectLSM := func(expected string) {
		t.Helper()
		expected = strings.TrimSpace(expected)
		actual := strings.TrimSpace(lsm())
		if expected != actual {
			t.Fatalf("expected\n%s\nbut found\n%s", expected, actual)
		}
	}

	require.NoError(t, d.Set([]byte("b"), bytes.Repeat([]byte("b"), 100), nil))
	snap1 := d.NewSnapshot()
	defer func() { _ = snap1.Close() }()

	// Flush so that each version of "b" ends up in its own L0 table. If we
	// allowed both versions in the same L0 table, compaction could trivially
	// move the single L0 table to L1.
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("b"), bytes.Repeat([]byte("c"), 100), nil))
	snap2 := d.NewSnapshot()
	defer func() { _ = snap2.Close() }()

	require.NoError(t, d.DeleteRange([]byte("a"), []byte("d"), nil))
	snap3 := d.NewSnapshot()
	defer func() { _ = snap3.Close() }()

	if _, _, err := d.Get([]byte("b")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found, but found %v", err)
	}

	// Compact a few times to move the tables down to L3.
	for range 3 {
		require.NoError(t, d.Compact(context.Background(), []byte("b"), []byte("b\x00"), false))
	}
	expectLSM(`
L0.0:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L3:
  000009:[b#12,RANGEDEL-d#inf,RANGEDEL]`)

	require.NoError(t, d.Set([]byte("c"), bytes.Repeat([]byte("d"), 100), nil))

	require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
	expectLSM(`
L0.0:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L3:
  000013:[b#12,RANGEDEL-c#inf,RANGEDEL]
L4:
  000014:[c#13,SET-d#inf,RANGEDEL]
`)

	require.NoError(t, d.Compact(context.Background(), []byte("c"), []byte("c\x00"), false))
	expectLSM(`
L0.0:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L3:
  000013:[b#12,RANGEDEL-c#inf,RANGEDEL]
L5:
  000014:[c#13,SET-d#inf,RANGEDEL]
`)

	if _, _, err := d.Get([]byte("b")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found, but found %v", err)
	}

	require.NoError(t, d.Compact(context.Background(), []byte("a"), []byte("a\x00"), false))
	expectLSM(`
L1:
  000007:[a#12,RANGEDEL-b#inf,RANGEDEL]
L3:
  000013:[b#12,RANGEDEL-c#inf,RANGEDEL]
L5:
  000014:[c#13,SET-d#inf,RANGEDEL]
`)

	if v, _, err := d.Get([]byte("b")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found, but found %v [%s]", err, v)
	}
}

// BenchmarkRangeDelIterate measures the performance of iterating over a
// database whose keys are mostly covered by a range deletion.
func BenchmarkRangeDelIterate(b *testing.B) {
	for _, entries := range []int{10, 1000, 100000} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			for _, deleted := range []int{entries, entries - 1} {
				b.Run(fmt.Sprintf("deleted=%d", deleted), func(b *testing.B) {
					for _, snapshotCompact := range []bool{false, true} {
						b.Run(fmt.Sprintf("snapshotAndCompact=%t", snapshotCompact), func(b *testing.B) {
							benchmarkRangeDelIterate(b, entries, deleted, snapshotCompact)
						})
					}
				})
			}
		})
	}
}

func benchmarkRangeDelIterate(b *testing.B, entries, deleted int, snapshotCompact bool) {
	b.Helper()

	mem := vfs.NewMem()
	cache := NewCache(128 << 20) // 128 MB.
	defer cache.Unref()

	d, err := Open("", &Options{
		Cache:      cache,
		FS:         mem,
		DebugCheck: DebugCheckLevels,
		Logger:     testutils.Logger{T: b},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	makeKey := func(i int) []byte {
		return []byte(fmt.Sprintf("%09d", i))
	}

	// Create an sstable with N entries and ingest it. This is a fast way
	// to get a lot of entries into pebble.
	f, err := mem.Create("ext", vfs.WriteCategoryUnspecified)
	if err != nil {
		b.Fatal(err)
	}
	w := sstable.NewRawWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{
		BlockSize: 32 << 10, // 32 KB.
	})
	for i := range entries {
		key := base.MakeInternalKey(makeKey(i), 0, InternalKeyKindSet)
		if err := w.Add(key, nil, false /* forceObsolete */, base.KVMeta{}); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	if err := d.Ingest(context.Background(), []string{"ext"}); err != nil {
		b.Fatal(err)
	}

	// Some benchmarks test snapshots that force the range tombstone into the
	// same level as the covered data.
	// See https://github.com/cockroachdb/pebble/issues/1070.
	if snapshotCompact {
		s := d.NewSnapshot()
		defer func() { require.NoError(b, s.Close()) }()
	}

	// Create a range tombstone that deletes most (or all) of those entries.
	from := makeKey(0)
	to := makeKey(deleted)
	if err := d.DeleteRange(from, to, nil); err != nil {
		b.Fatal(err)
	}

	if snapshotCompact {
		require.NoError(b, d.Compact(context.Background(), makeKey(0), makeKey(entries), false))
	}

	b.ResetTimer()
	for range b.N {
		iter, _ := d.NewIter(nil)
		iter.SeekGE(from)
		if deleted < entries {
			if !iter.Valid() {
				b.Fatal("key not found")
			}
		} else if iter.Valid() {
			b.Fatal("unexpected key found")
		}
		if err := iter.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRangeDelFromEmptyKey proves that a range deletion from the empty key hides
// only its own range, also in a build with invariants, whose test iterators copy
// each span.
func TestRangeDelFromEmptyKey(t *testing.T) {
	d, err := Open("", &Options{FS: vfs.NewMem(), Logger: testutils.Logger{T: t}})
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	for _, key := range []string{"a", "c", "e"} {
		require.NoError(t, d.Set([]byte(key), nil, nil))
	}
	require.NoError(t, d.Flush())
	require.NoError(t, d.DeleteRange([]byte(""), []byte("b"), nil))
	require.NoError(t, d.DeleteRange([]byte("d"), []byte("f"), nil))
	require.NoError(t, d.Flush())

	// The test iterators copy a span at random.
	for range 100 {
		for key, want := range map[string]error{"a": ErrNotFound, "c": nil, "e": ErrNotFound} {
			_, closer, err := d.Get([]byte(key))
			require.ErrorIs(t, err, want, key)
			if err == nil {
				require.NoError(t, closer.Close())
			}
		}
		iter, err := d.NewIter(nil)
		require.NoError(t, err)
		require.True(t, iter.SeekGE([]byte("b")))
		require.Equal(t, "c", string(iter.Key()))
		require.False(t, iter.Next())
		require.NoError(t, iter.Close())
	}
}

// TestCompactRangeDelFromEmptyKey proves that a compaction applies each range
// deletion after one from the empty key.
func TestCompactRangeDelFromEmptyKey(t *testing.T) {
	for _, fmv := range []FormatMajorVersion{FormatMinSupported, FormatValueSeparation} {
		t.Run(fmv.String(), func(t *testing.T) {
			// A build with invariants copies the start key of a span at random.
			for range 100 {
				d, err := Open("", &Options{
					FS: vfs.NewMem(), Logger: testutils.Logger{T: t}, FormatMajorVersion: fmv,
					DisableAutomaticCompactions: true,
				})
				require.NoError(t, err)
				for _, key := range []string{"a", "c", "e"} {
					require.NoError(t, d.Set([]byte(key), nil, nil))
				}
				require.NoError(t, d.Flush())
				// Each table has one sequence number, which is a transform of its keys.
				require.NoError(t, d.DeleteRange([]byte(""), []byte("b"), nil))
				require.NoError(t, d.Flush())
				require.NoError(t, d.DeleteRange([]byte("d"), []byte("f"), nil))
				require.NoError(t, d.Flush())
				require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("z"), false))

				iter, err := d.NewIter(nil)
				require.NoError(t, err)
				require.True(t, iter.First())
				require.Equal(t, "c", string(iter.Key()))
				require.False(t, iter.Next())
				require.NoError(t, iter.Close())
				require.NoError(t, d.Close())
			}
		})
	}
}

// TestDeleteRangeFromEmptyKeyModel compares random histories with many range
// deletions from the empty key with a model. An empty start key must stay a key
// in each step: several places take a nil start for the end of an iteration.
func TestDeleteRangeFromEmptyKeyModel(t *testing.T) {
	seeds := uint64(5)
	if buildtags.Race {
		// The race detector makes a history many times slower.
		seeds = 1
	}
	for _, fmv := range []FormatMajorVersion{FormatMinSupported, FormatValueSeparation} {
		for seed := range seeds {
			t.Run(fmt.Sprintf("%s/%d", fmv, seed), func(t *testing.T) {
				defer leaktest.AfterTest(t)()
				testDeleteRangeFromEmptyKey(t, fmv, seed)
			})
		}
	}
}

func testDeleteRangeFromEmptyKey(t *testing.T, fmv FormatMajorVersion, seed uint64) {
	const memTableSize, keys = 64 << 10, 200
	rng := rand.New(rand.NewPCG(seed, 0))
	key := func() []byte { return fmt.Appendf(nil, "k%03d", rng.IntN(keys)) }
	fs := vfs.NewMem()
	open := func(dir string) *DB {
		opts := &Options{
			FS: fs, FormatMajorVersion: fmv, Logger: testutils.Logger{T: t},
			MemTableSize: memTableSize, L0CompactionThreshold: 2, LBaseMaxBytes: 1 << 10,
		}
		// Small tables on several levels, so that a compaction merges the range
		// deletions of many tables.
		for i := range opts.TargetFileSizes {
			opts.TargetFileSizes[i] = 1 << 10
		}
		d, err := Open(dir, opts)
		require.NoError(t, err)
		return d
	}
	check := func(what string, r Reader, model map[string]string) {
		want := slices.Sorted(maps.Keys(model))
		iter, err := r.NewIter(nil)
		require.NoError(t, err)
		var got, reversed []string
		for ok := iter.First(); ok; ok = iter.Next() {
			got = append(got, string(iter.Key()))
			require.Equal(t, model[string(iter.Key())], string(iter.Value()), "%s: %s", what, iter.Key())
		}
		for ok := iter.Last(); ok; ok = iter.Prev() {
			reversed = append(reversed, string(iter.Key()))
		}
		require.NoError(t, iter.Close())
		slices.Reverse(reversed)
		require.Equal(t, want, got, what)
		require.Equal(t, want, reversed, "%s, backward", what)
		for i := range keys {
			k := fmt.Sprintf("k%03d", i)
			value, closer, err := r.Get([]byte(k))
			if _, ok := model[k]; !ok {
				require.ErrorIs(t, err, ErrNotFound, "%s: Get(%s)", what, k)
				continue
			}
			require.NoError(t, err, "%s: Get(%s)", what, k)
			require.Equal(t, model[k], string(value), "%s: Get(%s)", what, k)
			require.NoError(t, closer.Close())
		}
	}

	d := open("db")
	model := map[string]string{}
	for step := range 400 {
		b, indexed := d.NewBatch(), rng.IntN(5) == 0
		if indexed {
			b = d.NewIndexedBatch()
		}
		next := maps.Clone(model)
		remove := func(start, end []byte) {
			require.NoError(t, b.DeleteRange(start, end, nil))
			maps.DeleteFunc(next, func(k, _ string) bool { return k >= string(start) && k < string(end) })
		}
		for op := range 1 + rng.IntN(8) {
			switch n := rng.IntN(20); {
			case n < 4:
				remove([]byte(""), key())
			case n < 6:
				start, end := key(), key()
				if bytes.Compare(start, end) > 0 {
					start, end = end, start
				}
				remove(start, end)
			case n == 6 && op == 0:
				// The batch does not go into the memtable, but beside it.
				k, value := key(), strings.Repeat("v", memTableSize)
				require.NoError(t, b.Set(k, []byte(value), nil))
				next[string(k)] = value
			default:
				k, value := key(), fmt.Sprintf("%d.%d", step, op)
				require.NoError(t, b.Set(k, []byte(value), nil))
				next[string(k)] = value
			}
		}
		if indexed {
			check(fmt.Sprintf("step %d, batch", step), b, next)
		}
		require.NoError(t, b.Commit(NoSync))
		require.NoError(t, b.Close())
		model = next

		switch n := rng.IntN(60); {
		case n < 8:
			require.NoError(t, d.Flush())
		case n < 10:
			require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("z"), false))
		case n == 10:
			dir := fmt.Sprintf("checkpoint-%d", step)
			require.NoError(t, d.Checkpoint(dir))
			c := open(dir)
			check(fmt.Sprintf("step %d, checkpoint", step), c, model)
			require.NoError(t, c.Close())
		case n == 11:
			// The next Open replays the WAL.
			require.NoError(t, d.Close())
			d = open("db")
		}
		if step%10 == 0 {
			check(fmt.Sprintf("step %d", step), d, model)
		}
	}
	require.NoError(t, d.Close())
	d = open("db")
	check("the end", d, model)
	require.NoError(t, d.Close())
}
