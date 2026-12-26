// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
	"github.com/quadrant-ch/pebble/v2/internal/invariants"
	"github.com/quadrant-ch/pebble/v2/internal/testkeys"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/objstorage/remote"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/sstable/tablefilters/bloom"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

// getHistoryLocator is the locator of the external tables in a getHistory.
var getHistoryLocator = remote.MakeLocator("external")

// getHistory applies a random history to a database.
type getHistory struct {
	t       *testing.T
	rng     *rand.Rand
	db      *DB
	fs      vfs.FS
	remote  remote.Storage
	keys    []string
	ingests int
	// single holds, for each key that only gets SETs and SINGLEDELs, whether it
	// has a SET that no SINGLEDEL has removed. A second SET would break the
	// contract of SingleDelete.
	single map[string]bool
}

func (h *getHistory) value() []byte {
	n := h.rng.IntN(20)
	if h.rng.IntN(4) == 0 {
		n = 200 + h.rng.IntN(2000)
	}
	v := make([]byte, n+1)
	for i := range v {
		v[i] = byte('a' + h.rng.IntN(26))
	}
	return v
}

// span returns a random non-empty key range.
func (h *getHistory) span() (start, end string) {
	i := h.rng.IntN(len(h.keys) - 1)
	return h.keys[i], h.keys[min(i+1+h.rng.IntN(12), len(h.keys)-1)]
}

// write applies one random write to w.
func (h *getHistory) write(w Writer) {
	k := h.keys[h.rng.IntN(len(h.keys))]
	if live, ok := h.single[k]; ok {
		if live {
			require.NoError(h.t, w.SingleDelete([]byte(k), nil))
		} else {
			require.NoError(h.t, w.Set([]byte(k), h.value(), nil))
		}
		h.single[k] = !live
		return
	}
	switch p := h.rng.IntN(100); {
	case p < 50:
		require.NoError(h.t, w.Set([]byte(k), h.value(), nil))
	case p < 72:
		require.NoError(h.t, w.Merge([]byte(k), h.value(), nil))
	case p < 92:
		require.NoError(h.t, w.Delete([]byte(k), nil))
	case p < 97:
		start, end := h.span()
		require.NoError(h.t, w.DeleteRange([]byte(start), []byte(end), nil))
	default:
		// A range key must not change what a Get of a point key returns. Its bounds
		// must be prefixes.
		start, end := h.span()
		start, _, _ = strings.Cut(start, "@")
		end, _, _ = strings.Cut(end, "@")
		if start != end {
			require.NoError(h.t, w.RangeKeySet([]byte(start), []byte(end), []byte("@5"), h.value(), nil))
		}
	}
}

// fill writes random operations on the keys in [start, end) to w and closes it.
// It returns false if the table is empty.
func (h *getHistory) fill(w *sstable.Writer, start, end string) bool {
	if h.rng.IntN(2) == 0 {
		require.NoError(h.t, w.DeleteRange([]byte(start), []byte(end)))
	}
	cmp := h.db.opts.Comparer.Compare
	for _, k := range h.keys {
		if _, ok := h.single[k]; ok || cmp([]byte(k), []byte(start)) < 0 || cmp([]byte(k), []byte(end)) >= 0 {
			continue
		}
		switch h.rng.IntN(4) {
		case 0:
			require.NoError(h.t, w.Set([]byte(k), h.value()))
		case 1:
			require.NoError(h.t, w.Merge([]byte(k), h.value()))
		case 2:
			require.NoError(h.t, w.Delete([]byte(k)))
		}
	}
	require.NoError(h.t, w.Close())
	meta, err := w.Raw().Metadata()
	require.NoError(h.t, err)
	return meta.HasPointKeys || meta.HasRangeDelKeys
}

// ingest ingests a local table with random keys.
func (h *getHistory) ingest() {
	start, end := h.span()
	require.NoError(h.t, h.db.Ingest(context.Background(), []string{h.localTable(start, end)}))
}

// localTable returns the path of a new table with random operations on the
// keys in [start, end).
func (h *getHistory) localTable(start, end string) string {
	h.ingests++
	path := fmt.Sprintf("ext-%d", h.ingests)
	f, err := h.fs.Create(path, vfs.WriteCategoryUnspecified)
	require.NoError(h.t, err)
	h.fill(sstable.NewWriter(objstorageprovider.NewFileWritable(f),
		h.db.opts.MakeWriterOptions(0, h.db.TableFormat())), start, end)
	return path
}

// ingestAndExcise excises a random span and ingests a local table. Half of the
// time, it also ingests an external table in the span, with or without a fixed
// level, and the local table can reach out of the span on both sides.
func (h *getHistory) ingestAndExcise() {
	// The bounds of an excise must be prefixes.
	prefix := func(i int) string {
		p, _, _ := strings.Cut(h.keys[min(max(i, 0), len(h.keys)-1)], "@")
		return p
	}
	i := h.rng.IntN(len(h.keys))
	j := i + 1 + h.rng.IntN(12)
	start, end := prefix(i), prefix(j)
	if start == end {
		return
	}
	localStart, localEnd := start, end
	var external []ExternalFile
	if h.rng.IntN(2) == 0 {
		localStart, localEnd = prefix(i-h.rng.IntN(6)), prefix(j+h.rng.IntN(6))
		if h.rng.IntN(2) == 0 {
			// Without older data in the range, the local table can go to a low level.
			_, err := h.db.IngestAndExcise(context.Background(), nil, nil, nil,
				KeyRange{Start: []byte(localStart), End: []byte(localEnd)})
			require.NoError(h.t, err)
		}
		name := fmt.Sprintf("object-%d", h.ingests)
		object, err := h.remote.CreateObject(name)
		require.NoError(h.t, err)
		w := sstable.NewWriter(objstorageprovider.NewRemoteWritable(object),
			h.db.opts.MakeWriterOptions(0, h.db.TableFormat()))
		// An external table must not be empty.
		if h.fill(w, start, end) {
			size, err := h.remote.Size(name)
			require.NoError(h.t, err)
			external = []ExternalFile{{
				Locator: getHistoryLocator, ObjName: name, Size: uint64(size), Level: []uint8{0, 3, 4, 5, 6}[h.rng.IntN(5)],
				StartKey: []byte(start), EndKey: []byte(end), HasPointKey: true,
			}}
		}
	}
	_, err := h.db.IngestAndExcise(context.Background(), []string{h.localTable(localStart, localEnd)},
		nil /* shared */, external, KeyRange{Start: []byte(start), End: []byte(end)})
	require.NoError(h.t, err)
}

// check compares Get with an iterator for every key that r can hold.
func (h *getHistory) check(name string, r Reader) {
	want := map[string]string{}
	iter, err := r.NewIter(nil)
	require.NoError(h.t, err)
	for valid := iter.First(); valid; valid = iter.Next() {
		want[string(iter.Key())] = string(iter.Value())
	}
	require.NoError(h.t, iter.Close())
	for _, k := range h.keys {
		wantValue, exists := want[k]
		got, closer, err := r.Get([]byte(k))
		if !exists {
			require.ErrorIs(h.t, err, ErrNotFound, "%s: key %q with value %.20q", name, k, got)
			continue
		}
		require.NoError(h.t, err, "%s: key %q", name, k)
		require.Equal(h.t, wantValue, string(got), "%s: key %q", name, k)
		require.NoError(h.t, closer.Close())
	}
}

// TestGetMatchesIterator proves that Get returns what an iterator returns, for
// a database, its snapshots, read views and indexed batches, over random histories.
func TestGetMatchesIterator(t *testing.T) {
	defer leaktest.AfterTest(t)()

	const steps = 1500
	histories := uint64(16)
	if buildtags.Race {
		// The race detector makes a history many times slower. The compactions beside
		// the reads need only a few of them.
		histories = 3
	}
	// To replay a failure, set base to the seed in the name of the subtest.
	base := rand.Uint64()
	for n := range histories {
		seed := base + n
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 0))
			fs, external := vfs.NewMem(), remote.NewInMem()
			opts := &Options{
				Comparer:                    testkeys.Comparer,
				DisableAutomaticCompactions: rng.IntN(3) == 0,
				FS:                          fs,
				FormatMajorVersion:          FormatNewest,
				IteratorStack:               IteratorStackV1,
				L0CompactionThreshold:       1 + rng.IntN(4),
				L0StopWritesThreshold:       1000,
				LBaseMaxBytes:               16 << 10,
				Logger:                      testutils.Logger{T: t},
				MemTableSize:                32 << 10,
				MemTableStopWritesThreshold: 8,
				RemoteStorage: remote.MakeSimpleFactory(map[remote.Locator]remote.Storage{
					getHistoryLocator: external,
				}),
			}
			opts.TargetFileSizes[0] = 4 << 10
			for i := range opts.Levels {
				opts.Levels[i].BlockSize = 512
				if rng.IntN(2) == 0 {
					opts.Levels[i].TableFilterPolicy = func() TableFilterPolicy { return bloom.FilterPolicy(10) }
				}
			}
			d, err := Open("", opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, d.Close()) }()

			require.NoError(t, d.SetCreatorID(1))

			h := &getHistory{t: t, rng: rng, db: d, fs: fs, remote: external, single: map[string]bool{}}
			for i := range 60 {
				h.keys = append(h.keys, fmt.Sprintf("k%02d", i))
				for suffix := 9; i%3 == 0 && suffix > 0; suffix -= 4 {
					h.keys = append(h.keys, fmt.Sprintf("k%02d@%d", i, suffix))
				}
				if i%7 == 0 {
					h.single[h.keys[len(h.keys)-1]] = false
				}
			}

			view, err := d.NewReadView()
			require.NoError(t, err)
			var snapshots []*Snapshot
			for step := range steps {
				switch p := rng.IntN(1000); {
				case p < 930:
					h.write(d)
				case p < 950:
					require.NoError(t, d.Flush())
				case p < 960:
					h.ingest()
				case p < 975:
					// An excise removes keys that an open snapshot still needs.
					if len(snapshots) == 0 {
						h.ingestAndExcise()
					}
				case p < 980:
					start, end := h.span()
					require.NoError(t, d.Compact(context.Background(), []byte(start), []byte(end), false))
				case p < 986:
					snapshots = append(snapshots, d.NewSnapshot())
				default:
					if len(snapshots) > 0 {
						i := rng.IntN(len(snapshots))
						require.NoError(t, snapshots[i].Close())
						snapshots = slices.Delete(snapshots, i, i+1)
					}
				}
				if step%50 != 0 {
					continue
				}
				h.check("db", d)
				for i, s := range snapshots {
					h.check(fmt.Sprintf("snapshot %d", i), s)
				}
				h.check("view", view)
				if rng.IntN(3) == 0 {
					require.NoError(t, view.Close())
					view, err = d.NewReadView()
					require.NoError(t, err)
				}
				// The batch is dropped, so its writes must not count for the keys
				// of SingleDelete.
				b, single := d.NewIndexedBatch(), h.single
				h.single = map[string]bool{}
				for k := range single {
					h.single[k] = single[k]
				}
				for range rng.IntN(30) {
					h.write(b)
				}
				h.check("batch", b)
				h.single = single
				require.NoError(t, b.Close())
			}
			require.NoError(t, view.Close())
			for _, s := range snapshots {
				require.NoError(t, s.Close())
			}
		})
	}
}

// layeredStore opens a store with an older version of key "k" in the lowest
// level. Then l0 writes to a memtable that is flushed to L0, and mem to the
// next memtable. The block cache holds nothing, and onRead runs before each read
// of a table with the number of its file.
func layeredStore(t *testing.T, l0, mem func(w Writer) error, onRead func(table string) error) *DB {
	inject := errorfs.InjectorFunc(func(op errorfs.Op) error {
		if name, ok := strings.CutSuffix(filepath.Base(op.Path), ".sst"); ok && op.Kind == errorfs.OpFileReadAt {
			return onRead(name)
		}
		return nil
	})
	d, err := Open("", &Options{
		CacheSize:                   1,
		DisableAutomaticCompactions: true,
		DisableTableStats:           true,
		FS:                          errorfs.Wrap(vfs.NewMem(), inject),
		IteratorStack:               IteratorStackV1,
		Logger:                      testutils.Logger{T: t},
	})
	require.NoError(t, err)
	fill := func() {
		for i := range 2000 {
			require.NoError(t, d.Set(fmt.Appendf(nil, "k%04d", i), []byte("other"), NoSync))
		}
	}
	fill()
	require.NoError(t, d.Set([]byte("k"), []byte("old"), NoSync))
	require.NoError(t, d.Flush())
	require.NoError(t, d.Compact(context.Background(), []byte("a"), []byte("z"), false))
	fill()
	require.NoError(t, l0(d))
	require.NoError(t, d.Flush())
	require.NoError(t, mem(d))
	return d
}

// TestReadsWithManyLevels proves that Get and iterators return the right records
// for up to 28 levels, also when new options add a level, and that a Get allocates
// no memory for its levels if there are 24 or fewer.
func TestReadsWithManyLevels(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d, err := Open("", &Options{
		DisableAutomaticCompactions: true,
		DisableTableStats:           true,
		FS:                          vfs.NewMem(),
		IteratorStack:               IteratorStackV1,
		L0StopWritesThreshold:       1000,
		Logger:                      testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	rng := rand.New(rand.NewPCG(1, 0))
	key := func(i int) string { return fmt.Sprintf("k%03d", i) }
	want := map[string]string{}
	set := func(k, v string) {
		require.NoError(t, d.Set([]byte(k), []byte(v), NoSync))
		want[k] = v
	}
	// write writes a table that covers all keys, so each flush adds a level to L0.
	write := func(version int) {
		value := fmt.Sprintf("v%d", version)
		set("a", value)
		start := rng.IntN(100)
		end := start + 1 + rng.IntN(5)
		require.NoError(t, d.DeleteRange([]byte(key(start)), []byte(key(end)), NoSync))
		for i := start; i < end; i++ {
			delete(want, key(i))
		}
		for range 20 {
			k := key(rng.IntN(100))
			if rng.IntN(4) != 0 {
				set(k, value)
				continue
			}
			require.NoError(t, d.Delete([]byte(k), NoSync))
			delete(want, k)
		}
		set("z", value)
		require.NoError(t, d.Flush())
		// An iterator leaves out an empty memtable.
		set("m", value)
	}
	scan := func(it *Iterator) {
		forward, backward := map[string]string{}, map[string]string{}
		for valid := it.First(); valid; valid = it.NextPrefix() {
			forward[string(it.Key())] = string(it.Value())
		}
		require.NoError(t, it.Error())
		require.Equal(t, want, forward)
		for valid := it.Last(); valid; valid = it.Prev() {
			backward[string(it.Key())] = string(it.Value())
		}
		require.NoError(t, it.Error())
		require.Equal(t, want, backward)
	}

	write(0)
	require.NoError(t, d.Compact(context.Background(), []byte("a"), []byte("zz"), false))
	// The memtable and the lowest level are two levels more.
	for l0 := 1; l0+2 <= 28; l0++ {
		write(l0)
		for i := range 100 {
			value, exists := want[key(i)]
			got, closer, err := d.Get([]byte(key(i)))
			if !exists {
				require.ErrorIs(t, err, ErrNotFound, "%s with %d levels in L0", key(i), l0)
				continue
			}
			require.NoError(t, err)
			require.Equal(t, value, string(got), "%s with %d levels in L0", key(i), l0)
			require.NoError(t, closer.Close())
		}

		it, err := d.NewIter(nil)
		require.NoError(t, err)
		require.Len(t, it.merging.levels, l0+2)
		scan(it)
		// A new filter makes the iterator build its levels again.
		it.SetOptions(&IterOptions{SkipPoint: func([]byte) bool { return false }})
		scan(it)
		clone, err := it.Clone(CloneOptions{})
		require.NoError(t, err)
		require.NoError(t, it.Close())
		scan(clone)
		require.NoError(t, clone.Close())

		// The new options add the memtable to the levels.
		it, err = d.NewIter(&IterOptions{OnlyReadGuaranteedDurable: true})
		require.NoError(t, err)
		require.Len(t, it.merging.levels, l0+1)
		it.SetOptions(&IterOptions{})
		require.Len(t, it.merging.levels, l0+2)
		scan(it)
		require.NoError(t, it.Close())

		// The pools drop objects at random in race builds, and the checks of
		// invariants builds allocate.
		if invariants.Enabled || l0+2 > 24 {
			continue
		}
		require.Less(t, bytesPerGet(t, d, "a"), uint64(4<<10), "with %d levels", l0+2)
	}
}

// TestClosedIteratorLeavesNoLevels proves that the memory of a closed iterator
// holds nothing of the levels that the iterator used at any time. It must not run in
// parallel with other tests, because it looks at the memory after the pool got it.
func TestClosedIteratorLeavesNoLevels(t *testing.T) {
	defer leaktest.AfterTest(t)()

	opts := &Options{
		DisableAutomaticCompactions: true,
		DisableTableStats:           true,
		FS:                          vfs.NewMem(),
		IteratorStack:               IteratorStackV1,
		L0StopWritesThreshold:       1000,
		Logger:                      testutils.Logger{T: t},
	}
	opts.EnsureDefaults()
	d, err := Open("", opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	// check calls use between the build and the close of an iterator.
	check := func(it *Iterator, err error, use func(it *Iterator)) {
		t.Helper()
		require.NoError(t, err)
		alloc := it.alloc
		it.First()
		it.NextPrefix()
		use(it)
		it.First()
		it.NextPrefix()
		require.NoError(t, it.Close())
		require.True(t, reflect.ValueOf(&alloc.mlevels).Elem().IsZero(), "merging levels")
		require.True(t, reflect.ValueOf(&alloc.levels).Elem().IsZero(), "level iterators")
		require.True(t, reflect.ValueOf(&alloc.levelsPositioned).Elem().IsZero(), "positioned levels")
	}

	// With 23 levels or fewer in L0, all levels have room. With 24, only the level
	// iterators have it. With 25, none has.
	for l0 := 1; l0 <= 25; l0++ {
		require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))
		require.NoError(t, d.Set([]byte("b"), []byte("v"), NoSync))
		require.NoError(t, d.Flush())
		// An iterator leaves out an empty memtable.
		require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))

		it, err := d.NewIter(nil)
		check(it, err, func(it *Iterator) { require.Len(t, it.merging.levels, l0+1) })
		it, err = d.NewIter(nil)
		check(it, err, func(it *Iterator) {
			it.SetOptions(&IterOptions{OnlyReadGuaranteedDurable: true})
			require.Len(t, it.merging.levels, l0)
		})
		it, err = d.NewIter(&IterOptions{OnlyReadGuaranteedDurable: true})
		check(it, err, func(it *Iterator) {
			it.SetOptions(&IterOptions{})
			require.Len(t, it.merging.levels, l0+1)
		})
	}

	// One group of external tables has a level for each table.
	for _, tables := range []int{2, 24, 25} {
		group := make([]objstorage.ReadableFile, tables)
		for i := range group {
			key := fmt.Appendf(nil, "k%02d", i)
			name := fmt.Sprintf("external-%d-%d", tables, i)
			group[i] = openExternalTable(t, opts, name, sstable.TableFormatPebblev2, func(w *sstable.Writer) {
				require.NoError(t, w.Set(key, []byte("v")))
			})
		}
		it, err := NewExternalIter(opts, &IterOptions{}, [][]objstorage.ReadableFile{group})
		check(it, err, func(it *Iterator) { require.Len(t, it.alloc.merging.levels, tables) })
	}
}

// bytesPerGet returns the bytes that one Get of an existing key allocates. It is
// the smallest of some samples, because other goroutines allocate too.
func bytesPerGet(t *testing.T, d *DB, key string) uint64 {
	const samples, gets = 5, 20
	smallest := uint64(math.MaxUint64)
	for range samples {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range gets {
			_, closer, err := d.Get([]byte(key))
			require.NoError(t, err)
			require.NoError(t, closer.Close())
		}
		runtime.ReadMemStats(&after)
		smallest = min(smallest, (after.TotalAlloc-before.TotalAlloc)/gets)
	}
	return smallest
}

// operand is larger than a block, so the step to the next key reads a block.
var operand = strings.Repeat("+", 8<<10)

// setK, mergeK and keepK are the writes of a layeredStore to key "k".
func setK(w Writer) error   { return w.Set([]byte("k"), []byte("new"), NoSync) }
func mergeK(w Writer) error { return w.Merge([]byte("k"), []byte(operand), NoSync) }
func keepK(Writer) error    { return nil }

// TestGetStopsAtNewestVersion proves that Get reads no table that holds only
// older versions of the key, and that it reads such a table for a merge.
func TestGetStopsAtNewestVersion(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, tc := range []struct {
		name    string
		l0, mem func(Writer) error
		want    string
		tables  int
	}{
		{name: "newest in memory", l0: setK, mem: setK, want: "new", tables: 0},
		{name: "newest in L0", l0: setK, mem: keepK, want: "new", tables: 1},
		{name: "merge", l0: mergeK, mem: mergeK, want: "old" + operand + operand, tables: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			read := map[string]bool{}
			d := layeredStore(t, tc.l0, tc.mem, func(table string) error {
				mu.Lock()
				defer mu.Unlock()
				read[table] = true
				return nil
			})
			defer func() { require.NoError(t, d.Close()) }()

			mu.Lock()
			clear(read)
			mu.Unlock()
			require.Equal(t, tc.want, readValue(t, d))
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, read, tc.tables)
		})
	}
}

// TestGetReportsReadErrors proves that Get returns the error of any failed
// table read, and neither an older version, a part of a merge nor ErrNotFound.
func TestGetReportsReadErrors(t *testing.T) {
	defer leaktest.AfterTest(t)()

	errRead := errors.New("injected read error")
	for _, tc := range []struct {
		name string
		l0   func(Writer) error
		want string
	}{
		{name: "set in L0", l0: setK, want: "new"},
		{name: "merge in L0", l0: mergeK, want: "old" + operand},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failAt atomic.Int64
			d := layeredStore(t, tc.l0, keepK, func(string) error {
				if failAt.Add(-1) == 0 {
					return errRead
				}
				return nil
			})
			defer func() { require.NoError(t, d.Close()) }()

			require.Equal(t, tc.want, readValue(t, d))
			view, err := d.NewReadView()
			require.NoError(t, err)
			defer func() { require.NoError(t, view.Close()) }()
			for _, r := range []Reader{d, view} {
				for n := int64(1); ; n++ {
					failAt.Store(n)
					v, closer, err := r.Get([]byte("k"))
					if err != nil {
						require.ErrorIs(t, err, errRead)
						continue
					}
					require.Equal(t, tc.want, string(v))
					require.NoError(t, closer.Close())
					require.Positive(t, failAt.Load(), "a read failed, but Get returned a value")
					require.Greater(t, n, int64(1), "no read failed")
					break
				}
			}
		})
	}
}

// TestGetRangeDeletionInFilteredTable proves that a range deletion hides an
// older version of the key if the Bloom filter of its table excludes the key.
func TestGetRangeDeletionInFilteredTable(t *testing.T) {
	defer leaktest.AfterTest(t)()

	opts := &Options{
		DisableAutomaticCompactions: true,
		FS:                          vfs.NewMem(),
		IteratorStack:               IteratorStackV1,
		Logger:                      testutils.Logger{T: t},
	}
	opts.Levels[0].TableFilterPolicy = func() TableFilterPolicy { return bloom.FilterPolicy(10) }
	d, err := Open("", opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	require.NoError(t, d.Set([]byte("k"), []byte("old"), NoSync))
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))
	require.NoError(t, d.DeleteRange([]byte("j"), []byte("l"), NoSync))
	require.NoError(t, d.Set([]byte("z"), []byte("v"), NoSync))
	require.NoError(t, d.Flush())
	hits := d.Metrics().Filter.Hits
	_, _, err = d.Get([]byte("k"))
	require.ErrorIs(t, err, ErrNotFound)
	require.Greater(t, d.Metrics().Filter.Hits, hits, "the filter did not exclude the key")
}
