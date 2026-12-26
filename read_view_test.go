// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

func openReadViewDB(t *testing.T) *DB {
	d, err := Open("", &Options{
		DisableAutomaticCompactions: true,
		// The collector holds a read state for a moment, and with it old tables.
		DisableTableStats:     true,
		FormatMajorVersion:    internalFormatNewest,
		FS:                    vfs.NewMem(),
		L0StopWritesThreshold: 1000,
		// A memtable reuses the memory of a released one only if both have the same
		// size. Larger ones start small and grow.
		MemTableSize: 256 << 10,
		Logger:       testutils.Logger{T: t},
	})
	require.NoError(t, err)
	return d
}

// TestReadViewKeepsItsState proves that a ReadView reads the state of the moment
// when it was opened, whatever happens to its memtables and files, and that it
// releases both at its close.
func TestReadViewKeepsItsState(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	set := func(key, value string) { require.NoError(t, d.Set([]byte(key), []byte(value), NoSync)) }
	zombies := func() uint64 { return d.Metrics().Table.Physical.Zombie.Total().Count }
	compact := func() error { return d.Compact(t.Context(), []byte("a"), []byte("z"), false) }

	// "a" to "c" are in a table, and "d" is in the memtable.
	want := map[string]string{"a": "old", "b": "old", "c": "old", "d": "old"}
	for _, key := range []string{"a", "b", "c"} {
		set(key, "old")
	}
	require.NoError(t, d.Flush())
	require.NoError(t, compact())
	set("d", "old")

	view, err := d.NewReadView()
	require.NoError(t, err)
	checkIter := func(it *Iterator, step string) {
		got := map[string]string{}
		for valid := it.First(); valid; valid = it.Next() {
			got[string(it.Key())] = string(it.Value())
		}
		require.NoError(t, it.Error())
		require.Equal(t, want, got, step)
	}
	for _, step := range []struct {
		name string
		run  func() error
	}{
		{"open", func() error { return nil }},
		{"writes to the same memtable", func() error {
			set("a", "new")
			set("e", "new")
			return d.Delete([]byte("b"), NoSync)
		}},
		{"flush", d.Flush},
		// No snapshot keeps the old versions.
		{"compaction", compact},
		{"excise", func() error {
			return d.Excise(t.Context(), KeyRange{Start: []byte("c"), End: []byte("e")})
		}},
	} {
		require.NoError(t, step.run(), step.name)
		for _, key := range slices.Sorted(maps.Keys(want)) {
			value, closer, err := view.Get([]byte(key))
			require.NoError(t, err, "%s after %s", key, step.name)
			require.Equal(t, want[key], string(value), "%s after %s", key, step.name)
			require.NoError(t, closer.Close())
		}
		_, _, err := view.Get([]byte("e"))
		require.ErrorIs(t, err, ErrNotFound, step.name)
		it, err := view.NewIter(nil)
		require.NoError(t, err)
		checkIter(it, step.name)
		require.NoError(t, it.Close())
	}

	it, err := view.NewIter(nil)
	require.NoError(t, err)
	require.NoError(t, view.Close())
	checkIter(it, "close of the view")
	require.NotZero(t, zombies(), "tables that only the view needs")
	require.NoError(t, it.Close())
	require.Zero(t, zombies(), "tables that only the view needs")
	// Close returns an error if a memtable or a version is still in use.
	require.NoError(t, d.Close())
}

// TestReadViewSharesNothing proves that a ReadView can open, read and close while
// another goroutine holds the main lock, and that its reads do not write the
// reference count that all clients share.
func TestReadViewSharesNothing(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	defer func() { require.NoError(t, d.Close()) }()
	require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))
	require.NoError(t, d.Flush())

	// locked runs f with the main lock. A call that takes it hangs until the timeout
	// of the test.
	locked := func(f func()) {
		d.mu.Lock()
		defer d.mu.Unlock()
		f()
	}
	var view *ReadView
	var closer io.Closer
	var it *Iterator
	locked(func() {
		var err error
		view, err = d.NewReadView()
		require.NoError(t, err)
		if invariants.Enabled {
			require.Panics(t, view.state.unrefLocked)
		}
		shared := view.state.shared.refcnt.Load()
		var value []byte
		value, closer, err = view.Get([]byte("a"))
		require.NoError(t, err)
		require.Equal(t, "v", string(value))
		it, err = view.NewIter(nil)
		require.NoError(t, err)
		require.True(t, it.First())
		require.Equal(t, shared, view.state.shared.refcnt.Load(), "references with two open reads")
	})
	// The close of an iterator can take the lock, because read sampling can find work
	// for a compaction.
	require.NoError(t, closer.Close())
	require.NoError(t, it.Close())
	locked(func() { require.NoError(t, view.Close()) })
}

// TestReadViewReleasesMemory proves that the value of a Get stays right after the
// close of its view, while newer memtables reuse released memory, and that a closed
// view keeps no memtable after the last reader.
func TestReadViewReleasesMemory(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	defer func() { require.NoError(t, d.Close()) }()
	want := strings.Repeat("v", 1000)
	require.NoError(t, d.Set([]byte("a"), []byte(want), NoSync))
	// flushing keeps the flush away from the queue until the view is open.
	setFlushing := func(flushing bool) {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.mu.compact.flushing = flushing
		// The commit of the large batch could not start its flush, and later writes
		// would wait for it.
		d.maybeScheduleFlush()
	}
	setFlushing(true)
	// This batch does not fit into a memtable, so it goes into the queue itself.
	batch := d.NewBatch()
	require.NoError(t, batch.Set([]byte("b"), make([]byte, 200<<10), nil))
	require.NoError(t, batch.Commit(NoSync))
	view, err := d.NewReadView()
	require.NoError(t, err)
	setFlushing(false)
	// The large batch lies between two memtables.
	require.Len(t, view.state.memtables, 3)

	value, closer, err := view.Get([]byte("a"))
	require.NoError(t, err)
	require.NoError(t, view.Close())
	require.NotNil(t, view.state.shared)
	for range 4 {
		require.NoError(t, d.Set([]byte("a"), []byte(strings.Repeat("n", 1000)), NoSync))
		require.NoError(t, d.Flush())
	}
	require.Equal(t, want, string(value))
	require.NoError(t, closer.Close())

	require.Nil(t, view.state.memtables)
	require.Nil(t, view.state.current)
	require.Nil(t, view.state.shared)
	require.Nil(t, view.state.db)
}

// TestReadViewOpenAtDBClose proves that DB.Close reports a ReadView that is still
// open, and that a read of it then panics with ErrClosed.
func TestReadViewOpenAtDBClose(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))
	view, err := d.NewReadView()
	require.NoError(t, err)
	require.ErrorContains(t, d.Close(), "leaked iterators")
	require.PanicsWithError(t, ErrClosed.Error(), func() { _, _, _ = view.Get([]byte("a")) })
	require.PanicsWithError(t, ErrClosed.Error(), func() { _, _ = view.NewIter(nil) })
	require.NoError(t, view.Close())
}

// TestReadViewAfterClose proves that every use of a ReadView after its close
// returns ErrClosed.
func TestReadViewAfterClose(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	require.NoError(t, d.Set([]byte("a"), []byte("v"), NoSync))
	view, err := d.NewReadView()
	require.NoError(t, err)

	// With an open iterator, the close does not release the last reference.
	it, err := view.NewIter(nil)
	require.NoError(t, err)
	require.NoError(t, view.Close())
	_, _, err = view.Get([]byte("a"))
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, view.Close(), ErrClosed)
	require.NoError(t, it.Close())

	for _, seenClosed := range []bool{true, false} {
		// A read that looked at closed before the close goes on as if it was false.
		view.closed.Store(seenClosed)
		_, _, err := view.Get([]byte("a"))
		require.ErrorIs(t, err, ErrClosed)
		_, err = view.NewIter(nil)
		require.ErrorIs(t, err, ErrClosed)
	}

	require.NoError(t, d.Close())
	_, err = d.NewReadView()
	require.ErrorIs(t, err, ErrClosed)
}

// TestReadViewConcurrentClose proves that reads beside a flush and two calls of
// Close get the value of the view or ErrClosed, and that one Close succeeds.
func TestReadViewConcurrentClose(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d := openReadViewDB(t)
	defer func() { require.NoError(t, d.Close()) }()
	key := []byte("a")
	for round := range 1000 {
		if round%5 == 0 {
			// Each round adds two levels to L0.
			require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("b"), false))
		}
		want := fmt.Sprintf("value of round %03d", round)
		require.NoError(t, d.Set(key, []byte(want), NoSync))
		view, err := d.NewReadView()
		require.NoError(t, err)
		checkIter := func(it *Iterator) {
			if !it.First() || string(it.Value()) != want {
				t.Errorf("round %d: iterator at %q = %q, error %v", round, it.Key(), it.Value(), it.Error())
			}
		}
		if round%2 == 0 {
			// Only the view holds its state now, so its close releases the memory.
			require.NoError(t, d.Flush())
		}
		var closed, ready atomic.Int32
		var wg sync.WaitGroup
		run := func(f func() error) {
			wg.Go(func() {
				// The calls must meet within nanoseconds. A wake-up through a channel
				// takes longer, so wait without a sleep. The limit ends the wait if there
				// are fewer CPUs than calls.
				ready.Add(1)
				for range 20000 {
					if ready.Load() == 6 {
						break
					}
				}
				if err := f(); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("round %d: %v", round, err)
				}
			})
		}
		for range 2 {
			run(func() error {
				value, closer, err := view.Get(key)
				if err != nil {
					return err
				}
				if string(value) != want {
					t.Errorf("round %d: Get = %q", round, value)
				}
				return closer.Close()
			})
			run(func() error {
				it, err := view.NewIter(nil)
				if err != nil {
					return err
				}
				clone, err := it.Clone(CloneOptions{})
				if err != nil {
					return errors.CombineErrors(err, it.Close())
				}
				checkIter(it)
				err = it.Close()
				checkIter(clone)
				return errors.CombineErrors(err, clone.Close())
			})
			run(func() error {
				err := view.Close()
				if err == nil {
					closed.Add(1)
				}
				return err
			})
		}
		// The second memtable can take the memory of the first one.
		for range 2 {
			require.NoError(t, d.Flush())
			require.NoError(t, d.Set(key, []byte("a newer value, not of the view"), NoSync))
		}
		wg.Wait()
		require.EqualValues(t, 1, closed.Load())
	}
}
