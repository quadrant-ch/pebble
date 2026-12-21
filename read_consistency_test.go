// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

//nolint:testpackage // The schedules below need the DB's private testing hooks.
package pebble

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// The tests in this file force three interleavings of reads with writes,
// flushes and ingests that previously returned inconsistent results. Each
// runs on the minimum supported format and on FormatValueSeparation, the
// newest format that v2.1.7 can open, with both iterator stacks. Testing hooks
// only pause the reader or writer at a fixed point. They do not change any
// database state.

// consistencyConfig is one combination of format and iterator stack.
type consistencyConfig struct {
	format FormatMajorVersion
	stack  IteratorStack
}

// String names the configuration in subtest names.
func (c consistencyConfig) String() string {
	return fmt.Sprintf("format=%d/stack=%d", c.format, c.stack)
}

// consistencyConfigs returns every combination the tests cover.
func consistencyConfigs() []consistencyConfig {
	configs := make([]consistencyConfig, 0, 4)
	for _, format := range []FormatMajorVersion{FormatMinSupported, FormatValueSeparation} {
		for _, stack := range []IteratorStack{IteratorStackV1, IteratorStackV2} {
			configs = append(configs, consistencyConfig{format: format, stack: stack})
		}
	}
	return configs
}

// options returns options for an in-memory store with this configuration.
func (c consistencyConfig) options(t *testing.T) *Options {
	opts := new(Options)
	opts.FS = vfs.NewMem()
	opts.FormatMajorVersion = c.format
	opts.IteratorStack = c.stack
	opts.DisableAutomaticCompactions = true
	opts.Logger = testutils.Logger{T: t}
	return opts
}

// oneShot runs fn the first time the returned hook is called after arm.
type oneShot struct {
	armed atomic.Bool
	fn    func()
	ran   atomic.Bool
}

// hook returns the function to install as a testing hook.
func (o *oneShot) hook() func() {
	return func() {
		if o.armed.CompareAndSwap(true, false) {
			o.fn()
			o.ran.Store(true)
		}
	}
}

// arm makes the next hook call run fn.
func (o *oneShot) arm(fn func()) {
	o.fn = fn
	o.ran.Store(false)
	o.armed.Store(true)
}

// readKeys returns the keys that reader r sees, in order.
func readKeys(t *testing.T, r Reader) []string {
	t.Helper()
	iter, err := r.NewIter(nil)
	require.NoError(t, err)
	var keys []string
	for valid := iter.First(); valid; valid = iter.Next() {
		keys = append(keys, string(iter.Key()))
	}
	require.NoError(t, iter.Close())
	return keys
}

// readValue returns the value of key k in reader r, or "" if it is missing.
func readValue(t *testing.T, r Reader, k string) string {
	t.Helper()
	v, closer, err := r.Get([]byte(k))
	if err != nil {
		require.ErrorIs(t, err, ErrNotFound)
		return ""
	}
	s := string(v)
	require.NoError(t, closer.Close())
	return s
}

// TestReadDuringOverwriteFlushAndCompaction pauses a read after it starts and
// before it pins the LSM, overwrites the key, then flushes and compacts. The
// read must return the old or the new value, never no value, for Get, scans
// and indexed batch reads.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestReadDuringOverwriteFlushAndCompaction(t *testing.T) {
	defer leaktest.AfterTest(t)()

	readers := []struct {
		name string
		read func(t *testing.T, d *DB) string
	}{
		{name: "get", read: func(t *testing.T, d *DB) string { return readValue(t, d, "k") }},
		{name: "scan", read: func(t *testing.T, d *DB) string {
			iter, err := d.NewIter(nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, iter.Close()) }()
			if !iter.SeekGE([]byte("k")) || string(iter.Key()) != "k" {
				return ""
			}
			return string(iter.Value())
		}},
		{name: "indexed-batch-get", read: func(t *testing.T, d *DB) string {
			b := d.NewIndexedBatch()
			defer func() { require.NoError(t, b.Close()) }()
			require.NoError(t, b.Set([]byte("other"), []byte("staged"), nil))
			return readValue(t, b, "k")
		}},
	}
	for _, c := range consistencyConfigs() {
		for _, r := range readers {
			t.Run(c.String()+"/"+r.name, func(t *testing.T) {
				var pause oneShot
				opts := c.options(t)
				opts.private.testingBeforeIterLoadReadStateFunc = pause.hook()
				d, err := Open("", opts)
				require.NoError(t, err)
				defer func() { require.NoError(t, d.Close()) }()

				// The snapshot keeps the compaction from zeroing the new value's
				// seqnum, which would make it visible to any read.
				barrier := d.NewSnapshot()
				defer func() { require.NoError(t, barrier.Close()) }()
				require.NoError(t, d.Set([]byte("k"), []byte("old"), Sync))
				require.NoError(t, d.Flush())
				require.NoError(t, d.Compact(context.Background(), []byte("a"), []byte("z"), false))

				pause.arm(func() {
					require.NoError(t, d.Set([]byte("k"), []byte("new"), Sync))
					require.NoError(t, d.Flush())
					require.NoError(t, d.Compact(context.Background(), []byte("a"), []byte("z"), false))
				})
				got := r.read(t, d)
				require.True(t, pause.ran.Load(), "the read did not reach the pause")
				require.Contains(t, []string{"old", "new"}, got, "the read saw neither value")
				require.Equal(t, "new", readValue(t, d, "k"))
			})
		}
	}
}

// ingestKey ingests a table holding key k into d.
func ingestKey(t *testing.T, d *DB, fs vfs.FS, k string) {
	t.Helper()
	path := "ext-" + k
	f, err := fs.Create(path, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, d.TableFormat()))
	require.NoError(t, w.Set([]byte(k), []byte("ingested")))
	require.NoError(t, w.Close())
	require.NoError(t, d.Ingest(context.Background(), []string{path}))
}

// TestIterDuringIngestThenWrite pauses iterator creation after it pins the
// read state, then ingests a key and writes a later key with sync. The
// iterator must see an ordered prefix of the completed writes: it may miss the
// ingest and the write, or only the write, but it must not see the write
// without the ingest.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestIterDuringIngestThenWrite(t *testing.T) {
	defer leaktest.AfterTest(t)()

	valid := [][]string{{"k"}, {"a", "k"}, {"a", "k", "z"}}
	for _, c := range consistencyConfigs() {
		for _, indexed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/indexed=%t", c, indexed), func(t *testing.T) {
				var pause oneShot
				opts := c.options(t)
				opts.private.testingAfterLoadReadStateAndSeqNumFunc = pause.hook()
				d, err := Open("", opts)
				require.NoError(t, err)
				defer func() { require.NoError(t, d.Close()) }()
				require.NoError(t, d.Set([]byte("k"), []byte("v"), Sync))

				pause.arm(func() {
					ingestKey(t, d, opts.FS, "a")
					require.NoError(t, d.Set([]byte("z"), []byte("v"), Sync))
				})
				var r Reader = d
				if indexed {
					b := d.NewIndexedBatch()
					defer func() { require.NoError(t, b.Close()) }()
					r = b
				}
				got := readKeys(t, r)
				require.True(t, pause.ran.Load(), "the iterator did not reach the pause")
				require.True(t, slices.ContainsFunc(valid, func(v []string) bool { return slices.Equal(v, got) }),
					"the iterator saw %v, which is not a prefix of the completed writes", got)
				require.Equal(t, []string{"a", "k", "z"}, readKeys(t, d))
			})
		}
	}
}

// TestSnapshotBetweenApplyAndPublish pauses an overwrite after it is applied
// to the memtable that also holds the old value, and before its seqnum is
// published, then flushes concurrently and opens a snapshot. The snapshot must
// keep the old value, and the writer and the flush must finish once the overwrite is published.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestSnapshotBetweenApplyAndPublish(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, c := range consistencyConfigs() {
		t.Run(c.String(), func(t *testing.T) {
			blocker := newPublishBlocker()
			opts := c.options(t)
			opts.private.testingBeforePublishFunc = blocker.hook()
			d, err := Open("", opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, d.Close()) }()

			// The old value stays in the memtable, so the flush sees both values.
			// A flush that ran before the overwrite is published would drop the
			// old value, which the snapshot below still needs.
			require.NoError(t, d.Set([]byte("k"), []byte("old"), Sync))

			blocker.enable()
			written := make(chan error, 1)
			go func() { written <- d.Set([]byte("k"), []byte("new"), Sync) }()
			<-blocker.entered

			flushed, err := d.AsyncFlush()
			require.NoError(t, err)
			// A manual compaction waits for the flush. Without the fix, the flush
			// and compaction finish here and drop the old value. With the fix,
			// the flush waits for the publish, so the compaction stops at its
			// deadline. The outcome is checked through the snapshot below, not
			// through the compaction.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err = d.Compact(ctx, []byte("a"), []byte("z"), false)
			cancel()
			if err != nil {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			snap := d.NewSnapshot()
			blocker.unblock()
			require.NoError(t, <-written)
			<-flushed

			require.Equal(t, "old", readValue(t, snap, "k"))
			require.Equal(t, []string{"k"}, readKeys(t, snap))
			require.NoError(t, snap.Close())
			require.Equal(t, "new", readValue(t, d, "k"))
		})
	}
}
