// Copyright 2023 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package objiotracing_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"unsafe"

	"github.com/cockroachdb/errors"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider/objiotracing"
	"github.com/quadrant-ch/pebble/v2/sstable/block/blockkind"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// Event is an alias for objiotracing.Event.
type Event = objiotracing.Event

const eventSize = int(unsafe.Sizeof(Event{}))

// TestTracing tests that database operations are traced with the expected
// metadata.
func TestTracing(t *testing.T) {
	if !objiotracing.Enabled {
		t.Skipf("test can only be run under pebble_obj_io_tracing build tag")
	}
	fs := vfs.NewMem()
	d, err := pebble.Open("", &pebble.Options{FS: fs})
	require.NoError(t, err)

	require.NoError(t, d.Set([]byte("a"), []byte("aaa"), nil))
	require.NoError(t, d.Set([]byte("b"), []byte("bbb"), nil))
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("c"), []byte("ccc"), nil))
	require.NoError(t, d.Flush())
	require.NoError(t, d.Compact(
		context.Background(), []byte("a"), []byte("z"), false /* parallelize */))
	require.NoError(t, d.Set([]byte("b"), []byte("bbb2"), nil))
	require.NoError(t, d.Set([]byte("c"), []byte("ccc2"), nil))
	require.NoError(t, d.Set([]byte("d"), []byte("ddd"), nil))
	require.NoError(t, d.Flush())
	require.NoError(t, d.Compact(
		context.Background(), []byte("a"), []byte("z"), false /* parallelize */))
	require.NoError(t, d.Close())

	collectEvents := func() []Event {
		t.Helper()

		list, err := fs.List("")
		require.NoError(t, err)

		var events []Event
		for _, f := range list {
			if strings.HasPrefix(f, "IOTRACES-") {
				file, err := fs.Open(f)
				require.NoError(t, err)
				data, err := io.ReadAll(file)
				require.NoError(t, file.Close())
				require.NoError(t, err)
				// Remove the file so we don't read these events again later.
				require.NoError(t, fs.Remove(f))
				if len(data) == 0 {
					continue
				}
				require.Equal(t, 0, len(data)%eventSize)
				p := unsafe.Pointer(&data[0])
				asEvents := unsafe.Slice((*Event)(p), len(data)/eventSize)
				events = append(events, asEvents...)
			}
		}
		if testing.Verbose() {
			t.Logf("collected events:")
			for _, e := range events {
				t.Logf("  %#v", e)
			}
		}
		return events
	}
	events := collectEvents()
	num := func(check func(e Event) bool) int {
		res := 0
		for _, e := range events {
			if check(e) {
				res += 1
			}
		}
		return res
	}
	// Check that we saw at least a few reads and writes.
	// TODO(radu): check more fields when they are populated.
	require.Greater(t, num(func(e Event) bool { return e.Op == objiotracing.ReadOp }), 5)
	require.Greater(t, num(func(e Event) bool { return e.Op == objiotracing.WriteOp }), 5)

	// We should see writes at L0 and L7.
	require.Positive(t, num(func(e Event) bool { return e.Op == objiotracing.WriteOp && e.LevelPlusOne == 1 }))
	require.Positive(t, num(func(e Event) bool { return e.Op == objiotracing.WriteOp && e.LevelPlusOne == 7 }))

	// Check that we saw writes for flushing and for compaction.
	require.Positive(t, num(func(e Event) bool { return e.Reason == objiotracing.ForFlush }))
	require.Positive(t, num(func(e Event) bool { return e.Reason == objiotracing.ForCompaction }))

	// Check that offset is set on reads & writes as expected.
	require.Positive(t, num(func(e Event) bool { return e.Op == objiotracing.ReadOp && e.Offset > 0 }))
	require.Positive(t, num(func(e Event) bool { return e.Op == objiotracing.WriteOp && e.Offset > 0 }))

	// Check that the FileNums are set and that we see at least two different files.
	fileNums := make(map[base.DiskFileNum]int)
	for _, e := range events {
		require.NotZero(t, e.FileNum)
		fileNums[e.FileNum] += 1
	}
	require.GreaterOrEqual(t, len(fileNums), 2)

	// Open again and do some reads.
	d, err = pebble.Open("", &pebble.Options{FS: fs})
	require.NoError(t, err)
	for _, k := range []string{"0", "a", "d", "ccc", "b"} {
		_, closer, err := d.Get([]byte(k))
		if errors.Is(err, pebble.ErrNotFound) {
			continue
		}
		require.NoError(t, err)
		require.NoError(t, closer.Close())
	}
	require.NoError(t, d.Close())
	events = collectEvents()
	// Expect L6 data block reads.
	require.Positive(t, num(func(e Event) bool {
		return e.Op == objiotracing.ReadOp && e.BlockKind == blockkind.SSTableData && e.LevelPlusOne == 7
	}))
}
