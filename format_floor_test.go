// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// snapshotDir returns the name and contents of every file below dir.
func snapshotDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()

	files := make(map[string]string)
	require.NoError(t, fs.WalkDir(root.FS(), ".", func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, err := fs.ReadFile(root.FS(), path)
		if err != nil {
			return err
		}
		files[path] = string(data)
		return nil
	}))
	return files
}

// diskOptions returns options for a store on disk at the minimum supported
// format.
func diskOptions() *pebble.Options {
	opts := new(pebble.Options)
	opts.FS = vfs.Default
	opts.FormatMajorVersion = pebble.FormatMinSupported
	return opts
}

// writeFloorStore creates a store at the minimum supported format with flushed
// tables and unflushed WAL records, then closes it.
func writeFloorStore(t *testing.T, dir string) {
	t.Helper()
	d, err := pebble.Open(dir, diskOptions())
	require.NoError(t, err)
	for i := range 100 {
		require.NoError(t, d.Set(fmt.Appendf(nil, "key%03d", i), []byte("flushed"), pebble.Sync))
	}
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("wal"), []byte("unflushed"), pebble.Sync))
	require.NoError(t, d.Close())
}

// lowerFormatMarker rewrites the store's format version marker to the version
// below the supported floor, as an older release would have left it.
func lowerFormatMarker(t *testing.T, dir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "marker.format-version.*"))
	require.NoError(t, err)
	require.Len(t, matches, 1)
	old := matches[0]
	prefix, value, ok := strings.Cut(filepath.Base(old), ".format-version.")
	require.True(t, ok)
	iter, _, ok := strings.Cut(value, ".")
	require.True(t, ok)
	name := fmt.Sprintf("%s.format-version.%s.%03d", prefix, iter, pebble.FormatMinSupported-1)
	require.NoError(t, os.Rename(old, filepath.Join(dir, name)))
}

// makeFormatVersion1Layout replaces the store's markers with a CURRENT file, as
// stores at format major version 1 used.
func makeFormatVersion1Layout(t *testing.T, dir string) {
	t.Helper()
	markers, err := filepath.Glob(filepath.Join(dir, "marker.*"))
	require.NoError(t, err)
	require.Len(t, markers, 2)
	for _, m := range markers {
		require.NoError(t, os.Remove(m))
	}
	manifests, err := filepath.Glob(filepath.Join(dir, "MANIFEST-*"))
	require.NoError(t, err)
	require.Len(t, manifests, 1)
	current := filepath.Base(manifests[0]) + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "CURRENT"), []byte(current), 0o600))
}

// TestOpenBelowFormatFloor checks that stores below the minimum supported
// format fail to open with a clear error, without being upgraded, truncated
// or replaced.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestOpenBelowFormatFloor(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, dir string)
		errMsg string
	}{
		{
			name:   "older-format-marker",
			mutate: lowerFormatMarker,
			errMsg: fmt.Sprintf("format major version %d which is no longer supported",
				pebble.FormatMinSupported-1),
		},
		{
			name:   "format-version-1-current-file",
			mutate: makeFormatVersion1Layout,
			errMsg: "format major version 1, which is no longer supported",
		},
	} {
		//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeFloorStore(t, dir)
			tc.mutate(t, dir)
			before := snapshotDir(t, dir)

			readOnly := new(pebble.Options)
			readOnly.FS = vfs.Default
			readOnly.ReadOnly = true
			newest := new(pebble.Options)
			newest.FS = vfs.Default
			newest.FormatMajorVersion = pebble.FormatNewest
			for _, opts := range []*pebble.Options{diskOptions(), readOnly, newest} {
				d, err := pebble.Open(dir, opts)
				if err == nil {
					require.NoError(t, d.Close())
				}
				require.ErrorContains(t, err, tc.errMsg)
				require.Equal(t, before, snapshotDir(t, dir), "opening modified the store")
			}
		})
	}
}

// readTableFormat returns the format of the table at path.
func readTableFormat(t *testing.T, path string) sstable.TableFormat {
	t.Helper()
	f, err := vfs.Default.Open(path)
	require.NoError(t, err)
	readable, err := objstorage.NewSimpleReadable(f)
	require.NoError(t, err)
	var readerOpts sstable.ReaderOptions
	r, err := sstable.NewReader(context.Background(), readable, readerOpts)
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	format, err := r.TableFormat()
	require.NoError(t, err)
	return format
}

// countOldTables returns how many live tables in the store at dir are in the
// TableFormatPebblev1 format.
func countOldTables(t *testing.T, d *pebble.DB, dir string) int {
	t.Helper()
	levels, err := d.SSTables()
	require.NoError(t, err)
	n := 0
	for _, level := range levels {
		for i := range level {
			path := base.MakeFilepath(vfs.Default, dir, base.FileTypeTable, level[i].BackingSSTNum)
			if readTableFormat(t, path) == sstable.TableFormatPebblev1 {
				n++
			}
		}
	}
	return n
}

// writeOldTable writes keys to a table at path in the oldest table format that
// stores at the minimum supported format accept, and returns the expected
// contents.
func writeOldTable(t *testing.T, path string) map[string]string {
	t.Helper()
	opts := diskOptions()
	opts.EnsureDefaults()
	f, err := vfs.Default.Create(path, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	format := pebble.FormatMinSupported.MinTableFormat()
	require.Equal(t, sstable.TableFormatPebblev1, format)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), opts.MakeWriterOptions(0, format))
	want := make(map[string]string)
	for i := range 50 {
		k, v := fmt.Sprintf("old%03d", i), fmt.Sprintf("value%d", i)
		require.NoError(t, w.Set([]byte(k), []byte(v)))
		want[k] = v
	}
	require.NoError(t, w.Close())
	require.Equal(t, sstable.TableFormatPebblev1, readTableFormat(t, path))
	return want
}

// checkContents checks the store's format and contents.
func checkContents(t *testing.T, d *pebble.DB, want map[string]string) {
	t.Helper()
	require.Equal(t, pebble.FormatMinSupported, d.FormatMajorVersion())
	iter, err := d.NewIter(nil)
	require.NoError(t, err)
	got := make(map[string]string)
	for valid := iter.First(); valid; valid = iter.Next() {
		got[string(iter.Key())] = string(iter.Value())
	}
	require.NoError(t, iter.Close())
	require.Equal(t, want, got)
}

// TestOlderTableFormatInSupportedStore checks that a store at the minimum
// supported format keeps reading a table written in the oldest table format it
// accepts, across reopen, checkpoint restore and compaction, without changing
// the store's format.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestOlderTableFormatInSupportedStore(t *testing.T) {
	defer leaktest.AfterTest(t)()

	root := t.TempDir()
	dir := filepath.Join(root, "db")
	opts := func() *pebble.Options {
		o := diskOptions()
		o.DisableAutomaticCompactions = true
		return o
	}
	d, err := pebble.Open(dir, opts())
	require.NoError(t, err)

	external := filepath.Join(root, "old.sst")
	want := writeOldTable(t, external)
	require.NoError(t, d.Ingest(context.Background(), []string{external}))
	// Interleave newer keys with the old table's keys so that compaction must
	// merge the old table with newer tables.
	for i := range 50 {
		k, v := fmt.Sprintf("old%03d-new", i), fmt.Sprintf("value%d", i)
		require.NoError(t, d.Set([]byte(k), []byte(v), pebble.Sync))
		want[k] = v
	}
	require.NoError(t, d.Flush())
	checkContents(t, d, want)
	require.Equal(t, 1, countOldTables(t, d, dir))

	// Reopen the store.
	require.NoError(t, d.Close())
	d, err = pebble.Open(dir, opts())
	require.NoError(t, err)
	checkContents(t, d, want)
	require.Equal(t, 1, countOldTables(t, d, dir))

	// Restore a checkpoint and compact the restored copy.
	checkpoint := filepath.Join(root, "checkpoint")
	require.NoError(t, d.Checkpoint(checkpoint, pebble.WithFlushedWAL()))
	require.NoError(t, d.Close())

	restored, err := pebble.Open(checkpoint, opts())
	require.NoError(t, err)
	checkContents(t, restored, want)
	require.Equal(t, 1, countOldTables(t, restored, checkpoint))

	require.NoError(t, restored.Compact(context.Background(), []byte("a"), []byte("z"), true))
	checkContents(t, restored, want)
	require.Zero(t, countOldTables(t, restored, checkpoint),
		"compaction should rewrite the old table in the store's table format")
	require.NoError(t, restored.Close())

	// The compacted copy reopens at the same format.
	restored, err = pebble.Open(checkpoint, opts())
	require.NoError(t, err)
	checkContents(t, restored, want)
	require.NoError(t, restored.Close())
}
