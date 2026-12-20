// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble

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

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// snapshotDir returns the name and contents of every file below dir.
func snapshotDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	require.NoError(t, filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		files[rel] = string(data)
		return nil
	}))
	return files
}

// writeFloorStore creates a store at the minimum supported format with flushed
// tables and unflushed WAL records, then closes it.
func writeFloorStore(t *testing.T, dir string) {
	t.Helper()
	d, err := Open(dir, &Options{FS: vfs.Default, FormatMajorVersion: FormatMinSupported})
	require.NoError(t, err)
	for i := range 100 {
		require.NoError(t, d.Set([]byte(fmt.Sprintf("key%03d", i)), []byte("flushed"), Sync))
	}
	require.NoError(t, d.Flush())
	require.NoError(t, d.Set([]byte("wal"), []byte("unflushed"), Sync))
	require.NoError(t, d.Close())
}

// TestOpenBelowFormatFloor checks that stores below the minimum supported
// format fail to open with a clear error, without being upgraded, truncated
// or replaced.
func TestOpenBelowFormatFloor(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, tc := range []struct {
		name string
		// mutate turns a valid store into one that appears to be below the
		// supported floor.
		mutate func(t *testing.T, dir string)
		errMsg string
	}{
		{
			// Format major version 12 (FormatPrePebblev1Marked) predates the
			// floor. Rewrite the version marker as an older release would have
			// left it.
			name: "older-format-marker",
			mutate: func(t *testing.T, dir string) {
				matches, err := filepath.Glob(filepath.Join(dir, "marker.format-version.*"))
				require.NoError(t, err)
				require.Len(t, matches, 1)
				old := matches[0]
				prefix, value, ok := strings.Cut(filepath.Base(old), ".format-version.")
				require.True(t, ok)
				iter, _, ok := strings.Cut(value, ".")
				require.True(t, ok)
				name := fmt.Sprintf("%s.format-version.%s.%03d", prefix, iter, FormatMinSupported-1)
				require.NoError(t, os.Rename(old, filepath.Join(dir, name)))
			},
			errMsg: fmt.Sprintf("format major version %d which is no longer supported", FormatMinSupported-1),
		},
		{
			// Format major version 1 stores use a CURRENT file instead of the
			// manifest and format version markers.
			name: "format-version-1-current-file",
			mutate: func(t *testing.T, dir string) {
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
				require.NoError(t, os.WriteFile(filepath.Join(dir, "CURRENT"), []byte(current), 0o644))
			},
			errMsg: "format major version 1, which is no longer supported",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeFloorStore(t, dir)
			tc.mutate(t, dir)
			before := snapshotDir(t, dir)

			for _, opts := range []*Options{
				{FS: vfs.Default},
				{FS: vfs.Default, ReadOnly: true},
				{FS: vfs.Default, FormatMajorVersion: FormatNewest},
			} {
				d, err := Open(dir, opts)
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
	r, err := sstable.NewReader(context.Background(), readable, sstable.ReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	format, err := r.TableFormat()
	require.NoError(t, err)
	return format
}

// tableFormats returns the format of each live table in the store, by file
// number.
func tableFormats(t *testing.T, d *DB, dir string) map[base.DiskFileNum]sstable.TableFormat {
	t.Helper()
	levels, err := d.SSTables()
	require.NoError(t, err)
	formats := make(map[base.DiskFileNum]sstable.TableFormat)
	for _, level := range levels {
		for _, info := range level {
			path := base.MakeFilepath(vfs.Default, dir, base.FileTypeTable, info.BackingSSTNum)
			formats[info.BackingSSTNum] = readTableFormat(t, path)
		}
	}
	return formats
}

// TestOlderTableFormatInSupportedStore checks that a store at the minimum
// supported format keeps reading a table written in the oldest table format it
// accepts, across reopen, checkpoint restore and compaction, without changing
// the store's format.
func TestOlderTableFormatInSupportedStore(t *testing.T) {
	defer leaktest.AfterTest(t)()

	root := t.TempDir()
	dir := filepath.Join(root, "db")
	minFormat := FormatMinSupported.MinTableFormat()
	require.Equal(t, sstable.TableFormatPebblev1, minFormat)

	opts := func() *Options {
		return &Options{
			FS:                          vfs.Default,
			FormatMajorVersion:          FormatMinSupported,
			DisableAutomaticCompactions: true,
		}
	}
	d, err := Open(dir, opts())
	require.NoError(t, err)

	// Write a table in the oldest accepted format and confirm that the
	// fixture has that format before ingesting it.
	external := filepath.Join(root, "old.sst")
	f, err := vfs.Default.Create(external, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, minFormat))
	want := make(map[string]string)
	for i := range 50 {
		k, v := fmt.Sprintf("old%03d", i), fmt.Sprintf("value%d", i)
		require.NoError(t, w.Set([]byte(k), []byte(v)))
		want[k] = v
	}
	require.NoError(t, w.Close())
	require.Equal(t, sstable.TableFormatPebblev1, readTableFormat(t, external))

	require.NoError(t, d.Ingest(context.Background(), []string{external}))
	// Interleave newer keys with the old table's keys so that compaction must
	// merge the old table with newer tables.
	for i := range 50 {
		k, v := fmt.Sprintf("old%03d-new", i), fmt.Sprintf("value%d", i)
		require.NoError(t, d.Set([]byte(k), []byte(v), Sync))
		want[k] = v
	}
	require.NoError(t, d.Flush())

	check := func(d *DB) {
		t.Helper()
		require.Equal(t, FormatMinSupported, d.FormatMajorVersion())
		iter, err := d.NewIter(nil)
		require.NoError(t, err)
		got := make(map[string]string)
		for valid := iter.First(); valid; valid = iter.Next() {
			got[string(iter.Key())] = string(iter.Value())
		}
		require.NoError(t, iter.Close())
		require.Equal(t, want, got)
	}
	countFormat := func(formats map[base.DiskFileNum]sstable.TableFormat, format sstable.TableFormat) int {
		n := 0
		for _, f := range formats {
			if f == format {
				n++
			}
		}
		return n
	}

	check(d)
	require.Equal(t, 1, countFormat(tableFormats(t, d, dir), sstable.TableFormatPebblev1))

	// Reopen the store.
	require.NoError(t, d.Close())
	d, err = Open(dir, opts())
	require.NoError(t, err)
	check(d)
	require.Equal(t, 1, countFormat(tableFormats(t, d, dir), sstable.TableFormatPebblev1))

	// Restore a checkpoint and compact the restored copy.
	checkpoint := filepath.Join(root, "checkpoint")
	require.NoError(t, d.Checkpoint(checkpoint, WithFlushedWAL()))
	require.NoError(t, d.Close())

	restored, err := Open(checkpoint, opts())
	require.NoError(t, err)
	check(restored)
	require.Equal(t, 1, countFormat(tableFormats(t, restored, checkpoint), sstable.TableFormatPebblev1))

	require.NoError(t, restored.Compact(context.Background(), []byte("a"), []byte("z"), true))
	check(restored)
	formats := tableFormats(t, restored, checkpoint)
	require.NotEmpty(t, formats)
	require.Zero(t, countFormat(formats, sstable.TableFormatPebblev1),
		"compaction should rewrite the old table in the store's table format")
	require.NoError(t, restored.Close())

	// The compacted copy reopens at the same format.
	restored, err = Open(checkpoint, opts())
	require.NoError(t, err)
	check(restored)
	require.NoError(t, restored.Close())
}
