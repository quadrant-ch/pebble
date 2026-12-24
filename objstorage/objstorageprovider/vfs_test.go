// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package objstorageprovider

import (
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
	"github.com/quadrant-ch/pebble/v2/vfs/vfstest"
)

// TestOpenForReadingClosesFileOnError proves that an open that cannot read the
// size of its file leaves no file open.
func TestOpenForReadingClosesFileOnError(t *testing.T) {
	tracked, dumpOpenFiles := vfstest.WithOpenFileTracking(vfs.NewMem())
	fail := false
	fs := errorfs.Wrap(tracked, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if fail && op.Kind == errorfs.OpFileStat {
			return syscall.EIO
		}
		return nil
	}))
	require.NoError(t, fs.MkdirAll("db", 0o755))
	provider, err := Open(DefaultSettings(fs, "db"))
	require.NoError(t, err)
	w, _, err := provider.Create(t.Context(), base.FileTypeTable, 1, objstorage.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, w.Write([]byte("table")))
	require.NoError(t, w.Finish())

	fail = true
	_, err = provider.OpenForReading(t.Context(), base.FileTypeTable, 1, objstorage.OpenOptions{})
	require.ErrorIs(t, err, syscall.EIO)
	require.NoError(t, provider.Close())
	var open strings.Builder
	dumpOpenFiles(&open)
	require.Empty(t, open.String())
}
