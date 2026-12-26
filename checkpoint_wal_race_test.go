// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// logReadFS runs a hook before each read of a log.
type logReadFS struct {
	vfs.FS

	hook func()
}

// Open opens a file whose reads run the hook if it is a log.
func (l *logReadFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := l.FS.Open(name, opts...)
	if err != nil || !strings.HasSuffix(name, ".log") {
		return f, err
	}
	return logReadFile{File: f, fs: l}, nil
}

// logReadFile is a log of a logReadFS.
type logReadFile struct {
	vfs.File

	fs *logReadFS
}

// Read runs the hook and reads.
func (l logReadFile) Read(p []byte) (int, error) {
	if l.fs.hook != nil {
		l.fs.hook()
	}
	return l.File.Read(p)
}

// TestCheckpointWhileLogGrows checks that commits during a checkpoint do not
// make the copied log look damaged. The log is in a recycled file.
func TestCheckpointWhileLogGrows(t *testing.T) {
	t.Parallel()
	for _, visible := range []int{0, 1, 10} {
		testCheckpointWhileLogGrows(t, pebble.FormatMinSupported, visible)
		testCheckpointWhileLogGrows(t, pebble.FormatWALSyncChunks, visible)
	}
}

// testCheckpointWhileLogGrows makes a checkpoint of a log with some visible
// commits. Other commits follow before each read of the log.
func testCheckpointWhileLogGrows(t *testing.T, fmv pebble.FormatMajorVersion, visible int) {
	t.Helper()
	fs := &logReadFS{FS: vfs.NewMem(), hook: nil}
	d := openAtFormat(t, fs, fmv)
	value := bytes.Repeat([]byte("v"), 5000)
	n := 0
	commit := func(count int) {
		for range count {
			require.NoError(t, d.Set(fmt.Appendf(nil, "%06d", n), value, pebble.Sync))
			n++
		}
	}
	for range 3 {
		commit(40)
		require.NoError(t, d.Flush())
	}
	commit(visible)
	want, reads := n, 0
	fs.hook = func() {
		reads++
		commit(8)
	}
	require.NoError(t, d.Checkpoint("backup"), "format %s", fmv)
	fs.hook = nil
	require.Equal(t, visible > 0, reads > 0)
	require.NoError(t, d.Close())
	opts := new(pebble.Options)
	opts.FS = fs
	backup, err := pebble.Open("backup", opts)
	require.NoError(t, err)
	_, closer, err := backup.Get(fmt.Appendf(nil, "%06d", want-1))
	require.NoError(t, err)
	require.NoError(t, closer.Close())
	_, _, err = backup.Get(fmt.Appendf(nil, "%06d", want))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	require.NoError(t, backup.Close())
}
