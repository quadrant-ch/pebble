// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package vfs_test

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/vfs"
)

var errInjected = errors.New("injected error")

// copyFault names the destination file operation that copyFaultFS fails.
type copyFault int

const (
	faultNone copyFault = iota
	faultWrite
	faultSync
	faultClose
)

func (f copyFault) String() string {
	return [...]string{"none", "write", "sync", "close"}[f]
}

// copyFaultFS wraps an FS so that Link always fails with an error that
// LinkOrCopy answers by copying, and files created under dstDir fail the
// configured operation. It tracks every file handle it returns so tests can
// check that each one is closed exactly once.
type copyFaultFS struct {
	vfs.FS

	dstDir string
	fault  copyFault

	mu      sync.Mutex
	open    map[*copyFaultFile]string
	closeN  map[*copyFaultFile]int
	handles int
}

func newCopyFaultFS(fs vfs.FS, dstDir string, fault copyFault) *copyFaultFS {
	cfs := new(copyFaultFS)
	cfs.FS = fs
	cfs.dstDir = dstDir
	cfs.fault = fault
	cfs.open = make(map[*copyFaultFile]string)
	cfs.closeN = make(map[*copyFaultFile]int)
	return cfs
}

func (fs *copyFaultFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	return fs.track(f, name, fs.isDst(name)), nil
}

func (fs *copyFaultFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.Open(name, opts...)
	if err != nil {
		return nil, err
	}
	return fs.track(f, name, false), nil
}

// Link fails as a cross-device link would.
func (*copyFaultFS) Link(oldname, newname string) error {
	return errors.Newf("link %s %s: cross-device link", oldname, newname)
}

func (fs *copyFaultFS) track(f vfs.File, name string, dst bool) *copyFaultFile {
	cf := &copyFaultFile{File: f, fs: fs, dst: dst}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.open[cf] = name
	fs.handles++
	return cf
}

func (fs *copyFaultFS) isDst(name string) bool {
	return strings.HasPrefix(name, fs.dstDir)
}

// checkClosed fails the test unless every handle was closed exactly once.
func (fs *copyFaultFS) checkClosed(t *testing.T) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	require.Empty(t, fs.open, "files left open")
	for f, n := range fs.closeN {
		require.Equal(t, 1, n, "close count of a handle for %p", f)
	}
	require.Len(t, fs.closeN, fs.handles)
}

type copyFaultFile struct {
	vfs.File

	fs  *copyFaultFS
	dst bool
}

func (f *copyFaultFile) Write(p []byte) (int, error) {
	if f.failing(faultWrite) {
		return 0, errInjected
	}
	return f.File.Write(p)
}

func (f *copyFaultFile) Sync() error {
	if f.failing(faultSync) {
		return errInjected
	}
	return f.File.Sync()
}

func (f *copyFaultFile) SyncData() error {
	if f.failing(faultSync) {
		return errInjected
	}
	return f.File.SyncData()
}

func (f *copyFaultFile) SyncTo(length int64) (bool, error) {
	if f.failing(faultSync) {
		return false, errInjected
	}
	return f.File.SyncTo(length)
}

// Close closes the underlying file even when it reports an injected error, as
// a real file whose close fails no longer holds a descriptor.
func (f *copyFaultFile) Close() error {
	f.fs.mu.Lock()
	delete(f.fs.open, f)
	f.fs.closeN[f]++
	f.fs.mu.Unlock()
	err := f.File.Close()
	if f.failing(faultClose) {
		return errInjected
	}
	return err
}

func (f *copyFaultFile) failing(fault copyFault) bool {
	return f.dst && f.fs.fault == fault
}

func writeFile(t *testing.T, fs vfs.FS, name, contents string) {
	t.Helper()
	f, err := fs.Create(name, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	_, err = io.WriteString(f, contents)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func readFile(t *testing.T, fs vfs.FS, name string) string {
	t.Helper()
	f, err := fs.Open(name)
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	return string(b)
}

// TestCopyDestinationErrors verifies that the copy helpers, including the copy
// that LinkOrCopy falls back to when linking fails, return errors from writing,
// syncing and closing the destination, and close every file exactly once.
func TestCopyDestinationErrors(t *testing.T) {
	t.Parallel()
	const contents = "hello world"
	for _, tc := range []struct {
		name string
		want string
		copy func(src, dst vfs.FS) error
	}{
		{
			name: "CopyAcrossFS",
			want: contents,
			copy: func(src, dst vfs.FS) error {
				return vfs.CopyAcrossFS(src, "src/file", dst, "dst/file")
			},
		},
		{
			name: "Copy",
			want: contents,
			copy: func(_, dst vfs.FS) error {
				return vfs.Copy(dst, "src/file", "dst/file")
			},
		},
		{
			name: "LimitedCopy",
			want: contents[:5],
			copy: func(_, dst vfs.FS) error {
				return vfs.LimitedCopy(dst, "src/file", "dst/file", 5)
			},
		},
		{
			name: "LinkOrCopy",
			want: contents,
			copy: func(_, dst vfs.FS) error {
				return vfs.LinkOrCopy(dst, "src/file", "dst/file")
			},
		},
	} {
		for _, fault := range []copyFault{faultNone, faultWrite, faultSync, faultClose} {
			t.Run(tc.name+"/"+fault.String(), func(t *testing.T) {
				t.Parallel()
				mem := vfs.NewMem()
				require.NoError(t, mem.MkdirAll("src", 0o755))
				require.NoError(t, mem.MkdirAll("dst", 0o755))
				writeFile(t, mem, "src/file", contents)
				fs := newCopyFaultFS(mem, "dst/", fault)

				err := tc.copy(fs, fs)
				fs.checkClosed(t)
				if fault == faultNone {
					require.NoError(t, err)
					require.Equal(t, tc.want, readFile(t, mem, "dst/file"))
					return
				}
				require.ErrorIs(t, err, errInjected)
			})
		}
	}
}

// TestSyncingFileCloseSyncError verifies that closing a syncing file whose
// final sync fails returns the error and still closes the underlying file.
func TestSyncingFileCloseSyncError(t *testing.T) {
	t.Parallel()
	for _, noSyncOnClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("noSyncOnClose=%t", noSyncOnClose), func(t *testing.T) {
			t.Parallel()
			mem := vfs.NewMem()
			fs := newCopyFaultFS(mem, "dst", faultSync)
			sfs := vfs.NewSyncingFS(fs, vfs.SyncingFileOptions{
				NoSyncOnClose:   noSyncOnClose,
				BytesPerSync:    0,
				PreallocateSize: 0,
			})
			f, err := sfs.Create("dst", vfs.WriteCategoryUnspecified)
			require.NoError(t, err)
			_, err = io.WriteString(f, "unsynced")
			require.NoError(t, err)
			require.ErrorIs(t, f.Close(), errInjected)
			fs.checkClosed(t)
		})
	}
}
