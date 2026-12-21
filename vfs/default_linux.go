// Copyright 2023 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build linux

package vfs

import (
	"io/fs"
	"os"
	"syscall"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

func wrapOSFileImpl(f *os.File) File {
	lf := &linuxFile{File: f, fd: f.Fd()}
	if lf.fd != InvalidFd {
		lf.useSyncRange = isSyncRangeSupported(lf.fd)
	}
	return lf
}

func (defaultFS) OpenDir(name string) (File, error) {
	//nolint:gosec // G304: the FS opens the paths that its callers choose.
	f, err := os.OpenFile(name, syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &linuxDir{f}, nil
}

// Assert that linuxFile and linuxDir implement vfs.File.
var (
	_ File = (*linuxDir)(nil)
	_ File = (*linuxFile)(nil)
)

type linuxDir struct {
	*os.File
}

func (d *linuxDir) Prefetch(_, _ int64) error                 { return nil }
func (d *linuxDir) Preallocate(_, _ int64) error              { return nil }
func (d *linuxDir) Stat() (FileInfo, error)                   { return maybeWrapFileInfo(d.File.Stat()) }
func (d *linuxDir) SyncData() error                           { return errors.WithStack(d.Sync()) }
func (d *linuxDir) SyncTo(_ int64) (fullSync bool, err error) { return false, nil }

type linuxFile struct {
	*os.File
	fd           uintptr
	useSyncRange bool
}

func (f *linuxFile) Prefetch(offset, length int64) error {
	_, _, err := unix.Syscall(unix.SYS_READAHEAD, f.fd, uintptr(offset), uintptr(length))
	//nolint:wrapcheck // The Errno converts to a non-nil error even on success, so wrapping would allocate on every call.
	return err
}

func (f *linuxFile) Preallocate(offset, length int64) error {
	err := unix.Fallocate(int(f.fd), unix.FALLOC_FL_KEEP_SIZE, offset, length)
	return errors.Wrap(err, "fallocate")
}

func (f *linuxFile) Stat() (FileInfo, error) {
	fi, err := f.File.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return defaultFileInfo{fi}, nil
}

func (f *linuxFile) SyncData() error {
	return errors.Wrap(unix.Fdatasync(int(f.fd)), "fdatasync")
}

func (f *linuxFile) SyncTo(offset int64) (fullSync bool, err error) {
	if !f.useSyncRange {
		// Use fdatasync, which does provide persistence guarantees but won't
		// update all file metadata. From the `fdatasync` man page:
		//
		// fdatasync() is similar to fsync(), but does not flush modified
		// metadata unless that metadata is needed in order to allow a
		// subsequent data retrieval to be correctly handled. For example,
		// changes to st_atime or st_mtime (respectively, time of last access
		// and time of last modification; see stat(2)) do not require flushing
		// because they are not necessary for a subsequent data read to be
		// handled correctly. On the other hand, a change to the file size
		// (st_size, as made by say ftruncate(2)), would require a metadata
		// flush.
		if err := unix.Fdatasync(int(f.fd)); err != nil {
			return false, errors.Wrap(err, "fdatasync")
		}
		return true, nil
	}

	const (
		waitBefore = 0x1
		write      = 0x2
		// waitAfter = 0x4.
	)

	// By specifying write|waitBefore for the flags, we're instructing
	// SyncFileRange to a) wait for any outstanding data being written to finish,
	// and b) to queue any other dirty data blocks in the range [0,offset] for
	// writing. The actual writing of this data will occur asynchronously. The
	// use of `waitBefore` is to limit how much dirty data is allowed to
	// accumulate. Linux sometimes behaves poorly when a large amount of dirty
	// data accumulates, impacting other I/O operations.
	err = unix.SyncFileRange(int(f.fd), 0, offset, write|waitBefore)
	return false, errors.Wrap(err, "sync_file_range")
}

type syncFileRange func(fd int, off int64, n int64, flags int) (err error)

// sync_file_range depends on both the filesystem, and the broader kernel
// support. In particular, Windows Subsystem for Linux does not support
// sync_file_range, even when used with ext{2,3,4}. syncRangeSmokeTest performs
// a test of sync_file_range, returning false on ENOSYS, and true otherwise.
func syncRangeSmokeTest(fd uintptr, syncFn syncFileRange) bool {
	err := syncFn(int(fd), 0 /* offset */, 0 /* nbytes */, 0 /* flags */)
	return !errors.Is(err, unix.ENOSYS)
}

func isSyncRangeSupported(fd uintptr) bool {
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(fd), &stat); err != nil {
		return false
	}

	// Allowlist which filesystems we allow using sync_file_range with as some
	// filesystems treat that syscall as a noop (notably ZFS). A allowlist is
	// used instead of a denylist in order to have a more graceful failure mode
	// in case a filesystem we haven't tested is encountered. Currently ext2/3/4
	// and XFS are known to work properly.
	switch stat.Type {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC:
		return syncRangeSmokeTest(fd, unix.SyncFileRange)
	}
	return false
}

func deviceIDFromFileInfo(finfo fs.FileInfo) DeviceID {
	//nolint:forcetypeassert // On Linux, the Sys value of an os file is a *syscall.Stat_t.
	statInfo := finfo.Sys().(*syscall.Stat_t)
	return DeviceID{
		//nolint:unconvert // Stat_t.Dev is a uint32 on some architectures.
		major: unix.Major(uint64(statInfo.Dev)),
		//nolint:unconvert // Stat_t.Dev is a uint32 on some architectures.
		minor: unix.Minor(uint64(statInfo.Dev)),
	}
}
