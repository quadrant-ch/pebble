// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/record"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

// TestManifestDamage checks that Open reports damage at each byte of a
// MANIFEST in front of its last record in place of dropping tables, and that
// the last record holds nothing that damage can lose.
func TestManifestDamage(t *testing.T) {
	t.Parallel()
	for fmv := pebble.FormatMinSupported; fmv <= pebble.FormatNewest; fmv++ {
		t.Run(fmv.String(), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			d := openAtFormat(t, fs, fmv)
			for i := range matrixRecords {
				require.NoError(t, d.Set(matrixKey(i), matrixValue(i), pebble.Sync))
				if i < matrixRecords/2 {
					require.NoError(t, d.Flush())
				}
			}
			require.NoError(t, d.Close())
			// The next Open writes the records of the log into a table and deletes
			// the log. The version edit of that table is then the only trace of them.
			require.NoError(t, openAtFormat(t, fs, fmv).Close())
			desc, err := pebble.Peek("", fs)
			require.NoError(t, err)
			manifest := readFile(t, fs, desc.ManifestFilename)
			last := int64(0)
			for rr := record.NewReader(bytes.NewReader(manifest), 0); ; {
				start := rr.Offset()
				r, err := rr.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, r)
				require.NoError(t, err)
				last = start
			}
			require.Positive(t, last)
			for at := range manifest {
				damaged := bytes.Clone(manifest)
				damaged[at] ^= 1
				writeFile(t, fs, desc.ManifestFilename, damaged)
				opts := new(pebble.Options)
				opts.FS = fs
				opts.ReadOnly = true
				d, err := pebble.Open("", opts)
				if at >= int(last) {
					require.NoError(t, err)
					for i := range matrixRecords {
						_, closer, err := d.Get(matrixKey(i))
						require.NoError(t, err, "byte %d, key %d", at, i)
						require.NoError(t, closer.Close())
					}
					require.NoError(t, d.Close())
					continue
				}
				if err == nil {
					require.NoError(t, d.Close())
				}
				require.True(t, errors.Is(err, pebble.ErrCorruption), fmt.Sprintf("byte %d of %d: %%+v", at, last), err)
			}
		})
	}
}

// stopLogger stops the goroutine of a fatal error in place of the process.
type stopLogger struct {
	fatalLogger

	stopped chan struct{}
}

// Fatalf reports the error and never returns.
func (s *stopLogger) Fatalf(string, ...any) {
	close(s.stopped)
	select {}
}

// TestManifestWriteFailure fails the writes and the syncs of a version edit once,
// also those of the record behind a version edit. In the first edit of Open, such a failure is an
// error, and the next Open works. In a running store, it is fatal, and the next
// Open has each synced record.
func TestManifestWriteFailure(t *testing.T) {
	// A database with a fatal error cannot be closed, so this test does not check
	// for leaked goroutines.
	for _, kind := range []errorfs.OpKind{errorfs.OpFileWrite, errorfs.OpFileSync} {
		mem := vfs.NewCrashableMem()
		// The operation with this number fails. A number below one is none.
		var left atomic.Int64
		fs := errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op) error {
			if op.Kind == kind && strings.Contains(op.Path, "MANIFEST") && left.Add(-1) == 0 {
				return syscall.EIO
			}
			return nil
		}))
		open := func(fs vfs.FS, logger pebble.Logger) (*pebble.DB, error) {
			return pebble.Open("db", &pebble.Options{FS: fs, Logger: logger, DisableAutomaticCompactions: true})
		}
		quiet := &fatalLogger{t: t, fatal: atomic.Pointer[string]{}}
		d, err := open(fs, quiet)
		require.NoError(t, err)
		require.NoError(t, d.Set([]byte("a"), []byte("synced"), pebble.Sync))
		require.NoError(t, d.Flush())
		require.NoError(t, d.Close())

		// The first edit of Open and the record behind it are its first two
		// operations.
		for number := range 2 {
			left.Store(int64(number + 1))
			_, err = open(fs, quiet)
			require.ErrorIs(t, err, syscall.EIO, "operation %d", number+1)
			left.Store(0)
			d, err = open(fs, quiet)
			require.NoError(t, err)
			require.NoError(t, d.Close())
		}

		for number := range 2 {
			logger := &stopLogger{
				fatalLogger: fatalLogger{t: t, fatal: atomic.Pointer[string]{}}, stopped: make(chan struct{}),
			}
			running := mem.KillClone()
			failing := errorfs.Wrap(running, errorfs.InjectorFunc(func(op errorfs.Op) error {
				if op.Kind == kind && strings.Contains(op.Path, "MANIFEST") && left.Add(-1) == 0 {
					return syscall.EIO
				}
				return nil
			}))
			d, err := open(failing, logger)
			require.NoError(t, err)
			require.NoError(t, d.Set([]byte("b"), []byte("synced"), pebble.Sync))
			left.Store(int64(number + 1))
			_, err = d.AsyncFlush()
			require.NoError(t, err)
			<-logger.stopped
			left.Store(0)
			for _, after := range []*vfs.MemFS{running.KillClone(), running.CrashClone(vfs.CrashCloneCfg{})} {
				d, err := open(after, quiet)
				require.NoError(t, err)
				for _, key := range []string{"a", "b"} {
					_, closer, err := d.Get([]byte(key))
					require.NoError(t, err, "key %s, operation %d", key, number+1)
					require.NoError(t, closer.Close())
				}
				require.NoError(t, d.Close())
			}
		}
	}
}
