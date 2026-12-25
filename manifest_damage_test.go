// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"encoding/binary"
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

// manifestLengthBytes returns the offsets of the two length bytes of each chunk
// header in a MANIFEST.
func manifestLengthBytes(manifest []byte) map[int]bool {
	const headerSize = 7
	const blockSize = 32 << 10
	m := map[int]bool{}
	for i := 0; i+headerSize <= len(manifest); {
		if blockSize-i%blockSize < headerSize || manifest[i+6] == 0 {
			i = (i/blockSize + 1) * blockSize
			continue
		}
		m[i+4] = true
		m[i+5] = true
		i += headerSize + int(binary.LittleEndian.Uint16(manifest[i+4:i+6]))
	}
	return m
}

// manifestRecordStarts returns the start offset of every record in a MANIFEST.
func manifestRecordStarts(t *testing.T, manifest []byte) []int {
	t.Helper()
	var starts []int
	for rr := record.NewReader(bytes.NewReader(manifest), 0); ; {
		at := rr.Offset()
		r, err := rr.Next()
		if errors.Is(err, io.EOF) {
			return starts
		}
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, r)
		require.NoError(t, err)
		starts = append(starts, int(at))
	}
}

// TestManifestEditDamageIsNeverHidden sweeps the size of the first edit so the
// guard record behind the last edit begins at every offset in a sector, then
// damages the last edit and checks that the damage is never hidden.
//
// The first table holds two keys, a fixed smallest and a largest that grows by
// one byte per step. A single key is both bounds of its table and would grow
// the edit by two bytes a step, so the sweep would reach only every second
// offset and miss three of the six sector-border offsets (506..511). With the
// sector padding, no guard header lands on a border, so a reader can always
// follow it to the record behind the damaged edit; both the border count and
// the hidden count must be zero. Without the padding the same sweep lands guard
// headers on all six border offsets and hides edits there.
func TestManifestEditDamageIsNeverHidden(t *testing.T) {
	t.Parallel()
	const sector = 512
	const headerSize = 7                   // a legacy chunk header
	const border = sector - headerSize + 1 // 506: a header here crosses the border
	const sweep = 576                      // more than a sector, so every offset is reached
	hidden := 0
	var onBorder [headerSize - 1]int // how often a guard header starts at 506..511
	for pad := 0; pad < sweep; pad++ {
		fs := vfs.NewMem()
		d := openAtFormat(t, fs, pebble.FormatMinSupported)
		require.NoError(t, d.Set([]byte("a"), []byte("x"), pebble.Sync))
		require.NoError(t, d.Set(append([]byte("z"), bytes.Repeat([]byte("p"), pad)...), []byte("x"), pebble.Sync))
		require.NoError(t, d.Flush())
		require.NoError(t, d.Set([]byte("last"), bytes.Repeat([]byte("v"), 400), pebble.Sync))
		require.NoError(t, d.Flush())
		require.NoError(t, d.Close())

		desc, err := pebble.Peek("", fs)
		require.NoError(t, err)
		man := readFile(t, fs, desc.ManifestFilename)
		starts := manifestRecordStarts(t, man)
		require.GreaterOrEqual(t, len(starts), 2, "an edit and its guard")
		// The last record is the guard; the one before it is the last edit.
		editStart := starts[len(starts)-2]
		guardStart := starts[len(starts)-1]
		if r := guardStart % sector; r >= border {
			onBorder[r-border]++
		}

		// Flip one bit in the data of the last edit, just past its header.
		damaged := bytes.Clone(man)
		damaged[editStart+headerSize+2] ^= 1
		writeFile(t, fs, desc.ManifestFilename, damaged)

		opts := new(pebble.Options)
		opts.FS = fs
		opts.ReadOnly = true
		d2, err := pebble.Open("", opts)
		if errors.Is(err, pebble.ErrCorruption) {
			continue // detected, good
		}
		require.NoError(t, err)
		require.NoError(t, d2.Close())
		hidden++ // opened with no error: the damaged edit was dropped
	}
	t.Logf("swept %d edit sizes; guard header on each border offset 506..511 = %v; hidden %d",
		sweep, onBorder, hidden)
	require.Zero(t, hidden, "a damaged edit was hidden")
	require.Equal(t, [headerSize - 1]int{}, onBorder, "the padding left a guard header on a sector border")
}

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
			lengthByte := manifestLengthBytes(manifest)
			for at := range manifest {
				// A reader follows a wrong length and can miss the records behind it.
				// Damage of the last record must stay harmless, also in its length.
				if at < int(last) && lengthByte[at] {
					continue
				}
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
