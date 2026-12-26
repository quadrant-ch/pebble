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

// manifestSweep counts what a sweep over the sizes of manifest records finds. An
// array has one element for each of the offsets 506 to 511 of a sector, where a
// chunk header crosses the border.
type manifestSweep struct {
	// edits and others count the headers of version edits and of other records.
	edits, others [6]int
	// missed counts the damaged records that the reader takes for the end.
	missed int
	// missedElsewhere counts the ones of missed whose header is in one sector.
	missedElsewhere int
	// dropped counts the damaged last edits that Open does not report.
	dropped int
}

// checkManifest damages each record of the newest manifest of fs that has a
// record behind it. The snapshot is the first record. Then an edit and a guard
// record take turns.
func (s *manifestSweep) checkManifest(t *testing.T, fs *vfs.MemFS) {
	t.Helper()
	const sector, headerSize = 512, 7
	desc, err := pebble.Peek("", fs)
	require.NoError(t, err)
	intact := readFile(t, fs, desc.ManifestFilename)
	starts := manifestRecordStarts(t, intact)
	require.GreaterOrEqual(t, len(starts), 3)
	require.Equal(t, 1, len(starts)%2, "a snapshot, and a guard record behind each edit")
	for i, start := range starts {
		border := start%sector - (sector - headerSize + 1)
		if border >= 0 && i%2 == 1 {
			s.edits[border]++
		} else if border >= 0 {
			s.others[border]++
		}
		if i == len(starts)-1 {
			break
		}
		// One bit of the data. The header stays intact.
		damaged := bytes.Clone(intact)
		damaged[start+headerSize] ^= 1
		if !errors.Is(readManifestRecords(damaged), pebble.ErrCorruption) {
			s.missed++
			if border < 0 {
				s.missedElsewhere++
			}
		}
		if i != len(starts)-2 {
			continue
		}
		writeFile(t, fs, desc.ManifestFilename, damaged)
		opts := new(pebble.Options)
		opts.FS, opts.ReadOnly = fs, true
		d, err := pebble.Open("", opts)
		if err == nil {
			require.NoError(t, d.Close())
		}
		if !errors.Is(err, pebble.ErrCorruption) {
			s.dropped++
		}
		writeFile(t, fs, desc.ManifestFilename, intact)
	}
}

// readManifestRecords returns the error that ends a read of a manifest.
func readManifestRecords(manifest []byte) error {
	for rr := record.NewSyncedReader(bytes.NewReader(manifest)); ; {
		r, err := rr.Next()
		if err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			return err
		}
	}
}

// TestManifestEditDamageIsNeverHidden proves that damage in the data of a
// manifest record is reported wherever the record starts in a sector.
func TestManifestEditDamageIsNeverHidden(t *testing.T) {
	t.Parallel()
	var s manifestSweep
	// Each size moves the records behind the first edit by one byte. The smallest
	// key stays the same, because the only key of a table is both of its bounds.
	const sizes = 576
	for size := range sizes {
		fs := vfs.NewMem()
		opts := new(pebble.Options)
		opts.FS = fs
		opts.FormatMajorVersion = pebble.FormatMinSupported
		// A compaction would be the last edit in place of the flush.
		opts.DisableAutomaticCompactions = true
		d, err := pebble.Open("", opts)
		require.NoError(t, err)
		require.NoError(t, d.Set([]byte("a"), []byte("x"), pebble.Sync))
		require.NoError(t, d.Set(append([]byte("z"), make([]byte, size)...), []byte("x"), pebble.Sync))
		require.NoError(t, d.Flush())
		require.NoError(t, d.Set([]byte("last"), []byte("x"), pebble.Sync))
		require.NoError(t, d.Flush())
		require.NoError(t, d.Close())
		s.checkManifest(t, fs)

		// The next Open writes a new manifest. Its snapshot has the tables, so the
		// size moves the first edit too.
		d, err = pebble.Open("", opts)
		require.NoError(t, err)
		require.NoError(t, d.Close())
		s.checkManifest(t, fs)
	}
	t.Logf("swept %d sizes: %+v", sizes, s)
	require.Equal(t, manifestSweep{}, s)
}

// manifestPayloads returns the contents of the records of the newest manifest.
func manifestPayloads(t *testing.T, fs vfs.FS) (name string, payloads [][]byte) {
	t.Helper()
	desc, err := pebble.Peek("", fs)
	require.NoError(t, err)
	for rr := record.NewReader(bytes.NewReader(readFile(t, fs, desc.ManifestFilename)), 0); ; {
		r, err := rr.Next()
		if errors.Is(err, io.EOF) {
			return desc.ManifestFilename, payloads
		}
		require.NoError(t, err)
		payload, err := io.ReadAll(r)
		require.NoError(t, err)
		payloads = append(payloads, payload)
	}
}

// requireRefusedManifest checks that Open reports a manifest with these records
// as corruption and leaves the files of the store as they are.
func requireRefusedManifest(t *testing.T, fs vfs.FS, name string, payloads ...[]byte) {
	t.Helper()
	var manifest bytes.Buffer
	w := record.NewWriter(&manifest)
	for _, payload := range payloads {
		_, err := w.WriteRecord(payload)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	writeFile(t, fs, name, manifest.Bytes())
	before, err := fs.List("")
	require.NoError(t, err)
	for _, readOnly := range []bool{true, false} {
		opts := new(pebble.Options)
		opts.FS, opts.ReadOnly = fs, readOnly
		_, err := pebble.Open("", opts)
		// require.ErrorIs uses the standard library, which does not see the mark.
		require.True(t, errors.Is(err, pebble.ErrCorruption), "ReadOnly %t: %v", readOnly, err)
		require.ErrorContains(t, err, "lost its last changes")
		after, err := fs.List("")
		require.NoError(t, err)
		require.ElementsMatch(t, before, after)
	}
}

// openTwice makes a store with some tables. The snapshot of its manifest has
// them, because it was opened again.
func openTwice(t *testing.T, fs vfs.FS, fmv pebble.FormatMajorVersion, fill func(d *pebble.DB)) {
	t.Helper()
	d := openAtFormat(t, fs, fmv)
	fill(d)
	require.NoError(t, d.Close())
	require.NoError(t, openAtFormat(t, fs, fmv).Close())
}

// TestManifestWithoutLastSeqNum proves that Open refuses a manifest whose tables
// have higher sequence numbers than its version edits.
func TestManifestWithoutLastSeqNum(t *testing.T) {
	t.Parallel()
	for _, fmv := range []pebble.FormatMajorVersion{pebble.FormatMinSupported, pebble.FormatNewest} {
		fs := vfs.NewMem()
		openTwice(t, fs, fmv, func(d *pebble.DB) {
			require.NoError(t, d.Set([]byte("k"), []byte("v"), pebble.Sync))
			require.NoError(t, d.Flush())
		})
		name, payloads := manifestPayloads(t, fs)
		// A guard record has only the next file number.
		requireRefusedManifest(t, fs, name, payloads[0], payloads[len(payloads)-1])
	}
}

// TestManifestWithOnlyASnapshot proves that Open refuses a manifest with tables
// and without a version edit, also if all sequence numbers of the tables are 0.
// A new store without tables opens.
func TestManifestWithOnlyASnapshot(t *testing.T) {
	t.Parallel()
	for _, fmv := range []pebble.FormatMajorVersion{pebble.FormatMinSupported, pebble.FormatNewest} {
		fs := vfs.NewMem()
		openTwice(t, fs, fmv, func(d *pebble.DB) {
			// A compaction of two tables into the last level sets the numbers to 0.
			for range 2 {
				require.NoError(t, d.Set([]byte("k"), []byte("v"), pebble.Sync))
				require.NoError(t, d.Flush())
			}
			require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("z"), false))
			tables, err := d.SSTables()
			require.NoError(t, err)
			for _, level := range tables {
				for _, table := range level {
					require.Zero(t, table.LargestSeqNum)
				}
			}
		})
		name, payloads := manifestPayloads(t, fs)
		requireRefusedManifest(t, fs, name, payloads[0])

		// A process can end right after it made the manifest of a new store.
		fs = vfs.NewMem()
		require.NoError(t, openAtFormat(t, fs, fmv).Close())
		name, payloads = manifestPayloads(t, fs)
		var manifest bytes.Buffer
		w := record.NewWriter(&manifest)
		_, err := w.WriteRecord(payloads[0])
		require.NoError(t, err)
		require.NoError(t, w.Close())
		writeFile(t, fs, name, manifest.Bytes())
		require.NoError(t, openAtFormat(t, fs, fmv).Close())
	}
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
