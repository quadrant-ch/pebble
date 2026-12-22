// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/record"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// matrixRecords is the number of synced records the recovery matrix writes.
const matrixRecords = 6

// matrixKey returns the key of record i.
func matrixKey(i int) []byte { return fmt.Appendf(nil, "key-%d", i) }

// matrixValue returns the value of record i. Values are larger than a WAL
// block, so each record spans blocks.
func matrixValue(i int) []byte { return bytes.Repeat([]byte{"abcdefgh"[i]}, 36<<10) }

// writeMatrixStore creates a store at fmv and writes records synced records
// to it. It closes the store cleanly, or, if crash is set, returns a crash
// clone holding exactly the synced data. It returns the file system and the
// name and log number of the newest WAL.
func writeMatrixStore(
	t *testing.T, fmv pebble.FormatMajorVersion, records int, crash bool,
) (fs *vfs.MemFS, name string, logNum uint32) {
	t.Helper()
	fs = vfs.NewCrashableMem()
	d := openAtFormat(t, fs, fmv)
	for i := range records {
		require.NoError(t, d.Set(matrixKey(i), matrixValue(i), pebble.Sync))
	}
	if crash {
		crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0, RNG: nil})
		require.NoError(t, d.Close())
		fs = crashed
	} else {
		require.NoError(t, d.Close())
	}
	name, logNum = newestWAL(t, fs)
	return fs, name, logNum
}

// recoverMatrixStore opens the store on fs and returns the number of leading
// records present, or the Open error.
func recoverMatrixStore(t *testing.T, fs vfs.FS) (int, error) {
	t.Helper()
	opts := new(pebble.Options)
	opts.FS = fs
	d, err := pebble.Open("", opts)
	if err != nil {
		return 0, err
	}
	defer func() { require.NoError(t, d.Close()) }()
	n := 0
	for i := range matrixRecords + 1 {
		v, closer, err := d.Get(matrixKey(i))
		if errors.Is(err, pebble.ErrNotFound) {
			break
		}
		require.NoError(t, err)
		require.Equal(t, matrixValue(i), v, "key %d", i)
		require.NoError(t, closer.Close())
		n++
	}
	return n, nil
}

// recordStarts returns the first chunk of each record.
func recordStarts(chunks []walChunk) []walChunk {
	var starts []walChunk
	for _, c := range chunks {
		if c.recordStart {
			starts = append(starts, c)
		}
	}
	return starts
}

// TestWALRecoveryMatrix checks recovery of the newest WAL after a clean
// close, after a crash that tears the final record, and after damage to a
// synced record in the middle of the WAL.
func TestWALRecoveryMatrix(t *testing.T) {
	t.Parallel()
	formats := []pebble.FormatMajorVersion{
		pebble.FormatMinSupported, pebble.FormatWALSyncChunks, pebble.FormatNewest,
	}
	for _, fmv := range formats {
		t.Run(fmt.Sprintf("%s/clean-close", fmv), func(t *testing.T) {
			t.Parallel()
			fs, _, _ := writeMatrixStore(t, fmv, matrixRecords, false)
			n, err := recoverMatrixStore(t, fs)
			require.NoError(t, err)
			require.Equal(t, matrixRecords, n)
		})
		t.Run(fmt.Sprintf("%s/torn-tail", fmv), func(t *testing.T) {
			t.Parallel()
			testWALRecoveryTornTail(t, fmv)
		})
		t.Run(fmt.Sprintf("%s/damaged-synced-record", fmv), func(t *testing.T) {
			t.Parallel()
			testWALRecoveryDamagedRecord(t, fmv)
		})
	}
}

// testWALRecoveryTornTail checks that a crash that persisted only part of the
// final record recovers every earlier record.
func testWALRecoveryTornTail(t *testing.T, fmv pebble.FormatMajorVersion) {
	// Write one more record and keep only part of it, as a crash during its
	// write would.
	fs, name, num := writeMatrixStore(t, fmv, matrixRecords+1, true)
	log := readFile(t, fs, name)
	starts := recordStarts(parseWALChunks(t, log, num))
	require.Len(t, starts, matrixRecords+1)
	torn := starts[matrixRecords]
	writeFile(t, fs, name, log[:torn.pos+torn.headerSize+100])
	n, err := recoverMatrixStore(t, fs)
	require.NoError(t, err)
	require.Equal(t, matrixRecords, n)
}

// testWALRecoveryDamagedRecord checks recovery after damage to a synced
// record that later synced records follow in later blocks.
func testWALRecoveryDamagedRecord(t *testing.T, fmv pebble.FormatMajorVersion) {
	fs, name, num := writeMatrixStore(t, fmv, matrixRecords, false)
	log := readFile(t, fs, name)
	chunks := parseWALChunks(t, log, num)
	starts := recordStarts(chunks)
	require.Len(t, starts, matrixRecords)
	syncChunks := fmv >= pebble.FormatWALSyncChunks
	if syncChunks {
		// Each record encodes the end of the record before it as the synced
		// offset.
		prevEnd := 0
		for _, c := range chunks {
			require.EqualValues(t, prevEnd, c.syncedOffset, "chunk at %d", c.pos)
			if c.recordEnd {
				prevEnd = c.end()
			}
		}
	}
	const damagedRecord = 2
	damaged := bytes.Clone(log)
	damaged[starts[damagedRecord].pos+starts[damagedRecord].headerSize] ^= 0xff
	writeFile(t, fs, name, damaged)
	n, err := recoverMatrixStore(t, fs)
	if !syncChunks {
		// Recyclable chunks carry no synced offset: recovery cannot tell the
		// damage from an incomplete tail and stops before the damaged record.
		require.NoError(t, err)
		require.Equal(t, damagedRecord, n)
		return
	}
	// Later chunks record that the damaged record was synced, so recovery
	// reports corruption instead of dropping synced records.
	require.Error(t, err)
	require.True(t, errors.Is(err, pebble.ErrCorruption), "%+v", err)
	require.True(t, errors.Is(err, record.ErrInvalidChunk), "%+v", err)
}

// TestCheckpointWALDamage verifies that a copied WAL still has evidence of
// a durable prefix when a record in the middle of that prefix is damaged.
func TestCheckpointWALDamage(t *testing.T) {
	t.Parallel()
	for _, fmv := range []pebble.FormatMajorVersion{pebble.FormatWALSyncChunks, pebble.FormatNewest} {
		fs := vfs.NewMem()
		d := openAtFormat(t, fs, fmv)
		for i := range matrixRecords {
			require.NoError(t, d.Set(matrixKey(i), matrixValue(i), pebble.Sync))
		}
		require.NoError(t, d.Checkpoint("backup"))
		require.NoError(t, d.Close())
		name, num := newestWAL(t, fs)
		path := fs.PathJoin("backup", name)
		log := readFile(t, fs, path)
		starts := recordStarts(parseWALChunks(t, log, num))
		require.Len(t, starts, matrixRecords)
		log[starts[2].pos+starts[2].headerSize] ^= 0xff
		writeFile(t, fs, path, log)
		opts := new(pebble.Options)
		opts.FS = fs
		opts.ErrorIfNotExists = true
		backup, err := pebble.Open("backup", opts)
		if err == nil {
			require.NoError(t, backup.Close())
		}
		require.True(t, errors.Is(err, pebble.ErrCorruption), "format %s: %+v", fmv, err)
	}
}
