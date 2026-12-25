// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// TestCheckpointRefusesADamagedLog checks that a checkpoint does not silently
// drop synced commits. A byte of the newest log is damaged on the disk while the
// live store still holds the data in memory. The checkpoint must fail, not copy a
// short log and report success.
func TestCheckpointRefusesADamagedLog(t *testing.T) {
	t.Parallel()
	for _, fmv := range []pebble.FormatMajorVersion{
		pebble.FormatMinSupported, pebble.FormatWALSyncChunks, pebble.FormatNewest,
	} {
		t.Run(fmv.String(), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			d := openAtFormat(t, fs, fmv)
			value := bytes.Repeat([]byte("v"), 2000)
			const commits = 30
			for i := range commits {
				require.NoError(t, d.Set(fmt.Appendf(nil, "%04d", i), value, pebble.Sync))
			}
			name, _ := newestWAL(t, fs)
			log := readFile(t, fs, name)
			// Damage a byte in the middle of the log, where the live store has every
			// commit in memory. The file on disk keeps every other byte.
			damaged := bytes.Clone(log)
			damaged[len(damaged)/2] ^= 0xff
			writeFile(t, fs, name, damaged)

			err := d.Checkpoint("backup")
			require.NoError(t, d.Close())
			if err == nil {
				// If the checkpoint did not refuse, it must at least hold every synced
				// commit. A short copy that reports success is the fault.
				opts := new(pebble.Options)
				opts.FS = fs
				backup, err := pebble.Open("backup", opts)
				require.NoError(t, err)
				for i := range commits {
					_, closer, err := backup.Get(fmt.Appendf(nil, "%04d", i))
					require.NoError(t, err, "the checkpoint reported success but lost commit %d", i)
					require.NoError(t, closer.Close())
				}
				require.NoError(t, backup.Close())
				return
			}
			// Any error is a safe refusal: at format 13 the copy ends at the damaged
			// byte before the flushed length, at 20 and above a later synced offset
			// proves the damage. The fault is a success with a short copy, above.
			t.Logf("%s: the checkpoint refused, %v", fmv, err)
		})
	}
}

// TestCheckpointUnderLoadNeverFalselyRefuses proves that each checkpoint of a
// healthy store succeeds while writers commit records that cross a block. A
// flush can stop at the block border inside of such a record, so the flushed
// size is no limit for the copy of the log.
func TestCheckpointUnderLoadNeverFalselyRefuses(t *testing.T) {
	t.Parallel()
	for _, fmv := range []pebble.FormatMajorVersion{pebble.FormatMinSupported, pebble.FormatValueSeparation} {
		t.Run(fmv.String(), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			opts := new(pebble.Options)
			opts.FS = fs
			opts.FormatMajorVersion = fmv
			// A memtable near one block forces frequent WAL rotations, so a
			// checkpoint copies older complete logs as well as the active one.
			opts.MemTableSize = 64 << 10
			d, err := pebble.Open("", opts)
			require.NoError(t, err)

			// A value larger than a 32 KiB block, so almost every record crosses a
			// block boundary.
			value := bytes.Repeat([]byte("v"), 40<<10)
			const writers = 4
			const perWriter = 120
			var seq atomic.Uint64
			var stop atomic.Bool

			var wg sync.WaitGroup
			wg.Add(writers)
			for w := range writers {
				go func(w int) {
					defer wg.Done()
					for i := range perWriter {
						key := fmt.Appendf(nil, "%02d-%08d", w, seq.Add(1))
						mode := pebble.Sync
						if i%2 == 0 {
							mode = pebble.NoSync
						}
						if err := d.Set(key, value, mode); err != nil {
							t.Errorf("writer %d set: %v", w, err)
							return
						}
					}
				}(w)
			}

			// Checkpoint in a tight loop beside the writers. Every copy of a
			// healthy store must succeed, and must open cleanly.
			var checks int
			ckErr := func() error {
				// The first copy also runs if the writers are done already.
				for checks == 0 || !stop.Load() {
					dir := fmt.Sprintf("backup-%s-%d", fmv, checks)
					if err := d.Checkpoint(dir); err != nil {
						return errors.Wrapf(err, "checkpoint %d", checks)
					}
					ro := new(pebble.Options)
					ro.FS = fs
					ro.ReadOnly = true
					c, err := pebble.Open(dir, ro)
					if err != nil {
						return errors.Wrapf(err, "open checkpoint %d", checks)
					}
					if err := c.Close(); err != nil {
						return errors.Wrapf(err, "close checkpoint %d", checks)
					}
					// Bound memory: the copies live in the in-memory file system.
					if err := fs.RemoveAll(dir); err != nil {
						return errors.Wrapf(err, "remove checkpoint %d", checks)
					}
					checks++
				}
				return nil
			}
			done := make(chan error, 1)
			go func() { done <- ckErr() }()

			wg.Wait()
			stop.Store(true)
			require.NoError(t, <-done)
			t.Logf("%s: %d checkpoints beside %d writers, none refused", fmv, checks, writers)
			require.NoError(t, d.Close())
		})
	}
}
