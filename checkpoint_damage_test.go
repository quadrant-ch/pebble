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
	for _, fmv := range []pebble.FormatMajorVersion{pebble.FormatMinSupported, pebble.FormatWALSyncChunks, pebble.FormatNewest} {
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

// TestCheckpointUnderLoadNeverFalselyRefuses exercises the repair of the copy
// limit. Many writers commit records that are larger than a WAL block, so most
// records cross a block boundary, and a checkpoint runs beside them again and
// again. A small memtable forces WAL rotations, so each checkpoint also copies
// older, complete logs with no byte limit.
//
// Before the repair the checkpoint read the log's flushed length, which can
// stop at a block boundary in the middle of a record while a writer is between
// the two chunks of that record. The stricter copy then read the first chunk,
// hit an unexpected end before the limit, and refused a healthy store. The
// repair reads the length at a record boundary under commit.mu, so every
// checkpoint of a healthy store must succeed.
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
			// block boundary, which is the window the repair closes.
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
					for i := 0; i < perWriter; i++ {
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
				for !stop.Load() {
					dir := fmt.Sprintf("backup-%s-%d", fmv, checks)
					if err := d.Checkpoint(dir); err != nil {
						return fmt.Errorf("checkpoint %d: %w", checks, err)
					}
					ro := new(pebble.Options)
					ro.FS = fs
					ro.ReadOnly = true
					c, err := pebble.Open(dir, ro)
					if err != nil {
						return fmt.Errorf("open checkpoint %d: %w", checks, err)
					}
					if err := c.Close(); err != nil {
						return fmt.Errorf("close checkpoint %d: %w", checks, err)
					}
					// Bound memory: the copies live in the in-memory file system.
					if err := fs.RemoveAll(dir); err != nil {
						return fmt.Errorf("remove checkpoint %d: %w", checks, err)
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
			require.Greater(t, checks, 0, "no checkpoint ran")
			t.Logf("%s: %d checkpoints beside %d writers, none refused", fmv, checks, writers)
			require.NoError(t, d.Close())
		})
	}
}
