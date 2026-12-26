// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

// crashState is a disk after a crash, with the number of records that were
// synced before it.
type crashState struct {
	fs     *vfs.MemFS
	synced int64
}

// randomValue returns a value of random bytes.
func randomValue(rng *rand.Rand, size int) []byte {
	value := make([]byte, size)
	for i := range value {
		value[i] = byte(rng.Uint32())
	}
	return value
}

// crashes returns a file system on fs that keeps the state after a kill or a
// power loss at some of its writes.
func crashes(
	fs *vfs.MemFS, rng *rand.Rand, chance int, synced *atomic.Int64,
) (wrapped vfs.FS, taken func() []crashState) {
	var mu sync.Mutex
	var states []crashState
	return errorfs.Wrap(fs, errorfs.InjectorFunc(func(op errorfs.Op) error {
			mu.Lock()
			defer mu.Unlock()
			if !op.Kind.IsWrite() || rng.IntN(chance) > 0 {
				return nil
			}
			state := crashState{fs: nil, synced: synced.Load()}
			if rng.IntN(3) == 0 {
				state.fs = fs.KillClone()
			} else {
				state.fs = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 25 * rng.IntN(5), RNG: rng})
			}
			states = append(states, state)
			return nil
		})), func() []crashState {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(states)
		}
}

// TestCrashIsNotDamage checks that Open takes no crash for damage and loses no
// synced record. The crashes are kills and power losses during writes, flushes
// and log rotations, and power losses during the Open after them.
func TestCrashIsNotDamage(t *testing.T) {
	t.Parallel()
	key := func(i int) []byte { return fmt.Appendf(nil, "%06d", i) }
	open := func(t *testing.T, fs vfs.FS, fmv pebble.FormatMajorVersion) *pebble.DB {
		t.Helper()
		opts := new(pebble.Options)
		opts.FS = fs
		opts.MemTableSize = 64 << 10
		opts.FormatMajorVersion = fmv
		d, err := pebble.Open("db", opts)
		require.NoError(t, err)
		return d
	}
	seeds := uint64(8)
	if buildtags.Race {
		// The race detector makes each state many times slower. Other builds test
		// every seed.
		seeds = 1
	}
	for _, fmv := range []pebble.FormatMajorVersion{
		pebble.FormatMinSupported, pebble.FormatWALSyncChunks, pebble.FormatNewest,
	} {
		for seed := range seeds {
			t.Run(fmt.Sprintf("%s/%d", fmv, seed), func(t *testing.T) {
				t.Parallel()
				rng := rand.New(rand.NewPCG(seed, 1))
				var synced atomic.Int64
				fs, states := crashes(vfs.NewCrashableMem(), rand.New(rand.NewPCG(seed, 2)), 25, &synced)
				d := open(t, fs, fmv)
				n := 0
				for range 250 {
					b := d.NewBatch()
					for range 1 + rng.IntN(5) {
						require.NoError(t, b.Set(key(n), randomValue(rng, 1+rng.IntN(3000)), nil))
						n++
					}
					if rng.IntN(3) == 0 {
						require.NoError(t, b.Commit(pebble.NoSync))
						continue
					}
					require.NoError(t, b.Commit(pebble.Sync))
					synced.Store(int64(n))
				}
				require.NoError(t, d.Close())
				check := func(fs vfs.FS, records int64) {
					d := open(t, fs, pebble.FormatMinSupported)
					for i := range int(records) {
						_, closer, err := d.Get(key(i))
						require.NoError(t, err, "record %d of %d", i, records)
						require.NoError(t, closer.Close())
					}
					require.NoError(t, d.Close())
				}
				found := states()
				require.NotEmpty(t, found)
				for _, state := range found {
					synced.Store(state.synced)
					again, statesOfOpen := crashes(state.fs, rand.New(rand.NewPCG(seed, 3)), 8, &synced)
					check(again, state.synced)
					for _, second := range statesOfOpen() {
						check(second.fs, second.synced)
					}
				}
			})
		}
	}
}
