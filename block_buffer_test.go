// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// TestHeldValuesDuringReads proves that the values of a Get, of a closed ReadView
// and of an iterator stay right while other reads use the buffers and iterators
// that earlier reads gave back.
func TestHeldValuesDuringReads(t *testing.T) {
	defer leaktest.AfterTest(t)()

	d, err := Open("", &Options{
		// Each read of a block comes from the file.
		CacheSize:                   1,
		DisableAutomaticCompactions: true,
		FS:                          vfs.NewMem(),
		IteratorStack:               IteratorStackV1,
		Logger:                      testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	// The blocks of one table are compressed, those of the other one are raw.
	const keys = 200
	rng := rand.New(rand.NewPCG(1, 0))
	want := map[string]string{}
	for _, table := range []string{"compressed", "raw"} {
		for i := range keys {
			value := strings.Repeat(fmt.Sprintf("%s %04d ", table, i), 30)
			if table == "raw" {
				random := make([]byte, 450)
				for j := range random {
					random[j] = byte(rng.Uint32())
				}
				value = string(random)
			}
			key := fmt.Sprintf("%s-%04d", table, i)
			want[key] = value
			require.NoError(t, d.Set([]byte(key), []byte(value), NoSync))
		}
		require.NoError(t, d.Flush())
	}

	var release []func() error
	held := map[string][]byte{}
	hold := func(key string, value []byte, closeValue func() error) {
		require.Equal(t, want[key], string(value))
		held[key] = value
		release = append(release, closeValue)
	}
	view, err := d.NewReadView()
	require.NoError(t, err)
	for _, table := range []string{"compressed", "raw"} {
		for i, r := range []Reader{d, view} {
			key := fmt.Sprintf("%s-%04d", table, 20+i)
			value, closer, err := r.Get([]byte(key))
			require.NoError(t, err)
			hold(key, value, closer.Close)
		}
		it, err := view.NewIter(nil)
		require.NoError(t, err)
		key := table + "-0050"
		require.True(t, it.SeekGE([]byte(key)))
		hold(key, it.Value(), it.Close)
	}
	require.NoError(t, view.Close())
	// A table over both others makes the compaction write new tables. Only the held
	// values need the old ones then.
	for _, key := range []string{"compressed-0000", "raw-0199"} {
		require.NoError(t, d.Set([]byte(key), []byte(want[key]), NoSync))
	}
	require.NoError(t, d.Flush())
	require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("z"), false))
	require.NotZero(t, d.Metrics().Table.Physical.Zombie.Total().Count)

	read := func(seed uint64) error {
		rng := rand.New(rand.NewPCG(seed, 0))
		for range 2000 {
			key := fmt.Sprintf("%s-%04d", []string{"compressed", "raw"}[rng.IntN(2)], rng.IntN(keys))
			value, closer, err := d.Get([]byte(key))
			if err != nil {
				return err
			}
			if string(value) != want[key] {
				return errors.Errorf("wrong value of %s", key)
			}
			if err := closer.Close(); err != nil {
				return err
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	for seed := range uint64(6) {
		wg.Go(func() {
			if err := read(seed); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	for key, value := range held {
		require.Equal(t, want[key], string(value), key)
	}
	for _, closeValue := range release {
		require.NoError(t, closeValue())
	}
}
