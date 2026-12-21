// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package metamorphic

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pmezard/go-difflib/difflib"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/cockroachkvs"
	"github.com/quadrant-ch/pebble/v2/internal/randvar"
)

// TestGenerator tests that the generator tracks its live batches, iterators and
// snapshots.
func TestGenerator(t *testing.T) {
	rng := randvar.NewRand()
	g := newGenerator(rng, DefaultOpConfig(), newKeyManager(1 /* numInstances */, TestkeysKeyFormat))

	g.newBatch()
	g.newBatch()
	g.newBatch()
	require.Len(t, g.liveBatches, 3)
	require.Empty(t, g.batches)

	g.newIndexedBatch()
	g.newIndexedBatch()
	g.newIndexedBatch()
	require.Len(t, g.liveBatches, 6)
	require.Len(t, g.batches, 3)
	require.Len(t, g.readers, 3)

	g.newIter()
	g.newIter()
	g.newIter()
	require.Len(t, g.liveIters, 3)

	g.batchAbort()
	g.batchAbort()
	g.batchAbort()
	g.batchAbort()
	g.batchAbort()
	g.batchAbort()

	require.Empty(t, g.liveBatches)
	require.Empty(t, g.batches)
	require.Empty(t, g.iters)
	require.Len(t, g.liveReaders, 1)
	require.Empty(t, g.readers)
	require.Empty(t, g.liveSnapshots)
	require.Empty(t, g.snapshots)
	require.Len(t, g.liveWriters, 1)

	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()
	require.Empty(t, g.liveIters)

	if testing.Verbose() {
		t.Logf("\n%s", g)
	}

	g = newGenerator(rng, DefaultOpConfig(), newKeyManager(1 /* numInstances */, TestkeysKeyFormat))

	g.newSnapshot()
	g.newSnapshot()
	g.newSnapshot()
	require.Len(t, g.liveSnapshots, 3)
	require.Len(t, g.snapshots, 3)

	g.newIter()
	g.newIter()
	g.newIter()
	g.snapshotClose()
	g.snapshotClose()
	g.snapshotClose()

	require.Empty(t, g.liveBatches)
	require.Empty(t, g.batches)
	require.Empty(t, g.iters)
	require.Len(t, g.liveReaders, 1)
	require.Empty(t, g.readers)
	require.Empty(t, g.liveSnapshots)
	require.Empty(t, g.snapshots)
	require.Len(t, g.liveWriters, 1)

	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()
	require.Empty(t, g.liveIters)

	if testing.Verbose() {
		t.Logf("\n%s", g)
	}

	g = newGenerator(rng, DefaultOpConfig(), newKeyManager(1 /* numInstances */, TestkeysKeyFormat))

	g.newIndexedBatch()
	g.newIndexedBatch()
	g.newIndexedBatch()
	g.newIter()
	g.newIter()
	g.newIter()
	g.writerApply()
	g.writerApply()
	g.writerApply()
	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()
	g.randIter(g.iterClose)()

	require.Empty(t, g.liveBatches)
	require.Empty(t, g.batches)
	require.Empty(t, g.liveIters)
	require.Empty(t, g.iters)
	require.Len(t, g.liveReaders, 1)
	require.Empty(t, g.readers)
	require.Empty(t, g.liveSnapshots)
	require.Empty(t, g.snapshots)
	require.Len(t, g.liveWriters, 1)

	if testing.Verbose() {
		t.Logf("\n%s", g)
	}
}

// TestGeneratorRandom tests that the generator is deterministic for a given
// seed.
func TestGeneratorRandom(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	ops := randvar.NewUniform(1000, 10000)
	cfgs := []string{"default", "multiInstance"}
	generateFromSeed := func(cfg OpConfig) string {
		rng := rand.New(rand.NewPCG(0, seed))
		count := ops.Uint64(rng)
		km := newKeyManager(cfg.numInstances, TestkeysKeyFormat)
		g := newGenerator(rng, cfg, km)
		return formatOps(km.kf, g.generate(count))
	}

	for i := range cfgs {
		t.Run("config="+cfgs[i], func(t *testing.T) {
			cfg := DefaultOpConfig
			if cfgs[i] == "multiInstance" {
				cfg = func() OpConfig {
					cfg := multiInstanceConfig()
					cfg.numInstances = 2
					return cfg
				}
			}
			// Ensure that generate doesn't use any other source of randomness other
			// than rng.
			referenceOps := generateFromSeed(cfg())
			for range 10 {
				regeneratedOps := generateFromSeed(cfg())
				diff, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
					A:       difflib.SplitLines(referenceOps),
					B:       difflib.SplitLines(regeneratedOps),
					Context: 1,
				})
				require.NoError(t, err)
				if len(diff) > 0 {
					t.Fatalf("Diff:\n%s", diff)
				}
			}
			if testing.Verbose() {
				t.Logf("\nOps:\n%s", referenceOps)
			}
		})
	}
}

// TestGenerateDisjointKeyRanges tests that the generated key ranges do not
// overlap.
func TestGenerateDisjointKeyRanges(t *testing.T) {
	rng := randvar.NewRand()
	g := newGenerator(rng, DefaultOpConfig(), newKeyManager(1 /* numInstances */, TestkeysKeyFormat))

	for i := range 10 {
		keyRanges := g.generateDisjointKeyRanges(5)
		for j := range keyRanges {
			t.Logf("%d: %d: %s", i, j, keyRanges[j])
			for k := range keyRanges {
				if j == k {
					continue
				}
				if g.cmp(keyRanges[j].End, keyRanges[k].Start) <= 0 {
					require.Less(t, j, k)
					continue
				}
				if g.cmp(keyRanges[j].Start, keyRanges[k].End) >= 0 {
					require.Greater(t, j, k)
					continue
				}
				t.Fatalf("generated key ranges %q and %q overlap", keyRanges[j], keyRanges[k])
			}
		}
	}
}

// TestCockroachSuffixKeyspace tests the order of the suffixes in the
// cockroachkvs suffix keyspace.
func TestCockroachSuffixKeyspace(t *testing.T) {
	testCasesByMaxLogical := [][]string{
		0: {
			"",
			"0.000000001,0",
			"0.000000002,0",
			"0.000000003,0",
			"0.000000004,0",
			"0.000000005,0",
			"0.000000006,0",
			"0.000000007,0",
		},
		1: {
			"",
			"0,1",
			"0.000000001,0",
			"0.000000001,1",
			"0.000000002,0",
			"0.000000002,1",
			"0.000000003,0",
			"0.000000003,1",
			"0.000000004,0",
			"0.000000004,1",
		},
		2: {
			"",
			"0,1",
			"0,2",
			"0.000000001,0",
			"0.000000001,1",
			"0.000000001,2",
			"0.000000002,0",
			"0.000000002,1",
			"0.000000002,2",
			"0.000000003,0",
			"0.000000003,1",
			"0.000000003,2",
			"0.000000004,0",
			"0.000000004,1",
			"0.000000004,2",
		},
		3: {
			"",
			"0,1",
			"0,2",
			"0,3",
			"0.000000001,0",
			"0.000000001,1",
			"0.000000001,2",
			"0.000000001,3",
			"0.000000002,0",
			"0.000000002,1",
			"0.000000002,2",
			"0.000000002,3",
			"0.000000003,0",
			"0.000000003,1",
			"0.000000003,2",
			"0.000000003,3",
			"0.000000004,0",
			"0.000000004,1",
			"0.000000004,2",
			"0.000000004,3",
		},
	}
	for maxLogical, testCases := range testCasesByMaxLogical {
		t.Run(fmt.Sprintf("maxLogical=%d", maxLogical), func(t *testing.T) {
			ks := cockroachSuffixKeyspace{maxLogical: int64(maxLogical)}

			for si, expect := range testCases {
				suffix := ks.ToMaterializedSuffix(suffixIndex(si))
				var prettyPrinted string
				if len(suffix) > 0 {
					prettyPrinted = fmt.Sprint(cockroachkvs.FormatKeySuffix(suffix))
				}
				if expect != prettyPrinted {
					t.Errorf("ToMaterializedSuffix(%d) = %q, want %q", si, prettyPrinted, expect)
				}
				if got := ks.ToSuffixIndex(suffix); got != suffixIndex(si) {
					t.Errorf("ToSuffixIndex(%q) = %d, want %d", prettyPrinted, got, si)
				}
			}
		})
	}
}
