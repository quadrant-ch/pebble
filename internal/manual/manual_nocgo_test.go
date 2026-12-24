// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !cgo

package manual

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
)

// TestFreeKeepsBytes checks that released memory keeps its bytes while something
// still refers to it, also after other allocations of the same size.
func TestFreeKeepsBytes(t *testing.T) {
	if invariants.Enabled {
		t.Skip("invariants builds overwrite released memory on purpose")
	}
	const size = 4376
	want := bytes.Repeat([]byte("a"), size)
	b := New(BlockCacheData, size)
	stale := b.Slice()
	copy(stale, want)
	Free(BlockCacheData, b)
	for range 100 {
		other := New(BlockCacheData, size)
		require.Equal(t, make([]byte, size), other.Slice())
		copy(other.Slice(), bytes.Repeat([]byte("b"), size))
		Free(BlockCacheData, other)
	}
	require.Equal(t, want, stale)
}

// TestNewAllocatesItsSize checks that an allocation takes less than a quarter more
// than its size, for sizes shortly above a power of two.
func TestNewAllocatesItsSize(t *testing.T) {
	const count = 1000
	for _, size := range []uintptr{264, 4376, 33000} {
		bufs := make([]Buf, count)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := range bufs {
			bufs[i] = New(BlockCacheData, size)
		}
		runtime.ReadMemStats(&after)
		for _, b := range bufs {
			Free(BlockCacheData, b)
		}
		require.Less(t, (after.TotalAlloc-before.TotalAlloc)/count, uint64(size+size/4), "size %d", size)
	}
}
