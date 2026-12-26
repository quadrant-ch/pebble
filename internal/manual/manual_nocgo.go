// Copyright 2020 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !cgo

package manual

import (
	"unsafe"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
)

// Provides versions of New and Free when cgo is not available (e.g. cross
// compilation).

// New allocates a slice of size n.
func New(purpose Purpose, n uintptr) Buf {
	if n == 0 {
		return Buf{}
	}
	recordAlloc(purpose, n)
	return Buf{
		data: unsafe.Pointer(unsafe.SliceData(make([]byte, n))),
		n:    n,
	}
}

// Free frees the specified slice. It has to be exactly the slice that was
// returned by New.
func Free(purpose Purpose, b Buf) {
	invariants.MaybeMangle(b.Slice())
	// The garbage collector takes the memory when nothing refers to it. No other
	// allocation gets it before, so a reader with a stale reference never sees the
	// data of another block.
	recordFree(purpose, b.n)
}
