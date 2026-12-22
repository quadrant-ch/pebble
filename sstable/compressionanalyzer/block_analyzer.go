// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

// Package compressionanalyzer analyzes how existing blocks compress under
// different compression settings.
package compressionanalyzer

import (
	"runtime"
	"slices"

	"github.com/cockroachdb/crlib/crtime"
	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/compression"
	"github.com/quadrant-ch/pebble/v2/sstable/block"
)

// BlockAnalyzer is used to evaluate the performance and compressibility of different
// compression algorithms on sstable and blob file blocks.
type BlockAnalyzer struct {
	b             Buckets
	compressors   [numProfiles]block.Compressor
	decompressors [compression.NumAlgorithms]compression.Decompressor
	minLZFastest  compression.Compressor
	buf1          []byte
	buf2          []byte
}

// NewBlockAnalyzer returns a BlockAnalyzer. It must be closed after use.
func NewBlockAnalyzer() *BlockAnalyzer {
	a := &BlockAnalyzer{}
	for i, p := range Profiles {
		a.compressors[i] = block.MakeCompressor(p)
	}
	for i := range a.decompressors {
		a.decompressors[i] = compression.GetDecompressor(compression.Algorithm(i))
	}
	a.minLZFastest = compression.GetCompressor(compression.MinLZFastest)
	a.buf1 = make([]byte, 256*1024)
	a.buf2 = make([]byte, 256*1024)
	return a
}

// ResetCompressors the compressors. This is useful for adaptive compressors
// which keep some state; we want to clear that state for each sstable.
func (a *BlockAnalyzer) ResetCompressors() {
	for i, p := range Profiles {
		a.compressors[i].Close()
		a.compressors[i] = block.MakeCompressor(p)
	}
}

// Close releases the analyzer's compressors and decompressors.
func (a *BlockAnalyzer) Close() {
	for i := range a.compressors {
		a.compressors[i].Close()
	}
	for _, d := range a.decompressors {
		d.Close()
	}
	a.minLZFastest.Close()
	*a = BlockAnalyzer{}
}

// Block analyzes a block by measuring its compressibility and the performance
// of various compression algorithms on it.
func (a *BlockAnalyzer) Block(kind block.Kind, data []byte) {
	size := MakeBlockSize(len(data))
	compressed, _ := a.minLZFastest.Compress(a.buf1[:0], data)
	compressibility := MakeCompressibility(len(data), len(compressed))
	bucket := &a.b[kind][size][compressibility]
	bucket.UncompressedSize.Add(float64(len(data)))
	for i := range a.compressors {
		a.runExperiment(&bucket.Experiments[i], data, kind, &a.compressors[i], a.decompressors)
	}
}

// Buckets returns the results collected so far.
func (a *BlockAnalyzer) Buckets() *Buckets {
	return &a.b
}

func (a *BlockAnalyzer) runExperiment(
	pa *PerProfile,
	data []byte,
	blockKind block.Kind,
	compressor *block.Compressor,
	decompressors [compression.NumAlgorithms]compression.Decompressor,
) {
	// buf1 will hold the compressed data; it can get a bit larger in the worst
	// case, add a bit of head.
	a.buf1 = ensureLen(a.buf1, len(data)+32)
	a.buf2 = ensureLen(a.buf2, len(data))
	// Yield the processor, reducing the chance that we get preempted during
	// Compress.
	runtime.Gosched()
	t1 := crtime.NowMono()
	ci, compressed := compressor.Compress(a.buf1[:0], data, blockKind)
	compressionTime := t1.Elapsed()

	// Yield the processor, reducing the chance that we get preempted during
	// DecompressInto.
	runtime.Gosched()
	t2 := crtime.NowMono()
	if err := decompressors[ci.Algorithm()].DecompressInto(a.buf2, compressed); err != nil {
		panic(errors.NewAssertionErrorWithWrappedErrf(err, "decompressing a block that was just compressed"))
	}
	decompressionTime := t2.Elapsed()

	// CPU times are in nanoseconds per uncompressed byte.
	pa.CompressionTime.Add(float64(compressionTime)/float64(len(data)), uint64(len(data)))
	pa.DecompressionTime.Add(float64(decompressionTime)/float64(len(data)), uint64(len(data)))
	pa.CompressionRatio.Add(float64(len(data))/float64(len(compressed)), uint64(len(data)))
}

func ensureLen(b []byte, n int) []byte {
	if cap(b) < n {
		b = slices.Grow(b[:cap(b)], n-cap(b))
	}
	return b[:n]
}
