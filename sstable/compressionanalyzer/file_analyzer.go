// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package compressionanalyzer

import (
	"cmp"
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/tokenbucket"

	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/sstable/block"
	"github.com/quadrant-ch/pebble/v2/sstable/block/blockkind"
)

// FileAnalyzer is used to analyze blocks in sstable files.
//
// TODO(radu): add support for blob files.
type FileAnalyzer struct {
	blockAnalyzer *BlockAnalyzer

	readLimiter *tokenbucket.TokenBucket
	sstReadOpts sstable.ReaderOptions
}

// NewFileAnalyzer returns a FileAnalyzer that limits its read rate with the
// given token bucket, if it is non-nil. It must be closed after use.
func NewFileAnalyzer(
	readLimiter *tokenbucket.TokenBucket, sstReadOpts sstable.ReaderOptions,
) *FileAnalyzer {
	if sstReadOpts.CacheOpts.CacheHandle != nil {
		// We do not support using a cache here (we don't properly populate the
		// block metadata).
		panic(errors.AssertionFailedf("sstReadOpts.CacheOpts.CacheHandle must be nil"))
	}
	return &FileAnalyzer{
		blockAnalyzer: NewBlockAnalyzer(),
		readLimiter:   readLimiter,
		sstReadOpts:   sstReadOpts,
	}
}

// Buckets returns the results collected so far.
func (fa *FileAnalyzer) Buckets() *Buckets {
	return fa.blockAnalyzer.Buckets()
}

// Close releases the resources of the analyzer.
func (fa *FileAnalyzer) Close() {
	if fa.blockAnalyzer != nil {
		fa.blockAnalyzer.Close()
	}
	*fa = FileAnalyzer{}
}

// SSTable analyzes the blocks in an sstable file and closes the readable (even
// in error cases).
func (fa *FileAnalyzer) SSTable(ctx context.Context, readable objstorage.Readable) error {
	fa.blockAnalyzer.ResetCompressors()
	r, err := sstable.NewReader(ctx, readable, fa.sstReadOpts)
	if err != nil {
		_ = readable.Close()
		return err
	}
	defer func() { _ = r.Close() }()

	// Obtain the layout.
	//nolint:contextcheck // Layout takes no context.
	layout, err := r.Layout()
	if err != nil {
		return err
	}

	rh := readable.NewReadHandle(objstorage.NoReadBefore)
	rh.SetupForCompaction()
	defer func() { _ = rh.Close() }()
	br := r.BlockReader()

	type kindAndHandle struct {
		kind   block.Kind
		handle block.Handle
	}
	var blocks []kindAndHandle
	addBlock := func(kind block.Kind, handle block.Handle) {
		blocks = append(blocks, kindAndHandle{kind: kind, handle: handle})
	}

	for i := range layout.Data {
		addBlock(blockkind.SSTableData, layout.Data[i].Handle)
	}
	for i := range layout.Index {
		addBlock(blockkind.SSTableIndex, layout.Index[i])
	}
	addBlock(blockkind.SSTableIndex, layout.TopIndex)
	for i := range layout.Filter {
		addBlock(blockkind.Filter, layout.Filter[i].Handle)
	}
	addBlock(blockkind.RangeDel, layout.RangeDel)
	addBlock(blockkind.RangeKey, layout.RangeKey)
	for i := range layout.ValueBlock {
		addBlock(blockkind.SSTableValue, layout.ValueBlock[i])
	}
	addBlock(blockkind.Metadata, layout.ValueIndex)

	// Sort blocks by offset (to make effective use of readahead).
	slices.SortFunc(blocks, func(a, b kindAndHandle) int {
		return cmp.Compare(a.handle.Offset, b.handle.Offset)
	})

	for _, b := range blocks {
		if err := fa.sstBlock(ctx, rh, b.kind, b.handle, br); err != nil {
			return err
		}
	}

	return nil
}

func (fa *FileAnalyzer) sstBlock(
	ctx context.Context, rh objstorage.ReadHandle, kind block.Kind, bh block.Handle, r *block.Reader,
) error {
	if bh.Length == 0 {
		return nil
	}
	if fa.readLimiter != nil {
		if err := fa.readLimiter.WaitCtx(ctx, tokenbucket.Tokens(bh.Length)); err != nil {
			return errors.Wrap(err, "waiting for the read rate limiter")
		}
	}
	h, err := r.Read(ctx, block.NoReadEnv, rh, bh, kind, func(*block.Metadata, []byte) error { return nil })
	if err != nil {
		return err
	}
	fa.blockAnalyzer.Block(kind, h.BlockData())
	h.Release()
	return nil
}
