// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package block

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
	"github.com/quadrant-ch/pebble/v2/internal/cache"
	"github.com/quadrant-ch/pebble/v2/internal/invariants"
	"github.com/quadrant-ch/pebble/v2/internal/sstableinternal"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/sstable/block/blockkind"
)

// testBlock is a block of a testFile.
type testBlock struct {
	bh   Handle
	want []byte
}

// testFile holds blocks. It calls onRead after each read with the buffer that it
// filled, and returns the error of onRead.
type testFile struct {
	objstorage.NoopReadHandle

	// checksum is CRC32c if it is not set.
	checksum ChecksumType
	data     []byte
	// limit is the most bytes that a read fills, without an error. 0 is no limit.
	limit  int
	onRead func(ctx context.Context, p []byte) error
}

func (f *testFile) ReadAt(ctx context.Context, p []byte, off int64) error {
	from := f.data[off:]
	if f.limit > 0 {
		from = from[:f.limit]
	}
	copy(p, from)
	return f.onRead(ctx, p)
}

func (f *testFile) Size() int64 { return int64(len(f.data)) }

func (f *testFile) NewReadHandle(objstorage.ReadBeforeSize) objstorage.ReadHandle { return f }

func (f *testFile) checksumType() ChecksumType {
	if f.checksum == ChecksumTypeNone {
		return ChecksumTypeCRC32c
	}
	return f.checksum
}

// add appends the payload as a block with a valid checksum.
func (f *testFile) add(indicator CompressionIndicator, payload, want []byte) testBlock {
	bh := Handle{Offset: uint64(len(f.data)), Length: uint64(len(payload))}
	var checksummer Checksummer
	checksummer.Init(f.checksumType())
	trailer := MakeTrailer(byte(indicator), checksummer.Checksum(payload, byte(indicator)))
	f.data = append(append(f.data, payload...), trailer[:]...)
	return testBlock{bh: bh, want: want}
}

// addCompressed appends a compressed block of size bytes.
func (f *testFile) addCompressed(t *testing.T, size int, fill byte) testBlock {
	return f.addBlock(t, bytes.Repeat([]byte{fill}, size))
}

// addBlock appends a compressed block.
func (f *testFile) addBlock(t *testing.T, content []byte) testBlock {
	want := bytes.Clone(content)
	compressor := MakeCompressor(SnappyCompression)
	defer compressor.Close()
	indicator, payload := compressor.Compress(nil, want, blockkind.SSTableData)
	require.Equal(t, SnappyCompressionIndicator, indicator)
	return f.add(indicator, bytes.Clone(payload), want)
}

func (f *testFile) reader() *Reader {
	r := &Reader{}
	r.Init(f, ReaderOptions{LoggerAndTracer: base.NoopLoggerAndTracer{}}, f.checksumType())
	return r
}

func readTestBlock(ctx context.Context, r *Reader, bh Handle, kind Kind) (BufferHandle, error) {
	return r.Read(ctx, NoReadEnv, nil, bh, kind, func(*Metadata, []byte) error { return nil })
}

// TestReadKeepsNoFileBuffer proves that neither a block nor an error of a read
// depends on the buffer that the file filled. It must not run in parallel with other
// tests, because it writes to buffers that the pool owns.
func TestReadKeepsNoFileBuffer(t *testing.T) {
	for _, checksum := range []ChecksumType{ChecksumTypeCRC32c, ChecksumTypeXXHash64} {
		t.Run(checksum.String(), func(t *testing.T) { testReadKeepsNoFileBuffer(t, checksum) })
	}
}

func testReadKeepsNoFileBuffer(t *testing.T, checksum ChecksumType) {
	var filled []byte
	f := &testFile{checksum: checksum, onRead: func(_ context.Context, p []byte) error {
		filled = p
		return nil
	}}
	noise := make([]byte, 100<<10)
	rng := rand.New(rand.NewPCG(1, 0))
	for i := range noise {
		noise[i] = byte(rng.Uint32())
	}
	snappyOf := func(b []byte) []byte {
		compressor := MakeCompressor(SnappyCompression)
		defer compressor.Close()
		_, payload := compressor.Compress(nil, b, blockkind.SSTableData)
		return bytes.Clone(payload)
	}
	// The length at the start of the payload stays valid.
	badBody := snappyOf(bytes.Repeat([]byte("ab"), 2000))
	for i := 2; i < len(badBody); i++ {
		badBody[i] = 0xff
	}
	badLength := bytes.Repeat([]byte{0xff}, 100)
	raw := func(size int) testBlock { return f.add(NoCompressionIndicator, noise[:size], noise[:size]) }
	errInit := errors.New("the metadata function failed")

	for _, tc := range []struct {
		name  string
		kind  Kind
		block testBlock
		// direct is true if the read uses no pooled buffer.
		direct bool
		// damaged is true if the file changes the block after its checksum was
		// written.
		damaged bool
		// initErr is the error of the metadata function.
		initErr error
	}{
		{name: "compressed", kind: blockkind.SSTableData, block: f.addCompressed(t, 4096, 'a')},
		{name: "compressed large", kind: blockkind.SSTableData, direct: true, block: f.addCompressed(t, 2<<20, 'a')},
		{name: "raw", kind: blockkind.SSTableData, block: raw(3000)},
		// With the trailer of 5 bytes, these blocks have 1024, 4096 and 4097 bytes.
		{name: "raw full step", kind: blockkind.SSTableData, block: raw(1019)},
		{name: "raw largest pooled", kind: blockkind.SSTableData, block: raw(4091)},
		{name: "raw smallest direct", kind: blockkind.SSTableData, direct: true, block: raw(4092)},
		{name: "raw empty", kind: blockkind.SSTableData, block: f.add(NoCompressionIndicator, nil, []byte{})},
		{name: "raw large", kind: blockkind.SSTableData, direct: true, block: raw(len(noise))},
		{name: "filter", kind: blockkind.Filter, direct: true, block: raw(3000)},
		{name: "compressed init error", kind: blockkind.SSTableData, block: f.addCompressed(t, 4096, 'a'), initErr: errInit},
		{name: "raw init error", kind: blockkind.SSTableData, block: raw(3000), initErr: errInit},
		{name: "bad checksum", kind: blockkind.SSTableData, damaged: true, block: f.addCompressed(t, 4096, 'a')},
		{name: "bad length", kind: blockkind.SSTableData, block: f.add(SnappyCompressionIndicator, badLength, nil)},
		{name: "bad body", kind: blockkind.SSTableData, block: f.add(SnappyCompressionIndicator, badBody, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := tc.block.bh
			if tc.damaged {
				f.data[bh.Offset] ^= 0xff
				defer func() { f.data[bh.Offset] ^= 0xff }()
			}
			onDisk := bytes.Clone(f.data[bh.Offset : bh.Offset+bh.Length+TrailerLen])

			handle, err := f.reader().Read(t.Context(), NoReadEnv, nil, bh, tc.kind,
				func(*Metadata, []byte) error { return tc.initErr })
			defer handle.Release()
			if raw := tc.block.want != nil && f.data[bh.Offset+bh.Length] == byte(NoCompressionIndicator); raw &&
				err == nil && bh.Length > 0 {
				require.Equal(t, tc.direct, &filled[0] == &handle.BlockData()[0])
			}
			// The pooled buffer belongs to somebody else after the read. A block that
			// has no pooled buffer keeps the memory of the read.
			if !tc.direct {
				// Many reads can hold a buffer at once, so each one must be small.
				require.Less(t, cap(filled)-len(filled), fileBufferStep)
				for i := range filled {
					filled[i] = 0xdb
				}
			}
			switch {
			case tc.initErr != nil:
				require.ErrorIs(t, err, tc.initErr)
			case tc.damaged:
				require.ErrorContains(t, err, "checksum mismatch")
				require.True(t, base.IsCorruptionError(err))
				require.Equal(t, onDisk, base.ExtractCorruptBlockData(err))
			case tc.block.want == nil:
				require.Error(t, err)
				require.True(t, base.IsCorruptionError(err))
			default:
				require.NoError(t, err)
				require.True(t, bytes.Equal(tc.block.want, handle.BlockData()))
			}
		})
	}
}

// TestDamagedBlockLength proves that a block with a length that no pooled buffer has
// uses none, also if the length overflows with the trailer.
func TestDamagedBlockLength(t *testing.T) {
	r := (&testFile{}).reader()
	for _, tc := range []struct {
		length uint64
		pooled bool
	}{
		{0, true},
		{4091, true},
		{4092, false},
		{math.MaxInt64, false},
		{math.MaxUint64 - 4, false},
		{math.MaxUint64, false},
	} {
		require.Equal(t, tc.pooled, r.needsFileBuffer(NoReadEnv, blockkind.SSTableData, tc.length), "length %d", tc.length)
	}
}

// TestReadIntoBufferPool proves that a read with a BufferPool leaves the block in
// that pool, and that each failed read gives its buffers back.
func TestReadIntoBufferPool(t *testing.T) {
	var filled []byte
	f := &testFile{onRead: func(_ context.Context, p []byte) error {
		filled = p
		return nil
	}}
	content := bytes.Repeat([]byte("ab"), 1500)
	raw := f.add(NoCompressionIndicator, content, content)
	compressed := f.addBlock(t, content)
	bad := f.add(SnappyCompressionIndicator, bytes.Repeat([]byte{0xff}, 100), nil)

	var pool BufferPool
	pool.Init(2, ForCompaction)
	// Release panics if a buffer is still in use.
	defer pool.Release()
	read := func(block testBlock) (BufferHandle, error) {
		return f.reader().Read(t.Context(), ReadEnv{BufferPool: &pool}, nil, block.bh, blockkind.SSTableData,
			func(*Metadata, []byte) error { return nil })
	}
	for _, block := range []testBlock{raw, compressed} {
		handle, err := read(block)
		require.NoError(t, err)
		require.Equal(t, content, handle.BlockData())
		require.Equal(t, block.bh == raw.bh, &filled[0] == &handle.BlockData()[0])
		handle.Release()
	}
	_, err := read(bad)
	require.True(t, base.IsCorruptionError(err))
}

// TestCachedBlockKeepsNoFileBuffer proves that a block in the cache does not depend on
// the pooled buffer of the read that loaded it. It must not run in parallel with other
// tests, because it writes to a buffer that the pool owns.
func TestCachedBlockKeepsNoFileBuffer(t *testing.T) {
	var fills [][]byte
	f := &testFile{onRead: func(_ context.Context, p []byte) error {
		fills = append(fills, p)
		return nil
	}}
	content := bytes.Repeat([]byte("ab"), 1500)
	blocks := []testBlock{f.addBlock(t, content), f.add(NoCompressionIndicator, content, content)}

	c := cache.New(1 << 20)
	defer c.Unref()
	cacheHandle := c.NewHandle()
	defer cacheHandle.Close()
	r := &Reader{}
	r.Init(f, ReaderOptions{
		CacheOpts:       sstableinternal.CacheOptions{CacheHandle: cacheHandle, FileNum: 1},
		LoggerAndTracer: base.NoopLoggerAndTracer{},
	}, ChecksumTypeCRC32c)
	for i, block := range blocks {
		// The second read finds the block in the cache.
		for range 2 {
			handle, err := readTestBlock(t.Context(), r, block.bh, blockkind.SSTableData)
			require.NoError(t, err)
			require.Len(t, fills, i+1)
			for j := range fills[i] {
				fills[i][j] = 0xdb
			}
			require.Equal(t, content, handle.BlockData())
			handle.Release()
		}
	}
}

// TestFileBufferSecondRelease proves that a second release of a buffer panics in
// invariants builds, so that two reads never get the same buffer.
func TestFileBufferSecondRelease(t *testing.T) {
	if !invariants.Enabled {
		t.Skip("only invariants builds check this")
	}
	fb := newFileBuffer(100)
	fb.release()
	require.Panics(t, fb.release)
}

// TestShortReadWithoutError proves that a read fails if the file fills only a part of
// the buffer, also if the rest held an older block of the same length, and that the
// error has no byte of the older block.
func TestShortReadWithoutError(t *testing.T) {
	var filled []byte
	f := &testFile{onRead: func(_ context.Context, p []byte) error {
		filled = p
		return nil
	}}
	rng := rand.New(rand.NewPCG(1, 0))
	content := make([]byte, 4096)
	for i := range 1000 {
		content[i] = byte(rng.Uint32())
	}
	older := f.addBlock(t, content)
	content[900] ^= 0xff
	newer := f.addBlock(t, content)
	require.Equal(t, older.bh.Length, newer.bh.Length)
	// The two blocks are equal up to a byte in the second half.
	half := newer.bh.Length / 2
	require.True(t, bytes.HasPrefix(f.data[newer.bh.Offset:], f.data[older.bh.Offset:older.bh.Offset+half]))

	// The bytes of the file, and zeros where it filled nothing.
	wantReport := make([]byte, newer.bh.Length+TrailerLen)
	copy(wantReport, f.data[newer.bh.Offset:newer.bh.Offset+half])

	r := f.reader()
	reused := 0
	// Repeat, because race builds drop some of the buffers in a pool.
	for range 50 {
		f.limit = 0
		handle, err := readTestBlock(t.Context(), r, older.bh, blockkind.SSTableData)
		require.NoError(t, err)
		handle.Release()
		olderBuffer := filled
		f.limit = int(half)
		_, err = readTestBlock(t.Context(), r, newer.bh, blockkind.SSTableData)
		if &olderBuffer[0] == &filled[0] {
			reused++
		}
		require.ErrorContains(t, err, "checksum mismatch")
		require.Equal(t, wantReport, base.ExtractCorruptBlockData(err))
	}
	if !buildtags.Race {
		require.Positive(t, reused, "no short read got the buffer of the older block")
	}
}

// TestRawReadsCopyOnce proves that a reader copies only the first of many raw blocks
// of a kind, and none of a kind that the writer never compresses.
func TestRawReadsCopyOnce(t *testing.T) {
	var filled []byte
	f := &testFile{onRead: func(_ context.Context, p []byte) error {
		filled = p
		return nil
	}}
	content := bytes.Repeat([]byte("ab"), 2000)
	raw := f.add(NoCompressionIndicator, content, content)
	compressed := f.addBlock(t, content)

	for _, tc := range []struct {
		name   string
		kind   Kind
		blocks []testBlock
		copies int
	}{
		{"raw", blockkind.SSTableData, []testBlock{raw, raw, raw, raw}, 1},
		{"compressed", blockkind.SSTableData, []testBlock{compressed, compressed}, 0},
		{"mixed", blockkind.SSTableData, []testBlock{raw, raw, compressed, raw, raw}, 2},
		{"filter", blockkind.Filter, []testBlock{raw, raw}, 0},
		{"range deletions", blockkind.RangeDel, []testBlock{raw, raw}, 0},
		{"range keys", blockkind.RangeKey, []testBlock{raw, raw}, 0},
		{"blob liveness", blockkind.BlobReferenceValueLivenessIndex, []testBlock{raw, raw}, 0},
		{"tiering histogram", blockkind.TieringHistogram, []testBlock{raw, raw}, 0},
		{"metadata", blockkind.Metadata, []testBlock{raw, raw}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := f.reader()
			copies := 0
			for _, block := range tc.blocks {
				handle, err := readTestBlock(t.Context(), r, block.bh, tc.kind)
				require.NoError(t, err)
				require.True(t, bytes.Equal(content, handle.BlockData()))
				if block.bh == raw.bh && &filled[0] != &handle.BlockData()[0] {
					copies++
				}
				handle.Release()
			}
			require.Equal(t, tc.copies, copies)
		})
	}
}

// TestReadAfterFailedRead proves that a file that still writes to the buffer of a
// failed read cannot damage a later read.
func TestReadAfterFailedRead(t *testing.T) {
	var abandoned [][]byte
	f := &testFile{onRead: func(ctx context.Context, p []byte) error {
		if err := ctx.Err(); err != nil {
			abandoned = append(abandoned, p)
			return err
		}
		for _, late := range abandoned {
			for i := range late {
				late[i] = 0xdb
			}
		}
		return nil
	}}
	block := f.addCompressed(t, 4096, 'a')
	r := f.reader()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	// Repeat, because race builds drop some of the buffers in a pool.
	for range 50 {
		_, err := readTestBlock(canceled, r, block.bh, blockkind.SSTableData)
		require.ErrorIs(t, err, context.Canceled)
		handle, err := readTestBlock(t.Context(), r, block.bh, blockkind.SSTableData)
		require.NoError(t, err)
		require.True(t, bytes.Equal(block.want, handle.BlockData()))
		handle.Release()
	}
}

// TestParallelReads proves that parallel reads do not get the data of each other.
func TestParallelReads(t *testing.T) {
	f := &testFile{onRead: func(context.Context, []byte) error { return nil }}
	blocks := make([]testBlock, 0, 64)
	for i := range 32 {
		blocks = append(blocks, f.addCompressed(t, 1000+500*i, byte(i)))
		raw := bytes.Repeat([]byte{byte(i), 0xaa}, 300+100*i)
		blocks = append(blocks, f.add(NoCompressionIndicator, raw, raw))
	}
	r := f.reader()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(g), 0))
			for range 1000 {
				block := blocks[rng.IntN(len(blocks))]
				handle, err := readTestBlock(t.Context(), r, block.bh, blockkind.SSTableData)
				if err != nil || !bytes.Equal(block.want, handle.BlockData()) {
					t.Errorf("block at %d: wrong data, error %v", block.bh.Offset, err)
				}
				handle.Release()
			}
		})
	}
	wg.Wait()
}

// longDecompression appends a compressed block whose decompression takes some
// milliseconds, although its bytes in the file fit into a pooled buffer.
func (f *testFile) longDecompression() testBlock {
	const blocks, blockSize = 512, 128 << 10
	const size = blocks * blockSize
	// A frame of zstd with one segment and its size in 4 bytes. Each of its blocks is
	// one byte that is repeated.
	payload := binary.AppendUvarint(nil, size)
	payload = append(payload, 0x28, 0xb5, 0x2f, 0xfd, 0xa0)
	payload = binary.LittleEndian.AppendUint32(payload, size)
	want := make([]byte, 0, size)
	for i := range blocks {
		const repeated, last = 1 << 1, 1
		header := blockSize<<3 | repeated
		if i == blocks-1 {
			header |= last
		}
		payload = append(payload, byte(header), byte(header>>8), byte(header>>16), byte(i))
		want = append(want, bytes.Repeat([]byte{byte(i)}, blockSize)...)
	}
	return f.add(ZstdCompressionIndicator, payload, want)
}

// TestNoReuseDuringDecompression proves that nobody gets the pooled buffer of a read
// before its block is decompressed.
func TestNoReuseDuringDecompression(t *testing.T) {
	f := &testFile{onRead: func(_ context.Context, p []byte) error {
		// A pool keeps one buffer for the processor that released it. This one takes that
		// place, so the other goroutines can get the buffer of the read at once.
		(&fileBuffer{b: make([]byte, len(p), cap(p))}).release()
		return nil
	}}
	block := f.longDecompression()
	size := int(block.bh.Length) + TrailerLen
	require.LessOrEqual(t, size, maxFileBufferSize)
	pool := &fileBufferPools[(size-1)/fileBufferStep]

	var done atomic.Bool
	var wg sync.WaitGroup
	defer func() {
		done.Store(true)
		wg.Wait()
	}()
	for range 3 {
		wg.Go(func() {
			for !done.Load() {
				if fb, ok := pool.Get().(*fileBuffer); ok {
					b := fb.b[:cap(fb.b)]
					for i := range b {
						b[i] = 0xdb
					}
				}
			}
		})
	}
	for range 5 {
		handle, err := readTestBlock(t.Context(), f.reader(), block.bh, blockkind.SSTableData)
		require.NoError(t, err)
		require.True(t, bytes.Equal(block.want, handle.BlockData()))
		handle.Release()
	}
}

// TestReadAllocations proves that the read of a compressed block allocates only the
// block that stays in memory.
func TestReadAllocations(t *testing.T) {
	if buildtags.Cgo || buildtags.Race || buildtags.Invariants {
		t.Skip("cgo does not use the Go heap, race builds drop pooled buffers, and invariants allocate")
	}
	f := &testFile{onRead: func(context.Context, []byte) error { return nil }}
	block := f.addCompressed(t, 4096, 'a')
	r := f.reader()
	// One raw block of the same kind must not change the reads for good.
	raw := f.add(NoCompressionIndicator, []byte("raw"), []byte("raw"))
	for _, bh := range []Handle{raw.bh, block.bh} {
		handle, err := readTestBlock(t.Context(), r, bh, blockkind.SSTableData)
		require.NoError(t, err)
		handle.Release()
	}
	allocations := testing.AllocsPerRun(100, func() {
		handle, err := readTestBlock(t.Context(), r, block.bh, blockkind.SSTableData)
		require.NoError(t, err)
		handle.Release()
	})
	// The value of the cache and its data.
	require.LessOrEqual(t, allocations, 2.0)
}
