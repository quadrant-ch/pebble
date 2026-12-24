// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package record

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/crc"
)

// damageLengths are record lengths that end chunks in front of, at and behind
// a block border, and records that span blocks. Each case ends with a record
// in the block of the record before it, except the last case.
var damageLengths = map[string][]int{
	"one block":       {40, 1, 300, 7, 90},
	"block border":    {100, blockSize - legacyHeaderSize - (100 + legacyHeaderSize), 50, 60},
	"no room":         {100, blockSize - legacyHeaderSize - (100 + legacyHeaderSize) - 5, 50, 60},
	"only a header":   {100, blockSize - legacyHeaderSize - (100 + legacyHeaderSize) - legacyHeaderSize, 50},
	"several blocks":  {10, 2*blockSize + 100, 20, blockSize, 30},
	"last is a block": {10, 20, blockSize + 500},
}

// skipBitFlipCheck turns off a slow diagnosis that changes no result.
func skipBitFlipCheck(t *testing.T) {
	disableBitFlipCheckForTesting = true
	t.Cleanup(func() { disableBitFlipCheckForTesting = false })
}

// damage returns the functions that change the bytes at one place.
func damage() map[string]func(buf []byte, at int) {
	fill := func(size int, value func() byte) func([]byte, int) {
		return func(buf []byte, at int) {
			for i := at / size * size; i < min(at/size*size+size, len(buf)); i++ {
				buf[i] = value()
			}
		}
	}
	rng := rand.New(rand.NewPCG(1, 1))
	return map[string]func(buf []byte, at int){
		"bit":    func(buf []byte, at int) { buf[at] ^= 1 },
		"byte":   func(buf []byte, at int) { buf[at] ^= 0xff },
		"sector": fill(512, func() byte { return 0 }),
		"noise":  fill(512, func() byte { return byte(rng.Uint32()) }),
	}
}

// unproven returns whether damage at offset at of file can hide where the next
// chunk starts. That is so for each byte of a chunk whose header is in two
// sectors.
func unproven(file []byte, at int) bool {
	for i := 0; i+legacyHeaderSize <= len(file); {
		if blockSize-i%blockSize < legacyHeaderSize || file[i+6] == 0 {
			i = (i/blockSize + 1) * blockSize
			continue
		}
		next := i + legacyHeaderSize + int(binary.LittleEndian.Uint16(file[i+4:i+6]))
		if at < next {
			return !headerInSector(i)
		}
		i = next
	}
	return true
}

// readRecords returns the number of records in front of the end and the error
// that ends the read.
func readRecords(r *Reader, want [][]byte) (int, error) {
	for n := 0; ; n++ {
		record, err := r.Next()
		if err != nil {
			return n, err
		}
		got, err := io.ReadAll(record)
		if err != nil {
			return n, err
		}
		if n >= len(want) || !bytes.Equal(got, want[n]) {
			return n, errors.New("a record with wrong bytes")
		}
	}
}

// checkEnd checks the end of a read of a file with damage. The first intact
// records are in front of the damage. If later is true, a later record proves
// that the damaged one was synced.
func checkEnd(t *testing.T, n int, err error, intact int, later bool, at int) {
	t.Helper()
	require.LessOrEqual(t, intact, n, "offset %d: %v", at, err)
	if later {
		require.True(t, base.IsCorruptionError(err) && !IsInvalidRecord(err), "offset %d: %v", at, err)
		return
	}
	require.True(t, errors.Is(err, io.EOF) || IsInvalidRecord(err), "offset %d: %v", at, err)
}

// TestSyncedReaderDamage checks that damage of each record but the last one is
// corruption, and that damage of the last one is the end of the file.
func TestSyncedReaderDamage(t *testing.T) {
	skipBitFlipCheck(t)
	for name, lengths := range damageLengths {
		records, err := makeTestRecords(lengths...)
		require.NoError(t, err)
		last := int(records.offsets[len(lengths)-1])
		n, err := readRecords(NewSyncedReader(bytes.NewReader(records.buf)), records.records)
		require.Equal(t, io.EOF, err)
		require.Equal(t, len(lengths), n)
		for kind, change := range damage() {
			t.Run(name+"/"+kind, func(t *testing.T) {
				step := 1 + len(records.buf)/600
				for at := 0; at < len(records.buf); at += step {
					buf := bytes.Clone(records.buf)
					change(buf, at)
					first := len(buf)
					for i := range buf {
						if buf[i] != records.buf[i] {
							first = i
							break
						}
					}
					if first == len(buf) {
						continue
					}
					intact := 0
					for intact+1 < len(lengths) && int(records.offsets[intact+1]) <= first {
						intact++
					}
					// The bytes in front of a border that hold no chunk are not read.
					if first+legacyHeaderSize > (first/blockSize+1)*blockSize {
						continue
					}
					n, err := readRecords(NewSyncedReader(bytes.NewReader(buf)), records.records)
					lastIntact := bytes.Equal(buf[last:], records.buf[last:])
					if first < last && (unproven(records.buf, first) || kind == "sector" || kind == "noise") {
						// The damage can cover the header that shows the next chunk.
						require.GreaterOrEqual(t, n, intact)
						require.True(t, base.IsCorruptionError(err) || IsInvalidRecord(err), "offset %d: %v", at, err)
						continue
					}
					if !lastIntact && first < last {
						// The damage covers the only proof as well.
						require.GreaterOrEqual(t, n, intact)
						continue
					}
					checkEnd(t, n, err, intact, first < last, at)
				}
			})
		}
	}
}

// TestSyncedReaderTornRecord checks that a last record of which a crash kept
// only some sectors is the end of the file and not corruption.
func TestSyncedReaderTornRecord(t *testing.T) {
	skipBitFlipCheck(t)
	rng := rand.New(rand.NewPCG(2, 2))
	for name, lengths := range damageLengths {
		t.Run(name, func(t *testing.T) {
			records, err := makeTestRecords(lengths...)
			require.NoError(t, err)
			last := int(records.offsets[len(lengths)-1])
			for range 60 {
				buf := bytes.Clone(records.buf[:last+rng.IntN(len(records.buf)-last+1)])
				for sector := last / 512; sector*512 < len(buf); sector++ {
					if rng.IntN(2) == 0 {
						clear(buf[max(sector*512, last):min((sector+1)*512, len(buf))])
					}
				}
				n, err := readRecords(NewSyncedReader(bytes.NewReader(buf)), records.records)
				require.GreaterOrEqual(t, n, len(lengths)-1)
				checkEnd(t, n, err, len(lengths)-1, false, len(buf))
			}
		})
	}
}

// innerChunk returns bytes that look like a chunk of a file without a log
// number.
func innerChunk(size int) []byte {
	chunk := make([]byte, size)
	binary.LittleEndian.PutUint16(chunk[4:6], uint16(size-legacyHeaderSize))
	chunk[6] = fullChunkEncoding
	binary.LittleEndian.PutUint32(chunk[0:4], crc.New(chunk[6:]).Value())
	return chunk
}

// TestSyncedReaderInnerChunks checks that bytes in the last record that look
// like chunks do not make a torn write look like corruption. The record starts
// at each offset of a sector, and a crash loses any of its sectors and its end.
func TestSyncedReaderInnerChunks(t *testing.T) {
	skipBitFlipCheck(t)
	rng := rand.New(rand.NewPCG(5, 5))
	for _, border := range []int{sectorSize, blockSize - 1500} {
		for start := border; start < border+sectorSize; start++ {
			first := bytes.Repeat([]byte("a"), start-legacyHeaderSize)
			var second []byte
			for len(second) < 3000 {
				second = append(second, innerChunk(8+rng.IntN(3)*4)...)
			}
			second = append(second, "the rest of the record"...)
			var buf bytes.Buffer
			w := NewWriter(&buf)
			for _, record := range [][]byte{first, second} {
				_, err := w.WriteRecord(record)
				require.NoError(t, err)
			}
			require.NoError(t, w.Close())
			for range 20 {
				torn := bytes.Clone(buf.Bytes())
				for sector := start / sectorSize; sector*sectorSize < len(torn); sector++ {
					if sector == start/sectorSize || rng.IntN(3) == 0 {
						clear(torn[max(sector*sectorSize, start):min((sector+1)*sectorSize, len(torn))])
					}
				}
				if rng.IntN(2) == 0 {
					torn = torn[:start+rng.IntN(len(torn)-start)]
				}
				n, err := readRecords(NewSyncedReader(bytes.NewReader(torn)), [][]byte{first, second})
				require.Equal(t, 1, n)
				require.True(t, errors.Is(err, io.EOF) || IsInvalidRecord(err), "start %d: %v", start, err)
			}
		}
	}
}

// TestSyncedReaderChecksums checks that one block needs few checksums, whatever
// its bytes are.
func TestSyncedReaderChecksums(t *testing.T) {
	skipBitFlipCheck(t)
	block := make([]byte, blockSize)
	for i := 0; i+legacyHeaderSize < len(block); i += legacyHeaderSize + 1 {
		binary.LittleEndian.PutUint32(block[i:], 1)
		binary.LittleEndian.PutUint16(block[i+4:], 1)
		block[i+6] = fullChunkEncoding
	}
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			_, err := NewSyncedReader(bytes.NewReader(block)).Next()
			require.True(b, IsInvalidRecord(err), "%v", err)
		}
	})
	require.Less(t, result.NsPerOp(), int64(200_000_000))
}
