// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package record

import (
	"encoding/binary"
	"io"

	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/crc"
)

// sectorSize is the size of the pieces that a disk writes whole.
const sectorSize = 512

// NewSyncedReader returns a reader for a file without a log number, such as a
// MANIFEST, whose writer synced each record before it wrote the next one, and
// that no older file had used. In such a file, an invalid record with a later
// record behind it is always corruption. The reader then returns a corruption
// error, for which IsInvalidRecord returns false.
func NewSyncedReader(r io.Reader) *Reader {
	rr := NewReader(r, 0 /* logNum */)
	rr.syncedRecords = true
	return rr
}

// hasLaterRecord returns whether another record of a file of synced records
// starts in the current block at the chunk border at offset from or behind it.
//
// Bytes in the middle of a record can look like a chunk. So the reader never
// searches for a chunk. It follows the lengths in the headers. A crash leaves a
// header that was not synced whole or as zeros, if it is in one sector.
func (r *Reader) hasLaterRecord(from int) bool {
	repaired := false
	for from+legacyHeaderSize <= r.n {
		end, valid := r.syncedChunkAt(from)
		if valid {
			// A crash can leave the later chunks of the last record without its first
			// one, so only the start of another record is a proof.
			position := headerFormatMappings[r.buf[from+6]].chunkPosition
			if position == fullChunkPosition || position == firstChunkPosition {
				return true
			}
		} else if _, follows := r.syncedChunkAt(end); !repaired && (end == 0 || !follows) {
			// One repair bounds the time that hostile bytes can cost.
			repaired = true
			if right := r.repairedEnd(from); right != 0 {
				end = right
			}
		}
		if end == 0 {
			return false
		}
		from = end
	}
	return false
}

// syncedChunkAt returns the end of the chunk at offset i of the current block
// and whether its checksum is right. The end is 0 if the header does not show
// it.
func (r *Reader) syncedChunkAt(i int) (end int, valid bool) {
	if i+legacyHeaderSize > r.n || !isLegacyChunk(r.buf[i+6]) {
		return 0, false
	}
	end = i + legacyHeaderSize + int(binary.LittleEndian.Uint16(r.buf[i+4:i+6]))
	if end > r.n {
		return 0, false
	}
	if binary.LittleEndian.Uint32(r.buf[i:i+4]) == crc.New(r.buf[i+6:end]).Value() {
		return end, true
	}
	if !headerInSector(i) {
		return 0, false
	}
	return end, false
}

// isLegacyChunk returns whether encoding is one of the chunks without a log
// number.
func isLegacyChunk(encoding byte) bool {
	return encoding >= fullChunkEncoding && encoding <= lastChunkEncoding
}

// headerInSector returns whether the header of a legacy chunk at offset i is in
// one sector.
func headerInSector(i int) bool {
	return i/sectorSize == (i+legacyHeaderSize-1)/sectorSize
}

// repairedEnd returns the end of the chunk at offset i if only its length or
// only its type is damaged, or 0. The checksum shows the end.
func (r *Reader) repairedEnd(i int) int {
	want := binary.LittleEndian.Uint32(r.buf[i : i+4])
	if want == 0 || !headerInSector(i) {
		return 0
	}
	start := i + legacyHeaderSize
	if !isLegacyChunk(r.buf[i+6]) {
		end := start + int(binary.LittleEndian.Uint16(r.buf[i+4:i+6]))
		if end > r.n {
			return 0
		}
		for encoding := byte(fullChunkEncoding); encoding <= lastChunkEncoding; encoding++ {
			if crc.New([]byte{encoding}).Update(r.buf[start:end]).Value() == want {
				return end
			}
		}
		return 0
	}
	sum := crc.New(r.buf[i+6 : start])
	for end := start; end < r.n; end++ {
		sum = sum.Update(r.buf[end : end+1])
		if sum.Value() != want {
			continue
		}
		if _, valid := r.syncedChunkAt(end + 1); valid {
			return end + 1
		}
	}
	return 0
}

// syncedCorruption returns the error for an invalid record of a file of synced
// records that has a later record behind it.
func (r *Reader) syncedCorruption() error {
	r.err = base.CorruptionErrorf("pebble/record: invalid record at offset %d in front of a valid record",
		errors.Safe(r.invalidOffset))
	return r.err
}
