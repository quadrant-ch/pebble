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
	for from+legacyHeaderSize <= r.n {
		end, valid := r.syncedChunkAt(from)
		if valid {
			// A crash can leave the later chunks of the last record without its first
			// one, so only the start of another record is a proof.
			position := headerFormatMappings[r.buf[from+6]].chunkPosition
			if position == fullChunkPosition || position == firstChunkPosition {
				return true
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
	if i+legacyHeaderSize > r.n {
		return 0, false
	}
	if !isLegacyChunk(r.buf[i+6]) {
		// A crash writes a sector whole or leaves it as zeros. So this header is
		// damaged and not torn, if it is in one sector and not all zeros. Its length
		// then shows the next chunk, as for a wrong checksum.
		if !headerInSector(i) || zeroHeader(r.buf[i:i+legacyHeaderSize]) {
			return 0, false
		}
		end = i + legacyHeaderSize + int(binary.LittleEndian.Uint16(r.buf[i+4:i+6]))
		if end > r.n {
			return 0, false
		}
		return end, false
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

// zeroHeader returns whether each byte of a chunk header is zero.
func zeroHeader(header []byte) bool {
	for _, b := range header {
		if b != 0 {
			return false
		}
	}
	return true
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

// syncedCorruption returns the error for an invalid record of a file of synced
// records that has a later record behind it.
func (r *Reader) syncedCorruption() error {
	r.err = base.CorruptionErrorf("pebble/record: invalid record at offset %d in front of a valid record",
		errors.Safe(r.invalidOffset))
	return r.err
}
