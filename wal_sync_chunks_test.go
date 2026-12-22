// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"encoding/binary"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// WAL chunk layout, as defined by the record package.
const (
	walBlockSize = 32 << 10
	// Chunk encodings 5-8 are recyclable chunks, 9-12 WAL sync chunks.
	recyclableChunkFirstEncoding = 5
	walSyncChunkFirstEncoding    = 9
	walSyncChunkLastEncoding     = 12
	recyclableChunkHeaderSize    = 11
	walSyncChunkHeaderSize       = 19
)

// walChunk describes a chunk of a WAL file.
type walChunk struct {
	pos      int
	encoding byte
	// headerSize is the size of the chunk header.
	headerSize int
	// length is the size of the chunk payload.
	length int
	// syncedOffset is the synced offset of a WAL sync chunk.
	syncedOffset uint64
	// recordStart is true for the first chunk of a record.
	recordStart bool
	// recordEnd is true for the last chunk of a record.
	recordEnd bool
}

// end returns the offset just past the chunk.
func (c walChunk) end() int { return c.pos + c.headerSize + c.length }

// parseWALChunks returns the chunks of a WAL file with the given log number,
// up to its EOF trailer or the end of its data.
func parseWALChunks(t *testing.T, log []byte, logNum uint32) []walChunk {
	t.Helper()
	var chunks []walChunk
	for i := 0; i+recyclableChunkHeaderSize <= len(log); {
		if rem := walBlockSize - i%walBlockSize; rem < recyclableChunkHeaderSize {
			i += rem
			continue
		}
		encoding := log[i+6]
		if encoding == 0 {
			// The zeroed rest of a block.
			i += walBlockSize - i%walBlockSize
			continue
		}
		require.GreaterOrEqual(t, encoding, byte(recyclableChunkFirstEncoding), "chunk at %d", i)
		require.LessOrEqual(t, encoding, byte(walSyncChunkLastEncoding), "chunk at %d", i)
		if binary.LittleEndian.Uint32(log[i+7:i+11]) != logNum {
			// EOF trailer.
			break
		}
		// Positions are full, first, middle and last within each format.
		position := (encoding - recyclableChunkFirstEncoding) % 4
		c := walChunk{
			pos:          i,
			encoding:     encoding,
			headerSize:   recyclableChunkHeaderSize,
			length:       int(binary.LittleEndian.Uint16(log[i+4 : i+6])),
			syncedOffset: 0,
			recordStart:  position == 0 || position == 1,
			recordEnd:    position == 0 || position == 3,
		}
		if encoding >= walSyncChunkFirstEncoding {
			c.headerSize = walSyncChunkHeaderSize
			c.syncedOffset = binary.LittleEndian.Uint64(log[i+11 : i+19])
		}
		chunks = append(chunks, c)
		i = c.end()
	}
	return chunks
}

// newestWAL returns the name and log number of the newest WAL in fs's root.
func newestWAL(t *testing.T, fs vfs.FS) (name string, logNum uint32) {
	t.Helper()
	ls, err := fs.List("")
	require.NoError(t, err)
	ls = slices.DeleteFunc(ls, func(s string) bool { return filepath.Ext(s) != ".log" })
	require.NotEmpty(t, ls)
	slices.Sort(ls)
	name = ls[len(ls)-1]
	_, err = fmt.Sscanf(name, "%06d.log", &logNum)
	require.NoError(t, err)
	return name, logNum
}

// readFile returns the contents of a file in fs.
func readFile(t *testing.T, fs vfs.FS, name string) []byte {
	t.Helper()
	f, err := fs.Open(name)
	require.NoError(t, err)
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	return b
}

// writeFile replaces the contents of a file in fs.
func writeFile(t *testing.T, fs vfs.FS, name string, b []byte) {
	t.Helper()
	f, err := fs.Create(name, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	_, err = f.Write(b)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
}

// openAtFormat opens the store on fs with the given format major version.
func openAtFormat(t *testing.T, fs vfs.FS, fmv pebble.FormatMajorVersion) *pebble.DB {
	t.Helper()
	opts := new(pebble.Options)
	opts.FS = fs
	opts.FormatMajorVersion = fmv
	opts.Logger = testutils.Logger{T: t}
	d, err := pebble.Open("", opts)
	require.NoError(t, err)
	return d
}

// requireNewestWALChunks writes a synced key to d and checks that every chunk
// of the newest WAL has the chunk format that the format major version
// implies.
func requireNewestWALChunks(t *testing.T, fs vfs.FS, d *pebble.DB, key string) {
	t.Helper()
	require.NoError(t, d.Set([]byte(key), []byte("v"), pebble.Sync))
	name, num := newestWAL(t, fs)
	chunks := parseWALChunks(t, readFile(t, fs, name), num)
	require.NotEmpty(t, chunks, "%s", name)
	wantSync := d.FormatMajorVersion() >= pebble.FormatWALSyncChunks
	for _, c := range chunks {
		require.Equal(t, wantSync, c.encoding >= walSyncChunkFirstEncoding,
			"%s at format %s: chunk at %d has encoding %d", name, d.FormatMajorVersion(), c.pos, c.encoding)
	}
}

// requireWALChunksLifecycle checks the WAL chunk format of an open store
// after Open, after a WAL rotation and after a restart that leaves the format
// unchanged. It closes d.
func requireWALChunksLifecycle(t *testing.T, fs vfs.FS, d *pebble.DB, want pebble.FormatMajorVersion) {
	t.Helper()
	require.Equal(t, want, d.FormatMajorVersion())
	requireNewestWALChunks(t, fs, d, "after-open")
	require.NoError(t, d.Flush())
	requireNewestWALChunks(t, fs, d, "after-rotation")
	require.NoError(t, d.Close())
	d = openAtFormat(t, fs, pebble.FormatDefault)
	require.Equal(t, want, d.FormatMajorVersion())
	requireNewestWALChunks(t, fs, d, "after-restart")
	require.NoError(t, d.Close())
}

// TestWALChunkFormatAfterOpen checks that the WAL that Open creates, and the
// WALs that follow it, use WAL sync chunks whenever the format major version
// supports them, including when Open or RatchetFormatMajorVersion ratchets the
// format.
func TestWALChunkFormatAfterOpen(t *testing.T) {
	t.Parallel()
	formats := []pebble.FormatMajorVersion{
		pebble.FormatMinSupported,
		pebble.FormatWALSyncChunks - 1,
		pebble.FormatWALSyncChunks,
		pebble.FormatWALSyncChunks + 1,
		pebble.FormatNewest,
	}
	for _, fmv := range formats {
		t.Run(fmt.Sprintf("new-store/%s", fmv), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			requireWALChunksLifecycle(t, fs, openAtFormat(t, fs, fmv), fmv)
		})
		if fmv == pebble.FormatMinSupported {
			continue
		}
		t.Run(fmt.Sprintf("upgrade-at-open/%s", fmv), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			d := openAtFormat(t, fs, pebble.FormatMinSupported)
			requireNewestWALChunks(t, fs, d, "before-upgrade")
			require.NoError(t, d.Close())
			requireWALChunksLifecycle(t, fs, openAtFormat(t, fs, fmv), fmv)
		})
		t.Run(fmt.Sprintf("upgrade-while-open/%s", fmv), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			d := openAtFormat(t, fs, pebble.FormatMinSupported)
			requireNewestWALChunks(t, fs, d, "before-upgrade")
			require.NoError(t, d.RatchetFormatMajorVersion(fmv))
			requireWALChunksLifecycle(t, fs, d, fmv)
		})
	}
}
