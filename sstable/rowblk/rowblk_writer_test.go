// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package rowblk

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/sstable/block"
)

// TestBlockWriterClear tests that resetting a writer clears its contents and
// retains its buffer.
func TestBlockWriterClear(t *testing.T) {
	w := Writer{RestartInterval: 16}
	require.NoError(t, w.Add(ikey("apple"), nil))
	require.NoError(t, w.Add(ikey("apricot"), nil))
	require.NoError(t, w.Add(ikey("banana"), nil))

	w.Reset()

	// Once a block is cleared, we expect its fields to be cleared, but we expect
	// it to keep its allocated byte slices.
	require.Equal(t, 0, w.RestartInterval)
	require.Equal(t, 0, w.nEntries)
	require.Equal(t, 0, w.nextRestart)
	require.Empty(t, w.buf)
	require.Empty(t, w.restarts)
	require.Empty(t, w.curKey)
	require.Empty(t, w.prevKey)
	require.Empty(t, w.curValue)
	require.Equal(t, [4]byte{}, w.tmp)

	// Make sure that we didn't lose the allocated byte slices.
	require.Positive(t, cap(w.buf))
	require.Positive(t, cap(w.restarts))
	require.Positive(t, cap(w.curKey))
	require.Positive(t, cap(w.prevKey))
	require.Positive(t, cap(w.curValue))
}

// TestBlockWriter tests the encoding of a small block.
func TestBlockWriter(t *testing.T) {
	w := &Writer{RestartInterval: 16}
	require.NoError(t, w.AddRawString("apple", nil))
	require.NoError(t, w.AddRawString("apricot", nil))
	require.NoError(t, w.AddRawString("banana", nil))
	block := w.Finish()

	expected := []byte(
		"\x00\x05\x00apple" +
			"\x02\x05\x00ricot" +
			"\x00\x06\x00banana" +
			"\x00\x00\x00\x00\x01\x00\x00\x00")
	if !bytes.Equal(expected, block) {
		t.Fatalf("expected\n%q\nfound\n%q", expected, block)
	}
}

// TestBlockWriterWithPrefix tests the encoding of a block with optional value
// prefixes.
func TestBlockWriterWithPrefix(t *testing.T) {
	w := &Writer{RestartInterval: 2}
	curKey := func() string {
		return string(base.DecodeInternalKey(w.curKey).UserKey)
	}
	addAdapter := func(
		key base.InternalKey,
		value []byte,
		addValuePrefix bool,
		valuePrefix block.ValuePrefix,
		setHasSameKeyPrefix bool) {
		err := w.AddWithOptionalValuePrefix(
			key, false, value, len(key.UserKey), addValuePrefix, valuePrefix, setHasSameKeyPrefix)
		require.NoError(t, err)
	}
	addAdapter(
		ikey("apple"), []byte("red"), false, 0, true)
	require.Equal(t, "apple", curKey())
	require.Equal(t, "red", string(w.CurValue()))
	addAdapter(
		ikey("apricot"), []byte("orange"), true, '\xff', false)
	require.Equal(t, "apricot", curKey())
	require.Equal(t, "orange", string(w.CurValue()))
	// Even though this call has setHasSameKeyPrefix=true, the previous call,
	// which was after the last restart set it to false. So the restart encoded
	// with banana has this cumulative bit set to false.
	addAdapter(
		ikey("banana"), []byte("yellow"), true, '\x00', true)
	require.Equal(t, "banana", curKey())
	require.Equal(t, "yellow", string(w.CurValue()))
	addAdapter(
		ikey("cherry"), []byte("red"), false, 0, true)
	require.Equal(t, "cherry", curKey())
	require.Equal(t, "red", string(w.CurValue()))
	// All intervening calls has setHasSameKeyPrefix=true, so the cumulative bit
	// will be set to true in this restart.
	addAdapter(
		ikey("mango"), []byte("juicy"), false, 0, true)
	require.Equal(t, "mango", curKey())
	require.Equal(t, "juicy", string(w.CurValue()))

	blk := w.Finish()

	expected := []byte(
		"\x00\x0d\x03apple\x00\x00\x00\x00\x00\x00\x00\x00red" +
			"\x02\x0d\x07ricot\x00\x00\x00\x00\x00\x00\x00\x00\xfforange" +
			"\x00\x0e\x07banana\x00\x00\x00\x00\x00\x00\x00\x00\x00yellow" +
			"\x00\x0e\x03cherry\x00\x00\x00\x00\x00\x00\x00\x00red" +
			"\x00\x0d\x05mango\x00\x00\x00\x00\x00\x00\x00\x00juicy" +
			// Restarts are:
			// 00000000 (restart at apple), 2a000000 (restart at banana), 56000080 (restart at mango)
			// 03000000 (number of restart, i.e., 3). The restart at mango has 1 in the most significant
			// bit of the uint32, so the last byte in the little endian encoding is \x80.
			"\x00\x00\x00\x00\x2a\x00\x00\x00\x56\x00\x00\x80\x03\x00\x00\x00")
	if !bytes.Equal(expected, blk) {
		t.Fatalf("expected\n%x\nfound\n%x", expected, blk)
	}
}
