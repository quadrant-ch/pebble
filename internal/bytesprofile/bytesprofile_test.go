// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package bytesprofile

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBytesProfile tests recording samples in a profile and formatting it.
func TestBytesProfile(t *testing.T) {
	p := NewProfile()
	for i := range 100 {
		p.Record(int64(i))
	}
	for i := range 10 {
		p.Record(11 * int64(i))
	}
	s := p.String()
	require.Contains(t, s, "0: Count: 100 (100), Bytes: 4950 (4.8KB)")
	require.Contains(t, s, "1: Count: 10 (10), Bytes: 495 (495B)")

	stacks := p.Collect()
	require.Len(t, stacks, 2)
	require.Equal(t, int64(4950), stacks[0].Bytes)
	require.Equal(t, int64(100), stacks[0].Count)
	require.Equal(t, int64(495), stacks[1].Bytes)
	require.Equal(t, int64(10), stacks[1].Count)
	t.Log(s)
}
