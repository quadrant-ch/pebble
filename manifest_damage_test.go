// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/record"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// TestManifestDamage checks that Open reports damage at each byte of a
// MANIFEST in front of its last record in place of dropping tables.
func TestManifestDamage(t *testing.T) {
	t.Parallel()
	for fmv := pebble.FormatMinSupported; fmv <= pebble.FormatNewest; fmv++ {
		t.Run(fmv.String(), func(t *testing.T) {
			t.Parallel()
			fs := vfs.NewMem()
			d := openAtFormat(t, fs, fmv)
			for i := range matrixRecords {
				require.NoError(t, d.Set(matrixKey(i), matrixValue(i), pebble.Sync))
				require.NoError(t, d.Flush())
			}
			require.NoError(t, d.Close())
			desc, err := pebble.Peek("", fs)
			require.NoError(t, err)
			manifest := readFile(t, fs, desc.ManifestFilename)
			last := int64(0)
			for rr := record.NewReader(bytes.NewReader(manifest), 0); ; {
				start := rr.Offset()
				r, err := rr.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, r)
				require.NoError(t, err)
				last = start
			}
			require.Positive(t, last)
			for at := range int(last) {
				damaged := bytes.Clone(manifest)
				damaged[at] ^= 1
				writeFile(t, fs, desc.ManifestFilename, damaged)
				opts := new(pebble.Options)
				opts.FS = fs
				opts.ReadOnly = true
				d, err := pebble.Open("", opts)
				if err == nil {
					require.NoError(t, d.Close())
				}
				require.True(t, errors.Is(err, pebble.ErrCorruption), fmt.Sprintf("byte %d of %d: %%+v", at, last), err)
			}
		})
	}
}
