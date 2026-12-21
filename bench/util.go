// Copyright 2018 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package bench

import (
	"encoding/binary"

	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
)

func encodeUint32Ascending(b []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(b, v)
}

func encodeUint64Ascending(b []byte, v uint64) []byte {
	return binary.BigEndian.AppendUint64(b, v)
}

// mustConvert converts v to another integer type. It panics if the target type
// can't hold the value.
func mustConvert[To, From invariants.Integer](v From) To {
	r := To(v)
	if From(r) != v || (r < 0) != (v < 0) {
		panic(errors.AssertionFailedf("integer %d out of range for %T", v, r))
	}
	return r
}
