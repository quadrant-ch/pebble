// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package base

import (
	"fmt"

	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
)

// Level identifies an LSM level. The zero value indicates that the level is
// uninitialized or unknown.
type Level struct {
	// v contains the level in the lowest 7 bits. The highest bit is set iff the
	// value is valid.
	v uint8
}

const validBit = 1 << 7

// Get returns the level number. If the level is not known, ok is false.
func (l Level) Get() (level int, ok bool) {
	return int(l.v &^ validBit), l.Valid()
}

// Valid returns true if the level is known.
func (l Level) Valid() bool {
	return l.v&validBit != 0
}

// String implements [fmt.Stringer].
func (l Level) String() string {
	if level, ok := l.Get(); ok {
		return fmt.Sprintf("L%d", level)
	}
	return "n/a"
}

// MakeLevel returns a valid Level for the given level number.
func MakeLevel(l int) Level {
	if invariants.Enabled && (l < 0 || l >= validBit) {
		panic(errors.AssertionFailedf("invalid level: %d", errors.Safe(l)))
	}
	return Level{uint8(l) | validBit}
}
