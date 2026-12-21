// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package base

import (
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/redact"

	"github.com/quadrant-ch/pebble/v2/internal/invariants"
)

// Placement identifies where a file/object is stored.
//
// The zero value is invalid (this is intentional to disambiguate accidentally
// uninitialized fields).
type Placement uint8

const (
	// Local indicates that the file is stored on the local filesystem.
	Local Placement = 1 + iota
	// Shared indicates that the object is stored on shared storage.
	Shared
	// External indicates that the object is stored on external storage and is
	// not managed by Pebble.
	External
)

// String implements [fmt.Stringer].
func (p Placement) String() string {
	switch p {
	case Local:
		return "local"
	case Shared:
		return "shared"
	case External:
		return "external"
	default:
		if invariants.Enabled {
			panic(errors.AssertionFailedf("invalid placement type %d", p))
		}
		return "invalid"
	}
}

// SafeFormat implements redact.SafeFormatter.
func (p Placement) SafeFormat(w redact.SafePrinter, _ rune) {
	w.Print(redact.SafeString(p.String()))
}
