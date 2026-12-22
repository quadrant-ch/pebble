// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package metamorphic

import (
	"testing"

	"github.com/cockroachdb/datadriven"
)

// TestDiagram runs data-driven tests of generating diagrams from operations.
func TestDiagram(t *testing.T) {
	datadriven.RunTest(t, "testdata/diagram", func(_ *testing.T, d *datadriven.TestData) string {
		switch d.Cmd {
		case "diagram":
			res, err := TryToGenerateDiagram(TestkeysKeyFormat, []byte(d.Input))
			if err != nil {
				return err.Error()
			}
			return res

		default:
			return "unknown command: " + d.Cmd
		}
	})
}
