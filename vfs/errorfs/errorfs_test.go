// Copyright 2023 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package errorfs

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cockroachdb/crlib/crstrings"
	"github.com/cockroachdb/datadriven"
	"github.com/stretchr/testify/require"
)

// TestOpKindGroups tests that every operation kind is either a read or a write.
func TestOpKindGroups(t *testing.T) {
	require.Zero(t, ReadOps&WriteOps, "some op is both read and write")
	require.Equal(t, OpKinds(1)<<numOpKinds-1, ReadOps|WriteOps, "some op is neither read nor write")
}

// TestErrorFS runs data-driven tests of parsing and evaluating error injectors.
func TestErrorFS(t *testing.T) {
	var sb strings.Builder
	datadriven.RunTest(t, "testdata/errorfs", func(_ *testing.T, td *datadriven.TestData) string {
		sb.Reset()
		switch td.Cmd {
		case "parse-dsl":
			for l := range crstrings.LinesSeq(td.Input) {
				inj, err := ParseDSL(l)
				if err != nil {
					fmt.Fprintf(&sb, "parsing err: %s\n", err)
				} else {
					fmt.Fprintf(&sb, "%s\n", inj.String())
				}
			}
			return sb.String()
		default:
			return fmt.Sprintf("unrecognized command %q", td.Cmd)
		}
	})
}
