// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package metamorphic

import (
	"testing"

	"github.com/quadrant-ch/pebble/v2/internal/testutils"

	"github.com/cockroachdb/datadriven"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/randvar"
)

// TestParser runs data-driven tests of parsing operations.
func TestParser(t *testing.T) {
	kf := TestkeysKeyFormat
	datadriven.RunTest(t, "testdata/parser", func(t *testing.T, d *datadriven.TestData) string {
		switch d.Cmd {
		case "parse":
			ops, err := parse([]byte(d.Input), parserOpts{
				parseFormattedUserKey:       kf.ParseFormattedKey,
				parseFormattedUserKeySuffix: kf.ParseFormattedKeySuffix,
			})
			if err != nil {
				return err.Error()
			}
			return formatOps(kf, ops)
		default:
			return "unknown command: " + d.Cmd
		}
	})
}

// TestParserRandom tests that randomly generated operations can be formatted
// and parsed.
func TestParserRandom(t *testing.T) {
	cfgs := []string{"default", "multiInstance"}
	for i := range cfgs {
		t.Run("config="+cfgs[i], func(t *testing.T) {
			cfg := DefaultOpConfig()
			if cfgs[i] == "multiInstance" {
				cfg = multiInstanceConfig()
				cfg.numInstances = 2
			}
			km := newKeyManager(cfg.numInstances, TestkeysKeyFormat)
			g := newGenerator(randvar.NewRand(), cfg, km)
			ops := g.generate(10000)
			src := formatOps(km.kf, ops)

			parsedOps, err := parse([]byte(src), parserOpts{})
			if err != nil {
				t.Fatalf("%s\n%s", err, src)
			}
			require.Equal(t, ops, parsedOps)
		})
	}
}

// TestParserNilBounds tests that nil iterator bounds are preserved when
// formatting and parsing.
func TestParserNilBounds(t *testing.T) {
	kf := TestkeysKeyFormat
	formatted := formatOps(kf, []op{
		&newIterOp{
			readerID: makeObjID(dbTag, 1),
			iterID:   makeObjID(iterTag, 1),
			iterOpts: iterOpts{},
		},
	})
	parsedOps, err := parse([]byte(formatted), parserOpts{
		parseFormattedUserKey:       kf.ParseFormattedKey,
		parseFormattedUserKeySuffix: kf.ParseFormattedKeySuffix,
	})
	require.NoError(t, err)
	require.Len(t, parsedOps, 1)
	v := testutils.CheckedCast[*newIterOp](t, parsedOps[0])
	require.Nil(t, v.lower)
	require.Nil(t, v.upper)
}
