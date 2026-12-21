// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package metamorphic

import (
	"bytes"
	"regexp"
	"strings"
	"testing"

	"github.com/cockroachdb/datadriven"
	"github.com/pmezard/go-difflib/difflib"
	"github.com/stretchr/testify/require"
)

// TestHistoryLogger tests the format of messages that are logged to a history.
func TestHistoryLogger(t *testing.T) {
	var buf bytes.Buffer
	h := newHistory(nil, &buf)
	h.Infof("hello\nworld\n")
	h.Fatalf("hello\n\nworld")

	re := regexp.MustCompile(`[0-9][0-9]:[0-9][0-9]:[0-9][0-9]\.[0-9][0-9][0-9]`)
	actual := re.ReplaceAllString(buf.String(), "00:00:00.000")

	expected := `// 00:00:00.000 INFO: hello
// 00:00:00.000 INFO: world
// 00:00:00.000 FATAL: hello
// 00:00:00.000 FATAL: 
// 00:00:00.000 FATAL: world
`
	if expected != actual {
		t.Fatalf("expected\n%s\nbut found\n%s", expected, actual)
	}
}

// TestHistoryFail tests that a history fails when an operation's result matches
// the failure regular expression.
func TestHistoryFail(t *testing.T) {
	var buf bytes.Buffer
	h := newHistory(regexp.MustCompile("foo"), &buf)
	h.Recordf(1, "bar")
	require.NoError(t, h.Error())
	h.Recordf(2, "foo bar")
	require.EqualError(t, h.Error(), `failure regexp "foo" matched output: foo bar #2`)
}

// TestReorderHistory runs data-driven tests of ordering the lines of a history
// by operation.
func TestReorderHistory(t *testing.T) {
	datadriven.RunTest(t, "testdata/reorder_history", func(t *testing.T, d *datadriven.TestData) string {
		switch d.Cmd {
		case "reorder":
			lines := difflib.SplitLines(string(d.Input))
			lines = reorderHistory(lines)
			return strings.Join(lines, "")
		default:
			return "unknown command: " + d.Cmd
		}
	})
}
