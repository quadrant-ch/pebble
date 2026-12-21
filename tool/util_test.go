// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package tool

import (
	"bytes"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/errprint"
)

// failingWriter fails every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("disk full")
}

// TestReportWriteError checks that a failed write to stdout is reported once.
func TestReportWriteError(t *testing.T) {
	var out, errOut bytes.Buffer
	stdout, stderr := errprint.New(&out), errprint.New(&errOut)
	stdout.Println("ok")
	require.True(t, reportWriteError(stdout, stderr))
	require.Empty(t, errOut.String())

	stdout = errprint.New(failingWriter{})
	tw := newTablePrinter(stdout, 2)
	tw.Printf("a\tb\n")
	tw.flush()
	require.False(t, reportWriteError(stdout, stderr))
	require.Equal(t, "error writing output: disk full\n", errOut.String())
}

// TestCommandWriteError checks that commands report a failed write to stdout.
func TestCommandWriteError(t *testing.T) {
	run := func(args ...string) (stderr string, _ error) {
		var buf bytes.Buffer
		root := &cobra.Command{Use: "test", SilenceErrors: true, SilenceUsage: true}
		root.AddCommand(New().Commands...)
		root.SetOut(failingWriter{})
		root.SetErr(&buf)
		root.SetArgs(args)
		err := root.Execute()
		return buf.String(), err
	}
	for _, args := range [][]string{
		{"db", "lsm", "../testdata/db-stage-4"},
		{"db", "properties", "../testdata/db-stage-4"},
	} {
		stderr, err := run(args...)
		require.NoError(t, err)
		require.Equal(t, "error writing output: disk full\n", stderr)
	}

	_, err := run("lsm", "../testdata/db-stage-4/MANIFEST-000006")
	require.ErrorContains(t, err, "disk full")
}
