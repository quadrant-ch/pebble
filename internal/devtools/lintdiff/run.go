// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package lintdiff

import (
	"flag"
	"fmt"
	"io"

	"github.com/cockroachdb/errors"
)

// errUsage reports invalid command-line arguments.
var errUsage = errors.New("usage error")

// options holds the parsed command-line arguments.
type options struct {
	format   string
	tool     string
	base     string
	baseRoot string
	head     string
	headRoot string
}

// parseOptions parses and validates the command-line arguments.
func parseOptions(args []string, output io.Writer) (options, error) {
	flags := flag.NewFlagSet("lintdiff", flag.ContinueOnError)
	flags.SetOutput(output)
	var opts options
	flags.StringVar(&opts.format, "format", "sarif", "report format: sarif or audit")
	flags.StringVar(&opts.tool, "tool", "lint", "name of the report, used in output")
	flags.StringVar(&opts.base, "base", "", "report for the base revision")
	flags.StringVar(&opts.baseRoot, "base-root", ".", "source root of the base revision")
	flags.StringVar(&opts.head, "head", "", "report for the head revision")
	flags.StringVar(&opts.headRoot, "head-root", ".", "source root of the head revision")
	if err := flags.Parse(args); err != nil {
		return opts, errors.Wrapf(errUsage, "%v", err)
	}
	if opts.base == "" || opts.head == "" {
		return opts, errors.Wrap(errUsage, "-base and -head are required")
	}
	if opts.format != "sarif" && opts.format != "audit" {
		return opts, errors.Wrapf(errUsage, "unknown format %q", opts.format)
	}
	return opts, nil
}

// Run compares the reports named by the command-line arguments in args and
// writes a summary and each new finding to out. It returns the number of new
// findings.
func Run(args []string, out io.Writer) (int, error) {
	opts, err := parseOptions(args, out)
	if err != nil {
		return 0, err
	}
	read := ReadSARIF
	if opts.format == "audit" {
		read = ReadAudit
	}
	base, err := read(opts.base, opts.tool, opts.baseRoot)
	if err != nil {
		return 0, errors.Wrap(err, "base report")
	}
	head, err := read(opts.head, opts.tool, opts.headRoot)
	if err != nil {
		return 0, errors.Wrap(err, "head report")
	}

	added := New(base, head)
	if _, err := fmt.Fprintf(out, "%s: %d base, %d head, %d new\n",
		opts.tool, len(base), len(head), len(added)); err != nil {
		return 0, errors.Wrap(err, "writing output")
	}
	for i := range added {
		if _, err := fmt.Fprintln(out, added[i].String()); err != nil {
			return 0, errors.Wrap(err, "writing output")
		}
	}
	return len(added), nil
}
