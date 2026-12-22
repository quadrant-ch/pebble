// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package lintdiff_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/quadrant-ch/pebble/v2/internal/devtools/lintdiff"
)

// finding returns a finding for rule at line with the given message and source.
func finding(rule string, line int, message, context string) lintdiff.Finding {
	return lintdiff.Finding{
		Tool:    "lint",
		Rule:    rule,
		File:    "a.go",
		Line:    line,
		Column:  1,
		Message: message,
		Context: context,
	}
}

// TestNew checks how base and head findings are matched.
func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		base []lintdiff.Finding
		head []lintdiff.Finding
		want []int
	}{
		{
			name: "moved line is not new",
			base: []lintdiff.Finding{finding("errcheck", 10, "unchecked", "f()")},
			head: []lintdiff.Finding{finding("errcheck", 42, "unchecked", "f()")},
			want: nil,
		},
		{
			name: "new finding is reported when the total falls",
			base: []lintdiff.Finding{
				finding("errcheck", 1, "unchecked", "f()"),
				finding("errcheck", 2, "unchecked", "g()"),
			},
			head: []lintdiff.Finding{finding("errcheck", 3, "unchecked", "h()")},
			want: []int{3},
		},
		{
			name: "surplus duplicates are new",
			base: []lintdiff.Finding{finding("errcheck", 1, "unchecked", "f()")},
			head: []lintdiff.Finding{
				finding("errcheck", 1, "unchecked", "f()"),
				finding("errcheck", 5, "unchecked", "f()"),
			},
			want: []int{5},
		},
		{
			name: "changed counts in the message are not new",
			base: []lintdiff.Finding{finding("cyclop", 1, "complexity 31 of func", "func f() {")},
			head: []lintdiff.Finding{finding("cyclop", 1, "complexity 30 of func", "func f() {")},
			want: nil,
		},
		{
			name: "same rule on a changed line is new",
			base: []lintdiff.Finding{finding("errcheck", 1, "unchecked", "f()")},
			head: []lintdiff.Finding{finding("errcheck", 1, "unchecked", "f(x)")},
			want: []int{1},
		},
		{
			name: "different rule on the same line is new",
			base: []lintdiff.Finding{finding("errcheck", 1, "unchecked", "f()")},
			head: []lintdiff.Finding{
				finding("errcheck", 1, "unchecked", "f()"),
				finding("gosec", 1, "unchecked", "f()"),
			},
			want: []int{1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := lintdiff.New(tt.base, tt.head)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d new findings %v, want lines %v", len(got), got, tt.want)
			}
			for i, f := range got {
				if f.Line != tt.want[i] {
					t.Errorf("finding %d at line %d, want line %d", i, f.Line, tt.want[i])
				}
			}
		})
	}
}

// writeFile writes contents to name below dir.
func writeFile(t *testing.T, dir, name, contents string) string {
	t.Helper()

	path := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestReadSARIF checks that findings carry their normalized source line.
func TestReadSARIF(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, dir, "pkg/a.go", "package pkg\n\n\tf(  x )\n")
	report := writeFile(t, dir, "report.sarif", `{"runs":[{"results":[{
		"ruleId":"errcheck","message":{"text":"unchecked"},
		"locations":[{"physicalLocation":{
			"artifactLocation":{"uri":"pkg/a.go"},
			"region":{"startLine":3,"startColumn":2}}}]}]}]}`)

	got, err := lintdiff.ReadSARIF(report, "lint", dir)
	if err != nil {
		t.Fatal(err)
	}
	want := lintdiff.Finding{
		Tool:    "lint",
		Rule:    "errcheck",
		File:    "pkg/a.go",
		Line:    3,
		Column:  2,
		Message: "unchecked",
		Context: "f( x )",
	}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// TestReadAudit checks that audit findings include their symbol.
func TestReadAudit(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, dir, "a.go", "package a\n\tpanic(1)\n")
	report := writeFile(t, dir, "audit.json", `{"findings":[{
		"rule":"PROD_PANIC","severity":"error","message":"panics",
		"file":"a.go","line":2,"symbol":"f"}]}`)

	got, err := lintdiff.ReadAudit(report, "audit", dir)
	if err != nil {
		t.Fatal(err)
	}
	want := lintdiff.Finding{
		Tool:    "audit",
		Rule:    "PROD_PANIC",
		File:    "a.go",
		Line:    2,
		Column:  0,
		Message: "panics [f]",
		Context: "panic(1)",
	}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// TestReadMissingSource checks that findings in absent files have no context.
func TestReadMissingSource(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	report := writeFile(t, dir, "audit.json",
		`{"findings":[{"rule":"R","message":"m","file":"gone.go","line":7}]}`)

	got, err := lintdiff.ReadAudit(report, "audit", dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Context != "" {
		t.Fatalf("got %+v, want one finding without context", got)
	}
}

// TestRun checks the summary and exit count of a comparison.
func TestRun(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, dir, "a.go", "package a\n\tf()\n\tg()\n")
	base := writeFile(t, dir, "base.json",
		`{"findings":[{"rule":"R","message":"m","file":"a.go","line":2}]}`)
	head := writeFile(t, dir, "head.json",
		`{"findings":[{"rule":"R","message":"m","file":"a.go","line":3}]}`)

	var out strings.Builder
	added, err := lintdiff.Run([]string{
		"-format", "audit", "-tool", "audit",
		"-base", base, "-base-root", dir, "-head", head, "-head-root", dir,
	}, &out)
	if err != nil {
		t.Fatal(err)
	}
	want := "audit: 1 base, 1 head, 1 new\na.go:3:0: R: m (audit)\n"
	if added != 1 || out.String() != want {
		t.Fatalf("got %d new findings and output %q, want 1 and %q", added, out.String(), want)
	}

	if _, err := lintdiff.Run([]string{"-format", "xml", "-base", base, "-head", head}, &out); err == nil {
		t.Fatal("expected an error for an unknown format")
	}
}
