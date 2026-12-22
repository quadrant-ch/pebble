// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

// Package lintdiff finds lint findings that a change introduces.
//
// It matches findings by tool, rule, file, message and source line instead of
// by line number, so code that moves without changing does not produce new
// findings. A finding counts as new when the head revision has more matching
// findings than the base revision, even if the total number of findings falls.
package lintdiff

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
)

// Finding is one diagnostic with the source line it refers to.
type Finding struct {
	// Tool names the report the finding came from, such as a lint profile.
	Tool string
	// Rule is the linter or audit rule that reported the finding.
	Rule string
	// File is the slash-separated path relative to the repository root.
	File string
	// Line is the 1-based line number. It is not part of the match.
	Line int
	// Column is the 1-based column number. It is not part of the match.
	Column int
	// Message is the diagnostic text.
	Message string
	// Context is the normalized source line at the finding's position.
	Context string
}

// String formats the finding like a compiler diagnostic.
func (f *Finding) String() string {
	return fmt.Sprintf("%s:%d:%d: %s: %s (%s)", f.File, f.Line, f.Column, f.Rule, f.Message, f.Tool)
}

// digits matches runs of decimal digits in messages. Counts in messages such as
// complexity scores change as code improves, which does not make a finding new.
var digits = regexp.MustCompile(`\d+`)

// key returns the value that identifies matching findings.
func (f *Finding) key() string {
	return strings.Join([]string{
		f.Tool, f.Rule, f.File, digits.ReplaceAllString(f.Message, "N"), f.Context,
	}, "\x00")
}

// New returns the findings in head that have no remaining match in base. When
// a key occurs more often in head than in base, the surplus findings with that
// key, by position, are new. The result is sorted by file and position.
func New(base, head []Finding) []Finding {
	remaining := make(map[string]int, len(base))
	for i := range base {
		remaining[base[i].key()]++
	}

	sorted := make([]*Finding, len(head))
	for i := range head {
		sorted[i] = &head[i]
	}
	slices.SortStableFunc(sorted, compare)

	var added []Finding
	for _, f := range sorted {
		k := f.key()
		if remaining[k] > 0 {
			remaining[k]--
			continue
		}
		added = append(added, *f)
	}
	return added
}

// compare orders findings by file, line, column, rule and message.
func compare(left, right *Finding) int {
	return cmp.Or(
		strings.Compare(left.File, right.File),
		cmp.Compare(left.Line, right.Line),
		cmp.Compare(left.Column, right.Column),
		strings.Compare(left.Rule, right.Rule),
		strings.Compare(left.Message, right.Message),
	)
}

// sarifLog is the subset of a SARIF 2.1.0 log that golangci-lint writes.
type sarifLog struct {
	Runs []sarifRun `json:"runs"`
}

// sarifRun holds the results of one tool run.
type sarifRun struct {
	Results []sarifResult `json:"results"`
}

// sarifResult is one reported diagnostic.
type sarifResult struct {
	RuleID    string          `json:"ruleId"`
	Message   sarifMessage    `json:"message"`
	Locations []sarifLocation `json:"locations"`
}

// sarifMessage holds the diagnostic text.
type sarifMessage struct {
	Text string `json:"text"`
}

// sarifLocation wraps the physical location of a result.
type sarifLocation struct {
	PhysicalLocation sarifPhysicalLocation `json:"physicalLocation"`
}

// sarifPhysicalLocation names a file and a region within it.
type sarifPhysicalLocation struct {
	ArtifactLocation sarifArtifactLocation `json:"artifactLocation"`
	Region           sarifRegion           `json:"region"`
}

// sarifArtifactLocation names a file.
type sarifArtifactLocation struct {
	URI string `json:"uri"`
}

// sarifRegion is the start of a result within a file.
type sarifRegion struct {
	StartLine   int `json:"startLine"`
	StartColumn int `json:"startColumn"`
}

// ReadSARIF reads a golangci-lint SARIF report. File paths in the report are
// relative to root, which supplies the source context for each finding.
func ReadSARIF(path, tool, root string) ([]Finding, error) {
	var log sarifLog
	if err := readJSON(path, &log); err != nil {
		return nil, err
	}
	lines := newSourceCache(root)
	var findings []Finding
	for _, run := range log.Runs {
		for _, result := range run.Results {
			f := Finding{
				Tool:    tool,
				Rule:    result.RuleID,
				File:    "",
				Line:    0,
				Column:  0,
				Message: result.Message.Text,
				Context: "",
			}
			if len(result.Locations) > 0 {
				loc := result.Locations[0].PhysicalLocation
				f.File = filepath.ToSlash(loc.ArtifactLocation.URI)
				f.Line = loc.Region.StartLine
				f.Column = loc.Region.StartColumn
			}
			context, err := lines.line(f.File, f.Line)
			if err != nil {
				return nil, err
			}
			f.Context = context
			findings = append(findings, f)
		}
	}
	return findings, nil
}

// auditReport is the JSON report of the complexity audit command.
type auditReport struct {
	Findings []auditFinding `json:"findings"`
}

// auditFinding is one audit result.
type auditFinding struct {
	Rule    string `json:"rule"`
	Message string `json:"message"`
	File    string `json:"file"`
	Line    int    `json:"line"`
	Symbol  string `json:"symbol"`
}

// ReadAudit reads a complexity audit JSON report. File paths in the report are
// relative to root, which supplies the source context for each finding.
func ReadAudit(path, tool, root string) ([]Finding, error) {
	var report auditReport
	if err := readJSON(path, &report); err != nil {
		return nil, err
	}
	lines := newSourceCache(root)
	findings := make([]Finding, 0, len(report.Findings))
	for _, af := range report.Findings {
		file := filepath.ToSlash(af.File)
		context, err := lines.line(file, af.Line)
		if err != nil {
			return nil, err
		}
		message := af.Message
		if af.Symbol != "" {
			message += " [" + af.Symbol + "]"
		}
		findings = append(findings, Finding{
			Tool:    tool,
			Rule:    af.Rule,
			File:    file,
			Line:    af.Line,
			Column:  0,
			Message: message,
			Context: context,
		})
	}
	return findings, nil
}

// readJSON decodes the JSON file at path into v.
func readJSON(path string, v any) error {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return errors.Wrap(err, "reading report")
	}
	if err := json.Unmarshal(data, v); err != nil {
		return errors.Wrapf(err, "decoding report %s", path)
	}
	return nil
}

// sourceCache reads and caches source files below a root directory.
type sourceCache struct {
	root  string
	files map[string][]string
}

// newSourceCache returns an empty cache for files below root.
func newSourceCache(root string) *sourceCache {
	return &sourceCache{root: root, files: make(map[string][]string)}
}

// line returns the normalized text of a 1-based line in file. A finding without
// a file or line, or on a line past the end of the file, has empty context.
func (c *sourceCache) line(file string, n int) (string, error) {
	if file == "" || n < 1 {
		return "", nil
	}
	lines, ok := c.files[file]
	if !ok {
		var err error
		lines, err = readLines(c.root, filepath.FromSlash(file))
		if err != nil {
			return "", err
		}
		c.files[file] = lines
	}
	if n > len(lines) {
		return "", nil
	}
	return strings.Join(strings.Fields(lines[n-1]), " "), nil
}

// readLines returns the lines of the file at path below root. A missing file
// has no lines, which happens for findings in files that the build generates.
func readLines(root, path string) ([]string, error) {
	data, err := readBelow(root, path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "reading source")
	}
	return strings.Split(string(data), "\n"), nil
}

// readBelow reads path without leaving the root directory.
func readBelow(root, path string) ([]byte, error) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, errors.Wrap(err, "opening source root")
	}
	data, readErr := dir.ReadFile(path)
	if err := dir.Close(); err != nil {
		return nil, errors.Wrap(err, "closing source root")
	}
	if readErr != nil {
		return nil, errors.Wrapf(readErr, "reading %s", path)
	}
	return data, nil
}
