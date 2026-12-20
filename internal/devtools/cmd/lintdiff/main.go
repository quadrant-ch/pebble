// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

// Command lintdiff reports lint findings that a change introduces.
//
// Usage:
//
//	lintdiff -format sarif|audit -tool NAME -base REPORT -base-root DIR -head REPORT -head-root DIR
//
// It prints each new finding and exits with status 1 if there is any, or with
// status 2 if it cannot compare the reports. See package lintdiff for how
// findings are matched.
package main

import (
	"log"
	"os"

	"github.com/quadrant-ch/pebble/v2/internal/devtools/lintdiff"
)

// Exit statuses.
const (
	exitNewFindings = 1
	exitError       = 2
)

func main() {
	added, err := lintdiff.Run(os.Args[1:], os.Stdout)
	if err != nil {
		log.New(os.Stderr, "lintdiff: ", 0).Print(err)
		os.Exit(exitError)
	}
	if added > 0 {
		os.Exit(exitNewFindings)
	}
}
