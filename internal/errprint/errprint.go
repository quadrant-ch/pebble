// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

// Package errprint provides formatted printing that keeps the first write
// error, so that code which prints many times checks for an error once.
package errprint

import (
	"fmt"
	"io"
)

// Printer prints to an [io.Writer] and keeps the first write error. After an
// error, all of its methods do nothing except return or report that error.
//
// A Printer is not safe for concurrent use.
type Printer struct {
	w   io.Writer
	err error
}

var _ io.Writer = (*Printer)(nil)

// New returns a Printer that writes to w.
func New(w io.Writer) *Printer {
	return &Printer{w: w}
}

// Printf formats like [fmt.Fprintf].
func (p *Printer) Printf(format string, args ...any) {
	if p.err != nil {
		return
	}
	_, p.err = fmt.Fprintf(p.w, format, args...)
}

// Print formats like [fmt.Fprint].
func (p *Printer) Print(args ...any) {
	if p.err != nil {
		return
	}
	_, p.err = fmt.Fprint(p.w, args...)
}

// Println formats like [fmt.Fprintln].
func (p *Printer) Println(args ...any) {
	if p.err != nil {
		return
	}
	_, p.err = fmt.Fprintln(p.w, args...)
}

// Write implements [io.Writer]. It lets a Printer sit under another writer,
// such as a tabwriter, and keep the errors of that writer's output.
func (p *Printer) Write(b []byte) (int, error) {
	if p.err != nil {
		return 0, p.err
	}
	var n int
	n, p.err = p.w.Write(b)
	return n, p.err
}

// Err returns the first write error, or nil if every write succeeded.
func (p *Printer) Err() error {
	return p.err
}
