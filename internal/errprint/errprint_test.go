// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package errprint

import (
	"bytes"
	"testing"
	"text/tabwriter"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// limitedWriter accepts a number of writes and then fails each write with a
// new error.
type limitedWriter struct {
	bytes.Buffer

	remaining int
	failures  int
}

func (w *limitedWriter) Write(b []byte) (int, error) {
	if w.remaining == 0 {
		w.failures++
		return 0, errors.Newf("write failure %d", w.failures)
	}
	w.remaining--
	return w.Buffer.Write(b)
}

// TestPrinter checks that output matches the fmt functions.
func TestPrinter(t *testing.T) {
	var buf bytes.Buffer
	p := New(&buf)
	p.Printf("%d-%s\n", 1, "a")
	p.Print("b", 2, 3)
	p.Println()
	p.Println("c", 4)
	n, err := p.Write([]byte("raw"))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.NoError(t, p.Err())
	require.Equal(t, "1-a\nb2 3\nc 4\nraw", buf.String())
}

// TestPrinterKeepsFirstError checks that each method keeps the first error and
// that no method writes after it.
func TestPrinterKeepsFirstError(t *testing.T) {
	for name, write := range map[string]func(p *Printer){
		"Printf":  func(p *Printer) { p.Printf("%s", "x") },
		"Print":   func(p *Printer) { p.Print("x") },
		"Println": func(p *Printer) { p.Println("x") },
		"Write": func(p *Printer) {
			_, err := p.Write([]byte("x"))
			require.EqualError(t, err, "write failure 1")
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := &limitedWriter{remaining: 1}
			p := New(w)
			p.Print("ok")
			require.NoError(t, p.Err())
			write(p)
			require.EqualError(t, p.Err(), "write failure 1")

			// Later calls do not reach the writer and keep the first error.
			p.Printf("%s", "y")
			p.Print("y")
			p.Println("y")
			n, err := p.Write([]byte("y"))
			require.Zero(t, n)
			require.EqualError(t, err, "write failure 1")
			require.EqualError(t, p.Err(), "write failure 1")
			require.Equal(t, 1, w.failures)
			require.Equal(t, "ok", w.String())
		})
	}
}

// TestPrinterUnderTabwriter checks that a Printer keeps an error that a
// tabwriter meets when it flushes.
func TestPrinterUnderTabwriter(t *testing.T) {
	p := New(&limitedWriter{})
	tw := tabwriter.NewWriter(p, 2, 1, 2, ' ', 0)
	cells := New(tw)
	cells.Printf("a\tb\n")
	require.Error(t, tw.Flush())
	require.EqualError(t, p.Err(), "write failure 1")
}
