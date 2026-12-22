package binfmt

import (
	"bytes"
	"fmt"
	"io"
	"strconv"

	"github.com/quadrant-ch/pebble/v2/internal/errprint"
)

// HexDump returns a string representation of the data in a hex dump format.
// The width is the number of bytes per line.
func HexDump(data []byte, width int, includeOffsets bool) string {
	var buf bytes.Buffer
	FHexDump(&buf, data, width, includeOffsets)
	return buf.String()
}

// FHexDump writes a hex dump of the data to w.
func FHexDump(w io.Writer, data []byte, width int, includeOffsets bool) {
	p := errprint.New(w)
	offsetFormatWidth := len(fmt.Sprintf("%x", max(1, len(data)-1)))
	offsetFormatStr := "%0" + strconv.Itoa(offsetFormatWidth) + "x"
	for i := 0; i < len(data); i += width {
		if includeOffsets {
			p.Printf(offsetFormatStr+": ", i)
		}
		for j := range width {
			if j%4 == 0 {
				p.Print(" ")
			}
			if i+j >= len(data) {
				p.Printf("  ")
			} else {
				p.Printf("%02x", data[i+j])
			}
		}

		p.Print(" | ")
		for j := range width {
			if i+j >= len(data) {
				break
			}
			if j%4 == 0 {
				p.Print(" ")
			}
			if data[i+j] < 32 || data[i+j] > 126 {
				p.Print(".")
			} else {
				p.Printf("%c", data[i+j])
			}
		}
		p.Println()
	}
	_ = p.Err() // FHexDump has no way to return an error.
}
