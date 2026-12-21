package binfmt

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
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
	offsetFormatWidth := len(fmt.Sprintf("%x", max(1, len(data)-1)))
	offsetFormatStr := "%0" + strconv.Itoa(offsetFormatWidth) + "x"
	for i := 0; i < len(data); i += width {
		if includeOffsets {
			_, _ = fmt.Fprintf(w, offsetFormatStr+": ", i)
		}
		for j := range width {
			if j%4 == 0 {
				_, _ = fmt.Fprint(w, " ")
			}
			if i+j >= len(data) {
				_, _ = fmt.Fprintf(w, "  ")
			} else {
				_, _ = fmt.Fprintf(w, "%02x", data[i+j])
			}
		}

		_, _ = fmt.Fprint(w, " | ")
		for j := range width {
			if i+j >= len(data) {
				break
			}
			if j%4 == 0 {
				_, _ = fmt.Fprint(w, " ")
			}
			if data[i+j] < 32 || data[i+j] > 126 {
				_, _ = fmt.Fprint(w, ".")
			} else {
				_, _ = fmt.Fprintf(w, "%c", data[i+j])
			}
		}
		_, _ = fmt.Fprintln(w)
	}
}
