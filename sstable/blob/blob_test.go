// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package blob

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/cockroachdb/crlib/crhumanize"
	"github.com/cockroachdb/crlib/crstrings"
	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/sstable/block"
)

// TestBlobWriter runs data-driven tests of writing blob files.
func TestBlobWriter(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var buf bytes.Buffer
	var obj *objstorage.MemObj
	datadriven.RunTest(t, "testdata/writer", func(t *testing.T, td *datadriven.TestData) string {
		buf.Reset()
		switch td.Cmd {
		case "build":
			opts := scanFileWriterOptions(t, td)
			obj = &objstorage.MemObj{}
			w := NewFileWriter(000001, obj, opts)
			for l := range crstrings.LinesSeq(td.Input) {
				h := w.AddValue([]byte(l), false /* isLikelyMVCCGarbage */)
				fmt.Fprintf(&buf, "%-25s: %q\n", h, l)
			}
			stats, err := w.Close()
			if err != nil {
				t.Fatal(err)
			}
			printFileWriterStats(&buf, stats, opts.CompressionCounters)
			return buf.String()
		case "build-sparse":
			opts := scanFileWriterOptions(t, td)
			opts.FlushGovernor = block.MakeFlushGovernor(math.MaxInt, 100, 0, nil)
			obj = &objstorage.MemObj{}
			w := NewFileWriter(000001, obj, opts)
			vBlockID := 0
			for l := range crstrings.LinesSeq(td.Input) {
				switch l {
				case "---flush---":
					w.flush()
				case "---add-vblock---":
					w.beginNewVirtualBlock(BlockID(vBlockID))
					vBlockID++
				default:
					h := w.AddValue([]byte(l), false /* isLikelyMVCCGarbage */)
					fmt.Fprintf(&buf, "%-25s: %q\n", h, l)
				}
			}
			stats, err := w.Close()
			require.NoError(t, err)
			printFileWriterStats(&buf, stats, opts.CompressionCounters)
			return buf.String()
		case "open":
			r, err := NewFileReader(context.Background(), obj, FileReaderOptions{})
			require.NoError(t, err)
			defer func() { _ = r.Close() }()
			fmt.Fprintf(&buf, "FileFormat: %s\n", r.footer.format)
			fmt.Fprintf(&buf, "ChecksumType: %s\n", r.footer.checksumType)
			fmt.Fprintf(&buf, "IndexHandle: %s\n", r.footer.indexHandle.String())
			if r.footer.format >= FileFormatV2 {
				fmt.Fprintf(&buf, "PropsHandle: %s\n", r.footer.propertiesHandle.String())
			}
			props, err := r.ReadProperties(context.Background())
			require.NoError(t, err)
			if propsStr := props.String(); propsStr != "" {
				fmt.Fprintf(&buf, "Properties:\n%s", crstrings.Indent("  ", propsStr))
			}
			return buf.String()
		default:
			t.Fatalf("unknown command: %s", td.Cmd)
			return ""
		}
	})
}

func scanFileWriterOptions(t *testing.T, td *datadriven.TestData) FileWriterOptions {
	var (
		targetBlockSize    = 128
		blockSizeThreshold = 90
		format             = 0
	)
	td.MaybeScanArgs(t, "target-block-size", &targetBlockSize)
	td.MaybeScanArgs(t, "block-size-threshold", &blockSizeThreshold)
	var compression *block.CompressionProfile
	if cmdArg, ok := td.Arg("compression"); ok {
		compression = block.CompressionProfileByName(cmdArg.SingleVal(t))
		if compression == nil {
			t.Fatalf("unknown compression %q", cmdArg.SingleVal(t))
		}
	}
	td.MaybeScanArgs(t, "format", &format)
	return FileWriterOptions{
		Format:              FileFormat(format),
		Compression:         compression,
		CompressionCounters: &block.ByKind[block.LogicalBytesCompressed]{},
		ChecksumType:        block.ChecksumTypeCRC32c,
		FlushGovernor:       block.MakeFlushGovernor(targetBlockSize, blockSizeThreshold, 0, nil),
	}
}

func printFileWriterStats(
	w io.Writer, stats FileWriterStats, counters *block.ByKind[block.LogicalBytesCompressed],
) {
	_, _ = fmt.Fprintf(w, "Stats:\n")
	_, _ = fmt.Fprintf(w, "  BlockCount: %d\n", stats.BlockCount)
	_, _ = fmt.Fprintf(w, "  ValueCount: %d\n", stats.ValueCount)
	_, _ = fmt.Fprintf(w, "  UncompressedValueBytes: %s\n",
		crhumanize.Bytes(stats.UncompressedValueBytes, crhumanize.Exact, crhumanize.Compact),
	)
	_, _ = fmt.Fprintf(w, "  FileLen: %s\n", crhumanize.Bytes(stats.FileLen, crhumanize.Exact, crhumanize.Compact))
	if counters != nil {
		_, _ = fmt.Fprintf(w, "Compression counters: value: %s  other: %s\n",
			crhumanize.Bytes(counters.ValueBlocks.Load(), crhumanize.Exact, crhumanize.Compact),
			crhumanize.Bytes(counters.OtherBlocks.Load(), crhumanize.Exact, crhumanize.Compact),
		)
	}
}

// TestHandleRoundtrip tests that decoding an encoded inline handle returns the
// original.
func TestHandleRoundtrip(t *testing.T) {
	handles := []InlineHandle{
		{
			InlineHandlePreface: InlineHandlePreface{
				ReferenceID: 0,
				ValueLen:    29357353,
			},
			HandleSuffix: HandleSuffix{
				BlockID: 194,
				ValueID: 2952,
			},
		},
		{
			InlineHandlePreface: InlineHandlePreface{
				ReferenceID: 129,
				ValueLen:    205,
			},
			HandleSuffix: HandleSuffix{
				BlockID: 2,
				ValueID: 4,
			},
		},
	}

	for _, h := range handles {
		var buf [MaxInlineHandleLength]byte
		n := h.Encode(buf[:])
		preface, rem := DecodeInlineHandlePreface(buf[:n])
		suffix := DecodeHandleSuffix(rem)
		require.Equal(t, h.InlineHandlePreface, preface)
		require.Equal(t, h.HandleSuffix, suffix)
	}
}
