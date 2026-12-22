// Copyright 2026 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build ignore

// This program generates the simulation.md file via:
//
//	go run simulation_gen.go
package main

import (
	"fmt"
	"os"

	"github.com/cockroachdb/crlib/crhumanize"

	"github.com/quadrant-ch/pebble/v2/internal/ascii"
	"github.com/quadrant-ch/pebble/v2/sstable/tablefilters/binaryfuse"
	"github.com/quadrant-ch/pebble/v2/sstable/tablefilters/internal/filtersim"
)

func main() {
	bitVals := []int{4, 8, 12, 16}
	avgSizes := []int{10_000, 100_000, 1_000_000}

	board := ascii.Make(100, 100)
	cur := board.At(0, 0)
	cur = cur.WriteString("# Binary fuse filter simulation results\n\n")

	cur = cur.WriteString("| Bits/fingerprint |  Keys  | Bits/key |            FPR             |\n")
	cur = cur.WriteString("|-----------------:|:------:|:--------:|:--------------------------:|\n")

	for _, b := range bitVals {
		if b > bitVals[0] {
			cur = cur.WriteString("|                  |        |          |                            |\n")
		}
		for _, avgSize := range avgSizes {
			fprMean, fprStdDev, avgBitsPerKey := binaryfuse.SimulateFPR(avgSize, b)
			size := crhumanize.Count(avgSize, crhumanize.Compact)
			fpr := filtersim.FormatFPRWithStdDev(fprMean, fprStdDev)
			fmt.Printf("%d bits per fingerprint, %s size: bpk %.1f  FPR %s\n", b, size, avgBitsPerKey, fpr)
			cur = cur.Printf("| %16d |  %4s  |   %4.1f   | %-26s |\n", b, size, avgBitsPerKey, fpr)
		}
	}
	fmt.Println(board.String())
	err := os.WriteFile("simulation.md", []byte(board.String()+"\n"), 0644)
	if err != nil {
		panic(err)
	}
}
