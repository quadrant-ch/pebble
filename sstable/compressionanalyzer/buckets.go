// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package compressionanalyzer

import (
	"fmt"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/compression"
	"github.com/quadrant-ch/pebble/v2/internal/errprint"
	"github.com/quadrant-ch/pebble/v2/internal/metricsutil"
	"github.com/quadrant-ch/pebble/v2/sstable/block"
	"github.com/quadrant-ch/pebble/v2/sstable/block/blockkind"
)

// BlockSize identifies a range of block sizes.
type BlockSize uint8

const (
	// Small is for blocks smaller than 24KB.
	Small BlockSize = iota
	// Medium is for blocks between 24KB and 48KB.
	Medium
	// Large is for blocks between 48KB and 128KB.
	Large
	// Huge is for blocks of at least 128KB.
	Huge
	numBlockSizes
)

var blockSizeCutoffKB = [...]int{
	Small:  0,   // <24KB.
	Medium: 24,  // 24-48KB.
	Large:  48,  // 48-128KB.
	Huge:   128, // >128KB.
}

// String implements [fmt.Stringer].
func (bs BlockSize) String() string {
	switch bs {
	case 0:
		return fmt.Sprintf("<%dKB", blockSizeCutoffKB[bs+1])
	case numBlockSizes - 1:
		return fmt.Sprintf(">%dKB", blockSizeCutoffKB[bs])
	default:
		return fmt.Sprintf("%d-%dKB", blockSizeCutoffKB[bs], blockSizeCutoffKB[bs+1])
	}
}

// MakeBlockSize returns the BlockSize range that contains the given size in
// bytes.
func MakeBlockSize(size int) BlockSize {
	for i := BlockSize(1); i < numBlockSizes; i++ {
		if size < blockSizeCutoffKB[i]*1024 {
			return i - 1
		}
	}
	return numBlockSizes - 1
}

// Compressibility indicates how compressible a block is. It is determined by
// applying MinLZFastest and noting the reduction.
type Compressibility uint8

const (
	// Incompressible is for blocks with a compression ratio below 1.1.
	Incompressible Compressibility = iota
	// MarginallyCompressible is for blocks with a compression ratio between 1.1
	// and 1.5.
	MarginallyCompressible
	// ModeratelyCompressible is for blocks with a compression ratio between 1.5
	// and 2.5.
	ModeratelyCompressible
	// HighlyCompressible is for blocks with a compression ratio of at least
	// 2.5.
	HighlyCompressible
	numCompressibility
)

// Each cutoff is a compression ratio (i.e. uncompressed size / compressed
// size), based on MinLZFastest.
var compressibilityCutoffs = [...]float64{
	Incompressible:         0,   // compressed to >90%.
	MarginallyCompressible: 1.1, // compressed to 67-90%.
	ModeratelyCompressible: 1.5, // compressed to 40-67%.
	HighlyCompressible:     2.5, // compressed to <40%.
}

// MakeCompressibility returns the Compressibility for a block with the given
// uncompressed and compressed sizes.
func MakeCompressibility(uncompressedSize, compressedSize int) Compressibility {
	ratio := float64(uncompressedSize) / float64(compressedSize)
	for i := Compressibility(1); i < numCompressibility; i++ {
		if ratio < compressibilityCutoffs[i] {
			return i - 1
		}
	}
	return numCompressibility - 1
}

// String implements [fmt.Stringer].
func (c Compressibility) String() string {
	switch c {
	case 0:
		return fmt.Sprintf("<%.1f", compressibilityCutoffs[c+1])
	case numCompressibility - 1:
		return fmt.Sprintf(">%.1f", compressibilityCutoffs[c])
	default:
		return fmt.Sprintf("%.1f-%.1f", compressibilityCutoffs[c], compressibilityCutoffs[c+1])
	}
}

// Profiles lists the compression profiles that are analyzed.
var Profiles = [...]*block.CompressionProfile{
	{
		Name:                "Snappy",
		DataBlocks:          block.SimpleCompressionSetting(compression.SnappySetting),
		ValueBlocks:         block.SimpleCompressionSetting(compression.SnappySetting),
		OtherBlocks:         compression.SnappySetting,
		MinReductionPercent: 0,
	},

	{
		Name:                "MinLZ1",
		DataBlocks:          block.SimpleCompressionSetting(compression.MinLZFastest),
		ValueBlocks:         block.SimpleCompressionSetting(compression.MinLZFastest),
		OtherBlocks:         compression.MinLZFastest,
		MinReductionPercent: 0,
	},
	{
		Name:                "Zstd1",
		DataBlocks:          block.SimpleCompressionSetting(compression.ZstdLevel1),
		ValueBlocks:         block.SimpleCompressionSetting(compression.ZstdLevel1),
		OtherBlocks:         compression.ZstdLevel1,
		MinReductionPercent: 0,
	},

	{
		Name:                "Auto1/30",
		DataBlocks:          block.AdaptiveCompressionSetting(compression.ZstdLevel1, 30),
		ValueBlocks:         block.AdaptiveCompressionSetting(compression.ZstdLevel1, 30),
		OtherBlocks:         compression.MinLZFastest,
		MinReductionPercent: 0,
	},

	{
		Name:                "Auto1/15",
		DataBlocks:          block.AdaptiveCompressionSetting(compression.ZstdLevel1, 15),
		ValueBlocks:         block.AdaptiveCompressionSetting(compression.ZstdLevel1, 15),
		OtherBlocks:         compression.MinLZFastest,
		MinReductionPercent: 0,
	},

	{
		Name:                "Zstd3",
		DataBlocks:          block.SimpleCompressionSetting(compression.ZstdLevel3),
		ValueBlocks:         block.SimpleCompressionSetting(compression.ZstdLevel3),
		OtherBlocks:         compression.ZstdLevel3,
		MinReductionPercent: 0,
	},

	// Zstd levels 5+ are too slow (on the order of 15-20MB/s to compress) and
	// don't usually offer a very large benefit in terms of size vs. level 3.
}

const numProfiles = len(Profiles)

// Buckets holds the results of all experiments.
type Buckets [blockkind.NumKinds][numBlockSizes][numCompressibility]Bucket

// Bucket aggregates results for blocks of the same kind, size range, and
// compressibility.
type Bucket struct {
	UncompressedSize metricsutil.Welford
	Experiments      [numProfiles]PerProfile
}

// PerProfile holds statistics from experiments on blocks in a bucket with a
// specific compression.Setting.
type PerProfile struct {
	CompressionRatio metricsutil.WeightedWelford
	// CPU times are in nanoseconds per uncompressed byte.
	CompressionTime   metricsutil.WeightedWelford
	DecompressionTime metricsutil.WeightedWelford
}

// String returns a table of the results, omitting buckets with fewer than
// minSamples samples.
func (b *Buckets) String(minSamples int) string {
	var buf strings.Builder
	tw := tabwriter.NewWriter(&buf, 2, 1, 2, ' ', 0)
	p := errprint.New(tw)

	p.Printf("Kind\tSize Range\tTest CR\tSamples\tSize\t")
	for _, profile := range Profiles {
		p.Printf("\t%s", profile.Name)
	}
	p.Printf("\n")
	for k := range blockkind.All() {
		for sz := range numBlockSizes {
			for c := range numCompressibility {
				bucket := &b[k][sz][c]
				if bucket.UncompressedSize.Count() < int64(minSamples) {
					continue
				}
				p.Printf("%s\t%s\t%s\t%d\t%.1fKB %s\tCR", k, sz, c,
					bucket.UncompressedSize.Count(), bucket.UncompressedSize.Mean()/1024,
					stdDevStr(bucket.UncompressedSize.Mean(), bucket.UncompressedSize.StdDev()))
				for _, e := range &(*b)[k][sz][c].Experiments {
					mean, stdDev := e.CompressionRatio.Mean(), e.CompressionRatio.StdDev()
					p.Printf("\t%.2f %s", mean, stdDevStr(mean, stdDev))
				}
				p.Printf("\n")
				p.Printf("\t\t\t\t\tComp")
				for _, e := range &(*b)[k][sz][c].Experiments {
					mean, stdDev := e.CompressionTime.Mean(), e.CompressionTime.StdDev()
					p.Printf("\t%.0fMBps %s", toMBPS(mean), stdDevStr(mean, stdDev))
				}
				p.Printf("\n")
				p.Printf("\t\t\t\t\tDecomp")
				for _, e := range &(*b)[k][sz][c].Experiments {
					mean, stdDev := e.DecompressionTime.Mean(), e.DecompressionTime.StdDev()
					p.Printf("\t%.0fMBps %s", toMBPS(mean), stdDevStr(mean, stdDev))
				}
				p.Printf("\n")
			}
		}
	}
	_ = errors.CombineErrors(p.Err(), tw.Flush()) // Writes to buf cannot fail.
	return buf.String()
}

func toMBPS(nsPerByte float64) float64 {
	if nsPerByte == 0 {
		return 0
	}
	const oneMB = 1 << 20
	return float64(time.Second) / (nsPerByte * oneMB)
}

// stdDevStr formats the standard deviation as a percentage of the mean,
// for example "± 10%".
func stdDevStr(mean, stddev float64) string {
	percent := 0
	if mean > 0 {
		percent = int(math.Round(100 * stddev / mean))
	}
	return fmt.Sprintf("± %d%%", percent)
}

// ToCSV returns the results in CSV format, omitting buckets with fewer than
// minSamples samples.
func (b *Buckets) ToCSV(minSamples int) string {
	var buf strings.Builder
	fmt.Fprintf(&buf, "Kind,Size Range,Test CR,Samples,Size,Size±")
	for _, p := range Profiles {
		fmt.Fprintf(&buf, ",%s CR", p.Name)
		fmt.Fprintf(&buf, ",%s CR±", p.Name)
		fmt.Fprintf(&buf, ",%s Comp ns/b", p.Name)
		fmt.Fprintf(&buf, ",%s Comp±", p.Name)
		fmt.Fprintf(&buf, ",%s Decomp ns/b", p.Name)
		fmt.Fprintf(&buf, ",%s Decomp±", p.Name)
	}
	fmt.Fprintf(&buf, "\n")
	for k := range blockkind.All() {
		for sz := range numBlockSizes {
			for c := range numCompressibility {
				bucket := &b[k][sz][c]
				if bucket.UncompressedSize.Count() < int64(minSamples) {
					continue
				}
				fmt.Fprintf(&buf, "%s,%s,%s,%d,%.0f,%.0f", k, sz, c,
					bucket.UncompressedSize.Count(), bucket.UncompressedSize.Mean(), bucket.UncompressedSize.StdDev())
				for i := range bucket.Experiments {
					e := &bucket.Experiments[i]
					fmt.Fprintf(&buf, ",%.3f,%.3f", e.CompressionRatio.Mean(), e.CompressionRatio.StdDev())
					fmt.Fprintf(&buf, ",%.3f,%.3f", e.CompressionTime.Mean(), e.CompressionTime.StdDev())
					fmt.Fprintf(&buf, ",%.3f,%.3f", e.DecompressionTime.Mean(), e.DecompressionTime.StdDev())
				}
				fmt.Fprintf(&buf, "\n")
			}
		}
	}
	return buf.String()
}
