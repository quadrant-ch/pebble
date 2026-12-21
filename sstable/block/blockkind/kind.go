// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

// Package blockkind defines the kinds of blocks in sstables and blob files.
package blockkind

import "iter"

// Kind identifies the type of block.
type Kind uint8

const (
	// Unknown is the zero value and indicates that the kind is not known.
	Unknown Kind = iota
	// SSTableData is an sstable data block.
	SSTableData
	// SSTableIndex is an sstable index block.
	SSTableIndex
	// SSTableValue is an sstable value block.
	SSTableValue
	// BlobValue is a blob file value block.
	BlobValue
	// BlobReferenceValueLivenessIndex is an sstable block that tracks which
	// values in referenced blob files are live.
	BlobReferenceValueLivenessIndex
	// TieringHistogram is a block with histograms of tiering attributes.
	TieringHistogram
	// Filter is a table filter block.
	Filter
	// RangeDel is a range deletion block.
	RangeDel
	// RangeKey is a range key block.
	RangeKey
	// Metadata is a block that holds metadata, such as table properties.
	Metadata

	// NumKinds is the number of block kinds, including Unknown.
	NumKinds
)

var kindString = [...]string{
	Unknown:                         "unknown",
	SSTableData:                     "data",
	SSTableIndex:                    "index",
	SSTableValue:                    "sstval",
	BlobValue:                       "blobval",
	BlobReferenceValueLivenessIndex: "blobrefval",
	TieringHistogram:                "tieringhist",
	Filter:                          "filter",
	RangeDel:                        "rangedel",
	RangeKey:                        "rangekey",
	Metadata:                        "metadata",
}

// String implements [fmt.Stringer].
func (k Kind) String() string {
	return kindString[k]
}

// All returns all block kinds.
func All() iter.Seq[Kind] {
	return func(yield func(Kind) bool) {
		for i := Kind(1); i < NumKinds; i++ {
			if !yield(i) {
				break
			}
		}
	}
}
