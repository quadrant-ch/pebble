// Copyright 2018 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package bench

import (
	"bytes"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/cockroachkvs"
	"github.com/quadrant-ch/pebble/v2/internal/bytealloc"
)

// MVCC routines adapted from CockroachDB sources. Used to perform
// apples-to-apples benchmarking for CockroachDB's usage of RocksDB.

// mvccScanner copies the visible keys and values of a scan, like an MVCC scan
// that returns them, and counts everything the scan visits.
type mvccScanner struct {
	data   bytealloc.A
	count  int
	nbytes int64
}

func (s *mvccScanner) visit(it Iterator, ts []byte) {
	k := it.Key()
	si := cockroachkvs.Split(k)
	if bytes.Compare(k[si:], ts) <= 0 {
		s.data, _ = s.data.Copy(k[:si])
		s.data, _ = s.data.Copy(it.Value())
	}
	s.count++
	s.nbytes += int64(len(it.Key()) + len(it.Value()))
}

func newMVCCScanIter(d DB, start, end []byte) Iterator {
	return d.NewIter(&pebble.IterOptions{
		LowerBound: cockroachkvs.EncodeMVCCKey(nil, start, 0, 0),
		UpperBound: cockroachkvs.EncodeMVCCKey(nil, end, 0, 0),
	})
}

func mvccForwardScan(d DB, start, end, ts []byte) (numKeys int, numBytes int64) {
	it := newMVCCScanIter(d, start, end)
	defer func() { _ = it.Close() }()

	var s mvccScanner
	for valid := it.First(); valid; valid = it.Next() {
		s.visit(it, ts)
	}
	return s.count, s.nbytes
}

func mvccReverseScan(d DB, start, end, ts []byte) (numKeys int, numBytes int64) {
	it := newMVCCScanIter(d, start, end)
	defer func() { _ = it.Close() }()

	var s mvccScanner
	for valid := it.Last(); valid; valid = it.Prev() {
		s.visit(it, ts)
	}
	return s.count, s.nbytes
}

// cockroachMergerName is the merger name recorded in stores that use the MVCC
// merger.
const cockroachMergerName = "cockroach_merge_operator"

// FauxMVCCMerger is a Pebble Merger that approximates the CockroachDB MVCC
// merger. It is exposed so cmd/pebble can register it with the tool commands.
var FauxMVCCMerger = &pebble.Merger{
	Name: cockroachMergerName,
	Merge: func(key, value []byte) (pebble.ValueMerger, error) {
		// This merger is used by the compact benchmark and use the
		// pebble default value merger to concatenate values.
		// It shouldn't materially affect the benchmarks.
		return pebble.DefaultMerger.Merge(key, value)
	},
}
