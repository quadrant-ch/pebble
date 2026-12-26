// Copyright 2018 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package compact

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/cockroachdb/crlib/crstrings"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/keyspan"
	"github.com/quadrant-ch/pebble/v2/internal/rangekey"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/sstable/valblk"
)

type debugMerger struct {
	buf []byte
}

func (m *debugMerger) MergeNewer(value []byte) error {
	m.buf = append(m.buf, value...)
	return nil
}

func (m *debugMerger) MergeOlder(value []byte) error {
	buf := make([]byte, 0, len(m.buf)+len(value))
	buf = append(buf, value...)
	buf = append(buf, m.buf...)
	m.buf = buf
	return nil
}

func (m *debugMerger) Finish(includesBase bool) ([]byte, io.Closer, error) {
	if includesBase {
		m.buf = append(m.buf, []byte("[base]")...)
	}
	return m.buf, nil, nil
}

// TestCompactionIter runs data-driven tests of the compaction iterator.
func TestCompactionIter(t *testing.T) {
	var merge base.Merge
	var kvs []base.InternalKV
	var rangeKeys []keyspan.Span
	var rangeDels []keyspan.Span
	var snapshots Snapshots
	var elideTombstones bool
	var isBottommostDataLayer bool
	var ineffectualSingleDeleteKeys []string
	var invariantViolationSingleDeleteKeys []string
	var missizedDeleteInfo []string
	resetSingleDelStats := func() {
		ineffectualSingleDeleteKeys = ineffectualSingleDeleteKeys[:0]
		invariantViolationSingleDeleteKeys = invariantViolationSingleDeleteKeys[:0]
		missizedDeleteInfo = missizedDeleteInfo[:0]
	}
	newIter := func() *Iter {
		resetSingleDelStats()
		if merge == nil {
			merge = func(_, value []byte) (base.ValueMerger, error) {
				m := &debugMerger{}
				m.buf = append(m.buf, value...)
				return m, nil
			}
		}
		elision := NoTombstoneElision()
		if elideTombstones {
			// Elide everything.
			elision = ElideTombstonesOutsideOf(nil)
		}
		cfg := IterConfig{
			Comparer:              base.DefaultComparer,
			Merge:                 merge,
			Snapshots:             snapshots,
			TombstoneElision:      elision,
			RangeKeyElision:       elision,
			IsBottommostDataLayer: isBottommostDataLayer,
			IneffectualSingleDeleteCallback: func(userKey []byte) {
				ineffectualSingleDeleteKeys = append(ineffectualSingleDeleteKeys, string(userKey))
			},
			NondeterministicSingleDeleteCallback: func(userKey []byte) {
				invariantViolationSingleDeleteKeys = append(invariantViolationSingleDeleteKeys, string(userKey))
			},
			MissizedDeleteCallback: func(userKey []byte, elidedSize, expectedSize uint64) {
				info := fmt.Sprintf("%s (elided=%d, expected=%d)", string(userKey), elidedSize, expectedSize)
				missizedDeleteInfo = append(missizedDeleteInfo, info)
			},
		}
		pointIter, rangeDelIter, rangeKeyIter := makeInputIters(kvs, rangeDels, rangeKeys)
		return NewIter(cfg, pointIter, rangeDelIter, rangeKeyIter)
	}

	runTest := func(t *testing.T, file string) {
		datadriven.RunTest(t, file, func(t *testing.T, d *datadriven.TestData) string {
			switch d.Cmd {
			case "define":
				merge = nil
				if len(d.CmdArgs) > 0 && d.CmdArgs[0].Key == "merger" &&
					len(d.CmdArgs[0].Vals) > 0 && d.CmdArgs[0].Vals[0] == "deletable" {
					merge = base.NewDeletableSumValueMerger
				}
				kvs = kvs[:0]
				rangeKeys = rangeKeys[:0]
				rangeDels = rangeDels[:0]

				parsed, err := sstable.ParseTestKVsAndSpans(d.Input, nil /* bv */)
				require.NoError(t, err)

				rangeDelFragmenter := keyspan.Fragmenter{
					Cmp:    base.DefaultComparer.Compare,
					Format: base.DefaultComparer.FormatKey,
					Emit: func(s keyspan.Span) {
						rangeDels = append(rangeDels, s)
					},
				}

				for _, kv := range parsed {
					if kv.IsKeySpan() {
						// Pre-fragmented range key span.
						if rangekey.IsRangeKey(kv.Span.Keys[0].Kind()) {
							rangeKeys = append(rangeKeys, *kv.Span)
						} else {
							// Range delete - add to fragmenter.
							rangeDelFragmenter.Add(*kv.Span)
						}
						continue
					}

					// Point key - check for range keys and range deletes.
					if rangekey.IsRangeKey(kv.Key.Kind()) {
						panic("range keys must be pre-fragmented and formatted as spans")
					}

					if kv.Key.Kind() == base.InternalKeyKindRangeDelete {
						// Range delete in old format: key#seq,RANGEDEL = endKey.
						rangeDelFragmenter.Add(keyspan.Span{
							Start: kv.Key.UserKey,
							End:   kv.Value,
							Keys:  []keyspan.Key{{Trailer: kv.Key.Trailer}},
						})
						continue
					}

					var iv base.InternalValue
					valueStr := string(kv.Value)
					if after, ok := strings.CutPrefix(valueStr, "varint("); ok {
						v, err := strconv.ParseUint(strings.TrimSuffix(after, ")"), 10, 64)
						require.NoError(t, err)
						iv = base.MakeInPlaceValue(binary.AppendUvarint([]byte(nil), v))
					} else if strings.HasPrefix(valueStr, "blobref(") {
						iv = decodeBlobReference(t, valueStr)
					} else {
						iv = base.MakeInPlaceValue(kv.Value)
					}
					kvs = append(kvs, base.InternalKV{K: kv.Key, V: iv})
				}
				rangeDelFragmenter.Finish()
				return ""

			case "iter":
				snapshots = snapshots[:0]
				elideTombstones = false
				isBottommostDataLayer = false
				printSnapshotPinned := false
				printMissizedDels := false
				printForceObsolete := false
				printMissizedDelInfo := false
				for _, arg := range d.CmdArgs {
					switch arg.Key {
					case "snapshots":
						for _, val := range arg.Vals {
							snapshots = append(snapshots, base.ParseSeqNum(val))
						}
					case "elide-tombstones":
						var err error
						elideTombstones, err = strconv.ParseBool(arg.Vals[0])
						if err != nil {
							return err.Error()
						}
					case "is-bottommost-layer":
						var err error
						isBottommostDataLayer, err = strconv.ParseBool(arg.Vals[0])
						if err != nil {
							return err.Error()
						}
					case "print-snapshot-pinned":
						printSnapshotPinned = true
					case "print-missized-dels":
						printMissizedDels = true
					case "print-missized-del-info":
						printMissizedDelInfo = true
					case "print-force-obsolete":
						printForceObsolete = true
					default:
						return fmt.Sprintf("%s: unknown arg: %s", d.Cmd, arg.Key)
					}
				}
				slices.Sort(snapshots)

				iter := newIter()
				var b bytes.Buffer
				for line := range crstrings.LinesSeq(d.Input) {
					parts := strings.Fields(line)
					if len(parts) == 0 {
						continue
					}
					var kv *base.InternalKV
					switch parts[0] {
					case "first":
						kv = iter.First()
					case "next":
						kv = iter.Next()
					default:
						d.Fatalf(t, "unknown iter command: %s", parts[0])
					}
					var value []byte
					if kv != nil {
						if kv.V.IsBlobValueHandle() {
							lv := kv.V.LazyValue()
							value = []byte(fmt.Sprintf("<blobref(%s, encodedHandle=%x, valLen=%d)>",
								lv.Fetcher.BlobFileID, lv.ValueOrHandle, lv.Fetcher.Attribute.ValueLen))
						} else {
							var err error
							value, _, err = kv.Value(nil)
							require.NoError(t, err)
						}
					}

					if kv != nil {
						snapshotPinned := ""
						if printSnapshotPinned {
							snapshotPinned = " (not pinned)"
							if iter.snapshotPinned {
								snapshotPinned = " (pinned)"
							}
						}
						forceObsolete := ""
						if printForceObsolete {
							forceObsolete = " (not force obsolete)"
							if iter.forceObsoleteDueToRangeDel {
								forceObsolete = " (force obsolete)"
							}
						}
						v := string(value)
						if kv.K.Kind() == base.InternalKeyKindDeleteSized && len(value) > 0 {
							vn, n := binary.Uvarint(value)
							if n != len(value) {
								v = fmt.Sprintf("err: %0x value not a uvarint", value)
							} else {
								v = fmt.Sprintf("varint(%d)", vn)
							}
						}
						fmt.Fprintf(&b, "%s:%s%s%s", kv.K, v, snapshotPinned, forceObsolete)
						if kv.K.Kind() == base.InternalKeyKindRangeDelete || rangekey.IsRangeKey(kv.K.Kind()) {
							fmt.Fprintf(&b, "; Span() = %s", iter.Span())
						}
						fmt.Fprintln(&b)
					} else if err := iter.Error(); err != nil {
						fmt.Fprintf(&b, "err=%v\n", err)
					} else {
						fmt.Fprintf(&b, ".\n")
					}
				}
				if printMissizedDels {
					fmt.Fprintf(&b, "missized-dels=%d\n", iter.stats.CountMissizedDels)
				}
				if len(ineffectualSingleDeleteKeys) > 0 {
					fmt.Fprintf(&b, "ineffectual-single-deletes: %s\n",
						strings.Join(ineffectualSingleDeleteKeys, ","))
				}
				if len(invariantViolationSingleDeleteKeys) > 0 {
					fmt.Fprintf(&b, "invariant-violation-single-deletes: %s\n",
						strings.Join(invariantViolationSingleDeleteKeys, ","))
				}
				if printMissizedDelInfo && len(missizedDeleteInfo) > 0 {
					fmt.Fprintf(&b, "missized-delete-info: %s\n",
						strings.Join(missizedDeleteInfo, "; "))
				}
				return b.String()

			default:
				d.Fatalf(t, "unknown command: %s", d.Cmd)
				return ""
			}
		})
	}

	runTest(t, "testdata/iter")
	runTest(t, "testdata/iter_set_with_del")
	runTest(t, "testdata/iter_delete_sized")
}

// mockBlobValueFetcher is a dummy ValueFetcher implementation which produces
// string values referencing the blobref.
type mockBlobValueFetcher struct{}

var _ base.ValueFetcher = mockBlobValueFetcher{}

func (mockBlobValueFetcher) FetchHandle(
	_ context.Context, handle []byte, blobFileID base.BlobFileID, valLen uint32, _ []byte,
) (val []byte, callerOwned bool, err error) {
	s := fmt.Sprintf("<fetched value from blobref(%s, encodedHandle=%x, valLen=%d)>",
		blobFileID, handle, valLen)
	return []byte(s), false, nil
}

// decodeBlobReference decodes a blob reference from a debug string. It expects
// a value of the form: blobref(<filenum>, blk<blocknum>, <offset>, <valLen>).
// For example: blobref(000124, blk255, 10, 9235).
func decodeBlobReference(tb testing.TB, ref string) base.InternalValue {
	tb.Helper()

	fields := strings.FieldsFunc(strings.TrimSuffix(strings.TrimPrefix(ref, "blobref("), ")"),
		func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	require.Len(tb, fields, 4)
	fileNum, err := strconv.ParseUint(fields[0], 10, 64)
	require.NoError(tb, err)
	blockNum, err := strconv.ParseUint(strings.TrimPrefix(fields[1], "blk"), 10, 32)
	require.NoError(tb, err)
	off, err := strconv.ParseUint(fields[2], 10, 32)
	require.NoError(tb, err)
	valLen, err := strconv.ParseUint(fields[3], 10, 32)
	require.NoError(tb, err)

	// TODO(jackson): Support short (and long, when introduced) attributes.
	return base.MakeLazyValue(base.LazyValue{
		ValueOrHandle: encodeRemainingHandle(uint32(blockNum), uint32(off)),
		Fetcher: &base.LazyFetcher{
			Fetcher:    mockBlobValueFetcher{},
			BlobFileID: base.BlobFileID(fileNum),
			Attribute: base.AttributeAndLen{
				ValueLen: uint32(valLen),
			},
		},
	})
}

func encodeRemainingHandle(blockNum, offsetInBlock uint32) []byte {
	// TODO(jackson): Pull this into a common helper.
	dst := make([]byte, valblk.HandleMaxLen)
	n := valblk.EncodeHandle(dst, valblk.Handle{
		ValueLen:      0,
		BlockNum:      blockNum,
		OffsetInBlock: offsetInBlock,
	})
	return dst[1:n]
}

// makeInputIters creates the iterators necessthat can be used to create a compaction
// Iter.
func makeInputIters(
	points []base.InternalKV, rangeDels, rangeKeys []keyspan.Span,
) (pointIter base.InternalIterator, rangeDelIter, rangeKeyIter keyspan.FragmentIterator) {
	// To adhere to the existing assumption that range deletion blocks in
	// SSTables are not released while iterating, and therefore not
	// susceptible to use-after-free bugs, we skip the zeroing of
	// RangeDelete keys.
	return base.NewFakeIter(base.DefaultComparer, points),
		keyspan.NewIter(base.DefaultComparer.Compare, rangeDels),
		keyspan.NewIter(base.DefaultComparer.Compare, rangeKeys)
}

// firstErrorIter makes First fail the way an input does when its first block
// cannot be read: First returns nil and Error reports the failure, while Close
// succeeds.
type firstErrorIter struct {
	base.InternalIterator

	err    error
	failed bool
}

func (i *firstErrorIter) First() *base.InternalKV {
	i.failed = true
	return nil
}

func (i *firstErrorIter) Error() error {
	if i.failed {
		return i.err
	}
	return i.InternalIterator.Error()
}

// firstErrorMetaIter is a firstErrorIter that also positions through the
// metadata methods used by the compaction iterator.
type firstErrorMetaIter struct {
	firstErrorIter
}

var _ base.InternalIteratorWithKVMeta = (*firstErrorMetaIter)(nil)

func (i *firstErrorMetaIter) FirstWithMeta() (*base.InternalKV, base.KVMeta) {
	var meta base.KVMeta
	return i.First(), meta
}

func (i *firstErrorMetaIter) NextWithMeta() (*base.InternalKV, base.KVMeta) {
	var meta base.KVMeta
	return i.Next(), meta
}

func (i *firstErrorMetaIter) SeekGEWithMeta(
	key []byte, flags base.SeekGEFlags,
) (*base.InternalKV, base.KVMeta) {
	var meta base.KVMeta
	return i.SeekGE(key, flags), meta
}

// inputErrorTestConfig returns the configuration of a compaction iterator
// without snapshots that keeps all tombstones.
func inputErrorTestConfig() IterConfig {
	var cfg IterConfig
	cfg.Comparer = base.DefaultComparer
	cfg.Merge = base.DefaultMerger.Merge
	cfg.TombstoneElision = NoTombstoneElision()
	cfg.RangeKeyElision = NoTombstoneElision()
	return cfg
}

// firstInputErrorCase is a case of TestIterFirstInputError.
type firstInputErrorCase struct {
	name string
	// failPoints wraps the point iterator so that First fails.
	failPoints bool
	// meta makes the failing point iterator also implement
	// base.InternalIteratorWithKVMeta.
	meta bool
	// withRangeDels and withRangeKeys add range deletion and range key inputs.
	withRangeDels bool
	withRangeKeys bool
	// failRangeDels and failRangeKeys make First fail on that iterator.
	failRangeDels bool
	failRangeKeys bool
	// wantErr is the error the compaction must fail with, if any.
	wantErr error
}

// TestIterFirstInputError checks that a failure to position an input iterator
// in First fails the compaction iterator instead of making the input look
// empty.
func TestIterFirstInputError(t *testing.T) {
	t.Parallel()
	errPoint := errors.New("point read failed")
	errSpan := keyspan.ErrInjected.Error()
	testCases := []firstInputErrorCase{
		{"control", false, false, true, true, false, false, nil},
		{"points", true, false, false, false, false, false, errPoint},
		{"points-meta", true, true, false, false, false, false, errPoint},
		{"points-with-rangedels", true, false, true, false, false, false, errPoint},
		{"points-with-rangekeys", true, false, false, true, false, false, errPoint},
		{"rangedels", false, false, true, false, true, false, errSpan},
		{"rangedels-with-rangekeys", false, false, true, true, true, false, errSpan},
		{"rangekeys", false, false, false, true, false, true, errSpan},
		{"rangekeys-with-rangedels", false, false, true, true, false, true, errSpan},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testIterFirstInputError(t, tc, errPoint)
		})
	}
}

func testIterFirstInputError(t *testing.T, tc firstInputErrorCase, errPoint error) {
	var pointIter base.InternalIterator = base.NewFakeIter(base.DefaultComparer, []base.InternalKV{
		base.ParseInternalKV("a#2,SET:a2"),
		base.ParseInternalKV("b#3,SET:b3"),
	})
	if tc.failPoints {
		fi := firstErrorIter{InternalIterator: pointIter, err: errPoint, failed: false}
		if tc.meta {
			pointIter = &firstErrorMetaIter{firstErrorIter: fi}
		} else {
			pointIter = &fi
		}
	}
	const failFirst = "(If OpFirst ErrInjected noop)"
	var rangeDelIter, rangeKeyIter keyspan.FragmentIterator
	if tc.withRangeDels {
		rangeDelIter = keyspan.NewIter(base.DefaultComparer.Compare, []keyspan.Span{
			keyspan.ParseSpan("b-c:{(#1,RANGEDEL)}"),
		})
		if tc.failRangeDels {
			rangeDelIter = keyspan.ParseAndAttachProbes(rangeDelIter, io.Discard, failFirst)
		}
	}
	if tc.withRangeKeys {
		rangeKeyIter = keyspan.NewIter(base.DefaultComparer.Compare, []keyspan.Span{
			keyspan.ParseSpan("a-c:{(#4,RANGEKEYSET,@5,v)}"),
		})
		if tc.failRangeKeys {
			rangeKeyIter = keyspan.ParseAndAttachProbes(rangeKeyIter, io.Discard, failFirst)
		}
	}
	iter := NewIter(inputErrorTestConfig(), pointIter, rangeDelIter, rangeKeyIter)
	// The compaction runner positions the iterator, and reports the iterator's
	// error once there is nothing more to write.
	var runnerCfg RunnerConfig
	r := NewRunner(runnerCfg, iter)
	if tc.wantErr == nil {
		require.True(t, r.MoreDataToWrite())
		require.NoError(t, iter.Error())
		require.NoError(t, r.Finish().Err)
		return
	}
	require.False(t, r.MoreDataToWrite())
	require.ErrorIs(t, iter.Error(), tc.wantErr)
	require.ErrorIs(t, r.Finish().Err, tc.wantErr)
}

// TestIterFirstEmptyInput checks that an input without keys or errors still
// produces an empty compaction iterator.
func TestIterFirstEmptyInput(t *testing.T) {
	t.Parallel()
	pointIter, rangeDelIter, rangeKeyIter := makeInputIters(nil, nil, nil)
	iter := NewIter(inputErrorTestConfig(), pointIter, rangeDelIter, rangeKeyIter)
	require.Nil(t, iter.First())
	require.NoError(t, iter.Error())
	require.NoError(t, iter.Close())
}

// nextErrorIter fails at a selected advance during single-delete elision.
type nextErrorIter struct {
	base.InternalIterator
	remaining int
	err       error
}

func (i *nextErrorIter) Next() *base.InternalKV {
	i.remaining--
	if i.remaining == 0 {
		return nil
	}
	return i.InternalIterator.Next()
}

func (i *nextErrorIter) Error() error {
	if i.remaining == 0 {
		return i.err
	}
	return i.InternalIterator.Error()
}

// TestSingleDeleteElisionInputError checks both advances around a deleted SET.
func TestSingleDeleteElisionInputError(t *testing.T) {
	t.Parallel()
	cfg := inputErrorTestConfig()
	cfg.TombstoneElision = ElideTombstonesOutsideOf(nil)
	fault := errors.New("read failed during single-delete elision")
	for _, advance := range []int{1, 2} {
		points := base.NewFakeIter(base.DefaultComparer, []base.InternalKV{
			base.ParseInternalKV("a#2,SINGLEDEL:"),
			base.ParseInternalKV("a#1,SET:value"),
			base.ParseInternalKV("b#3,SET:other"),
		})
		input := &nextErrorIter{InternalIterator: points, remaining: advance, err: fault}
		iter := NewIter(cfg, input, nil, nil)
		var runnerCfg RunnerConfig
		runner := NewRunner(runnerCfg, iter)
		require.False(t, runner.MoreDataToWrite())
		require.ErrorIs(t, iter.Error(), fault)
		require.ErrorIs(t, runner.Finish().Err, fault)
	}
}
