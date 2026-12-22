// Copyright 2022 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package pebble

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/blobtest"
	"github.com/quadrant-ch/pebble/v2/internal/testkeys"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// TestExternalIterator runs data-driven tests of iterators over external
// sstables.
func TestExternalIterator(t *testing.T) {
	defer leaktest.AfterTest(t)()
	mem := vfs.NewMem()
	o := &Options{
		FS:                 mem,
		FormatMajorVersion: internalFormatNewest,
		Comparer:           testkeys.Comparer,
	}
	o.randomizeForTesting(t)
	o.EnsureDefaults()
	d, err := Open("", o)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	var bv blobtest.Values

	getOptsAndFiles := func(td *datadriven.TestData) (opts IterOptions, files [][]objstorage.ReadableFile) {
		opts = IterOptions{KeyTypes: IterKeyTypePointsAndRanges}
		for _, arg := range td.CmdArgs {
			switch arg.Key {
			case "mask-suffix":
				opts.RangeKeyMasking.Suffix = []byte(arg.Vals[0])
			case "lower":
				opts.LowerBound = []byte(arg.Vals[0])
			case "upper":
				opts.UpperBound = []byte(arg.Vals[0])
			case "files":
				for _, v := range arg.Vals {
					f, err := mem.Open(v)
					require.NoError(t, err)
					files = append(files, []objstorage.ReadableFile{f})
				}
			}
		}
		return opts, files
	}

	datadriven.RunTest(t, "testdata/external_iterator", func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "reset":
			mem = vfs.NewMem()
			return ""
		case "build":
			if err := runBuildCmd(td, d, mem, withBlobValues(&bv)); err != nil {
				return err.Error()
			}
			return ""
		case "iter-init-error":
			opts, files := getOptsAndFiles(td)
			testExternalIteratorInitError(t, o, &opts, files)
			return ""
		case "iter":
			opts, files := getOptsAndFiles(td)
			it, err := NewExternalIter(o, &opts, files)
			if err != nil {
				return "error: " + err.Error()
			}
			return runIterCmd(td, it, true /* close iter */)
		default:
			return "unknown command: " + td.Cmd
		}
	})
}

// testExternalIteratorInitError tests error handling paths inside
// NewExternalIter by injecting errors when reading files.
//
// See github.com/cockroachdb/cockroach/issues/141606 where an error during
// initialization caused NewExternalIter to panic.
func testExternalIteratorInitError(
	t *testing.T, o *Options, iterOpts *IterOptions, files [][]objstorage.ReadableFile,
) {
	files = slices.Clone(files)
	for i := range files {
		files[i] = slices.Clone(files[i])
		for j := range files[i] {
			files[i][j] = &flakyFile{ReadableFile: files[i][j]}
		}
	}

	for range 100 {
		it, err := NewExternalIter(o, iterOpts, files)
		if err != nil {
			require.Contains(t, err.Error(), "flaky file")
		} else {
			_ = it.Close()
		}
	}
}

type flakyFile struct {
	objstorage.ReadableFile
}

func (ff *flakyFile) ReadAt(p []byte, off int64) (n int, err error) {
	if rand.IntN(10) == 0 {
		return 0, errors.New("flaky file")
	}
	return ff.ReadableFile.ReadAt(p, off)
}

func (ff *flakyFile) Close() error { return nil }

// openExternalTable writes a table with fn and opens it for an external iterator.
func openExternalTable(
	t *testing.T, opts *Options, name string, format sstable.TableFormat, fn func(w *sstable.Writer),
) objstorage.ReadableFile {
	t.Helper()
	f, err := opts.FS.Create(name, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), opts.MakeWriterOptions(6, format))
	fn(w)
	require.NoError(t, w.Close())
	r, err := opts.FS.Open(name)
	require.NoError(t, err)
	return r
}

// TestEmptyExternalTable checks that a table without keys can be read through
// an external iterator and ingested in every table format that a store accepts.
func TestEmptyExternalTable(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for format := internalFormatNewest.MinTableFormat(); format <= internalFormatNewest.MaxTableFormat(); format++ {
		t.Run(format.String(), func(t *testing.T) {
			opts := &Options{FS: vfs.NewMem(), FormatMajorVersion: internalFormatNewest}
			opts.EnsureDefaults()
			file := openExternalTable(t, opts, "empty", format, func(*sstable.Writer) {})
			it, err := NewExternalIter(opts, &IterOptions{}, [][]objstorage.ReadableFile{{file}})
			require.NoError(t, err)
			// Repeat the calls, because each one leaves the iterator exhausted.
			for range 2 {
				for _, valid := range []func() bool{
					func() bool { return it.SeekGE([]byte("a")) },
					func() bool { return it.SeekLT([]byte("a")) },
					it.First,
					it.Last,
				} {
					require.False(t, valid())
					// Check at once, because the next call clears the error.
					require.NoError(t, it.Error())
				}
			}
			require.NoError(t, it.Close())

			d, err := Open("db", opts)
			require.NoError(t, err)
			require.NoError(t, d.Ingest(t.Context(), []string{"empty"}))
			require.Empty(t, readKeys(t, d))
			require.NoError(t, d.Close())
		})
	}
}

// TestExternalIteratorSyntheticSeqNums checks that the point keys and range
// deletions of an external table get the same sequence number, and that earlier
// tables get higher ones.
func TestExternalIteratorSyntheticSeqNums(t *testing.T) {
	defer leaktest.AfterTest(t)()

	for _, format := range []sstable.TableFormat{sstable.TableFormatPebblev2, sstable.TableFormatMax} {
		t.Run(format.String(), func(t *testing.T) {
			opts := &Options{FS: vfs.NewMem()}
			opts.EnsureDefaults()
			const tables = 3
			layers := make([][]objstorage.ReadableFile, tables)
			for i := range layers {
				layers[i] = []objstorage.ReadableFile{
					openExternalTable(t, opts, fmt.Sprintf("table%d", i), format, func(w *sstable.Writer) {
						require.NoError(t, w.Set([]byte("a"), []byte("v")))
						require.NoError(t, w.DeleteRange([]byte("b"), []byte("c")))
					}),
				}
			}
			it, err := NewExternalIter(opts, &IterOptions{}, layers)
			require.NoError(t, err)
			defer func() { require.NoError(t, it.Close()) }()

			m, ok := it.pointIter.(*mergingIter)
			require.True(t, ok)
			require.Len(t, m.levels, tables)
			for i := range m.levels {
				want := base.SeqNum(tables - i)
				kv := m.levels[i].iter.First()
				require.NotNil(t, kv)
				require.Equal(t, want, kv.SeqNum(), "point key of table %d", i)
				span, err := m.levels[i].rangeDelIter.First()
				require.NoError(t, err)
				require.NotNil(t, span)
				require.Equal(t, want, span.LargestSeqNum(), "range deletion of table %d", i)
			}
		})
	}
}

// BenchmarkExternalIter_NonOverlapping_Scan measures the performance of
// scanning non-overlapping external sstables.
func BenchmarkExternalIter_NonOverlapping_Scan(b *testing.B) {
	ks := testkeys.Alpha(6)
	opts := &Options{Comparer: testkeys.Comparer}
	opts.EnsureDefaults()
	iterOpts := &IterOptions{
		KeyTypes: IterKeyTypePointsAndRanges,
	}
	writeOpts := opts.MakeWriterOptions(6, sstable.TableFormatPebblev2)
	var valBuf [512]byte

	for _, keyCount := range []int{100, 10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", keyCount), func(b *testing.B) {
			for _, fileCount := range []int{1, 10, 100} {
				b.Run(fmt.Sprintf("files=%d", fileCount), func(b *testing.B) {
					prng := rand.New(rand.NewPCG(0, 0))

					var fs vfs.FS = vfs.NewMem()
					filenames := make([]string, fileCount)
					var keys [][]byte

					for i := range fileCount {
						filename := fmt.Sprintf("%03d.sst", i)
						wf, err := fs.Create(filename, vfs.WriteCategoryUnspecified)
						require.NoError(b, err)
						w := sstable.NewWriter(objstorageprovider.NewFileWritable(wf), writeOpts)
						for range keyCount / fileCount {
							key := testkeys.Key(ks, uint64(len(keys)))
							keys = append(keys, key)
							for i := range valBuf {
								valBuf[i] = byte(prng.Uint32())
							}
							require.NoError(b, err)
							require.NoError(b, w.Set(key, valBuf[:]))
						}
						require.NoError(b, w.Close())
						filenames[i] = filename
					}

					b.ResetTimer()
					for range b.N {
						func() {
							files := make([][]objstorage.ReadableFile, fileCount)
							for i := range fileCount {
								f, err := fs.Open(filenames[i])
								require.NoError(b, err)
								files[i] = []objstorage.ReadableFile{f}
							}

							it, err := NewExternalIter(opts, iterOpts, files)
							require.NoError(b, err)
							defer func() { _ = it.Close() }()

							k := 0
							for valid := it.First(); valid; valid = it.NextPrefix() {
								if !bytes.Equal(it.Key(), keys[k]) {
									b.Fatalf("expected key %q, found %q", keys[k+1], it.Key())
								}
								k++
							}
							if k != len(keys) {
								b.Fatalf("k=%d, expected %d\n", k, len(keys))
							}
						}()
					}
				})
			}
		})
	}
}
