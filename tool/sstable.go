// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package tool

import (
	"bytes"
	"context"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/spf13/cobra"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/cache"
	"github.com/quadrant-ch/pebble/v2/internal/errprint"
	"github.com/quadrant-ch/pebble/v2/internal/humanize"
	"github.com/quadrant-ch/pebble/v2/internal/keyspan"
	"github.com/quadrant-ch/pebble/v2/internal/rangedel"
	"github.com/quadrant-ch/pebble/v2/internal/sstableinternal"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// sstableT implements sstable-level tools, including both configuration state
// and the commands themselves.
type sstableT struct {
	Root       *cobra.Command
	Check      *cobra.Command
	Layout     *cobra.Command
	Properties *cobra.Command
	Scan       *cobra.Command
	Space      *cobra.Command

	// Configuration and state.
	opts      *pebble.Options
	comparers sstable.Comparers
	mergers   sstable.Mergers

	// Flags.
	fmtKey       keyFormatter
	fmtValue     valueFormatter
	start        key
	end          key
	filter       key
	count        int64
	verbose      bool
	blobModeLoad string
}

func newSSTable(
	opts *pebble.Options, comparers sstable.Comparers, mergers sstable.Mergers,
) *sstableT {
	s := &sstableT{
		opts:      opts,
		comparers: comparers,
		mergers:   mergers,
	}
	s.fmtKey.mustSetQuoted()
	s.fmtValue.mustSet("[%x]")

	s.Root = &cobra.Command{
		Use:   "sstable",
		Short: "sstable introspection tools",
	}
	s.Check = &cobra.Command{
		Use:   "check <sstables>",
		Short: "verify checksums and metadata",
		Long:  ``,
		Args:  cobra.MinimumNArgs(1),
		Run:   s.runCheck,
	}
	s.Layout = &cobra.Command{
		Use:   "layout <sstables>",
		Short: "print sstable block and record layout",
		Long: `
Print the layout for the sstables. The -v flag controls whether record layout
is displayed or omitted.
`,
		Args: cobra.MinimumNArgs(1),
		Run:  s.runLayout,
	}
	s.Properties = &cobra.Command{
		Use:   "properties <sstables>",
		Short: "print sstable properties",
		Long: `
Print the properties for the sstables. The -v flag controls whether the
properties are pretty-printed or displayed in a verbose/raw format.
`,
		Args: cobra.MinimumNArgs(1),
		Run:  s.runProperties,
	}
	s.Scan = &cobra.Command{
		Use:   "scan <sstables> [manifest-dir]",
		Short: "print sstable records",
		Long: `
Print the records in the sstables. The sstables are scanned in command line
order which means the records will be printed in that order. Raw range
tombstones are displayed interleaved with point records.
`,
		Args: cobra.MinimumNArgs(1),
		Run:  s.runScan,
	}
	s.Space = &cobra.Command{
		Use:   "space <sstables>",
		Short: "print filesystem space used",
		Long: `
Print the estimated space usage in the specified files for the
inclusive-inclusive range specified by --start and --end.
`,
		Args: cobra.MinimumNArgs(1),
		Run:  s.runSpace,
	}

	s.Root.AddCommand(s.Check, s.Layout, s.Properties, s.Scan, s.Space)
	s.Root.PersistentFlags().BoolVarP(&s.verbose, "verbose", "v", false, "verbose output")

	s.Check.Flags().Var(
		&s.fmtKey, "key", "key formatter")
	s.Layout.Flags().Var(
		&s.fmtKey, "key", "key formatter")
	s.Layout.Flags().Var(
		&s.fmtValue, "value", "value formatter")
	s.Scan.Flags().Var(
		&s.fmtKey, "key", "key formatter")
	s.Scan.Flags().Var(
		&s.fmtValue, "value", "value formatter")
	for _, cmd := range []*cobra.Command{s.Scan, s.Space} {
		cmd.Flags().Var(
			&s.start, "start", "start key for the range")
		cmd.Flags().Var(
			&s.end, "end", "end key for the range")
	}
	s.Scan.Flags().Var(
		&s.filter, "filter", "only output records with matching prefix or overlapping range tombstones")
	s.Scan.Flags().Int64Var(
		&s.count, "count", 0, "key count for scan (0 is unlimited)")
	s.Scan.Flags().StringVar(
		&s.blobModeLoad, "load-blobs-from", "", "relative path to a directory containing a manifest and "+
			"blob file to load values from")

	return s
}

func (s *sstableT) newReader(
	f vfs.File, cacheHandle *cache.Handle, fn string,
) (*sstable.Reader, error) {
	readable, err := objstorage.NewSimpleReadable(f)
	if err != nil {
		return nil, err
	}
	o := s.opts.MakeReaderOptions()
	o.Comparers = s.comparers
	o.Mergers = s.mergers
	o.CacheOpts = sstableinternal.CacheOptions{CacheHandle: cacheHandle}
	if cacheHandle != nil {
		_, fileNum, ok := base.ParseFilename(s.opts.FS, fn)
		if ok {
			o.CacheOpts.FileNum = fileNum
		}
	}
	reader, err := sstable.NewReader(context.Background(), readable, o)
	if err != nil {
		return nil, errors.CombineErrors(err, readable.Close())
	}
	return reader, nil
}

func (s *sstableT) runCheck(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	defer reportWriteError(stdout, stderr)
	s.foreachSstable(stderr, args, func(path string, r *sstable.Reader, props sstable.Properties) {
		stdout.Printf("%s\n", path)

		if err := r.ValidateBlockChecksums(); err != nil {
			stdout.Printf("  checksum validation failed: %s\n", err)
		}

		// Update the internal formatter if this comparator has one specified.
		s.fmtKey.setForComparer(props.ComparerName, s.comparers)
		s.fmtValue.setForComparer(props.ComparerName, s.comparers)

		iter, err := r.NewIter(sstable.NoTransforms, nil, nil, sstable.DebugHandlesBlobContext)
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}

		prefixIter, err := r.NewIter(sstable.NoTransforms, nil, nil, sstable.DebugHandlesBlobContext)
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}

		var lastKey base.InternalKey
		for kv := iter.First(); kv != nil; kv = iter.Next() {
			if base.InternalCompare(r.Comparer.Compare, lastKey, kv.K) >= 0 {
				stdout.Printf("WARNING: OUT OF ORDER KEYS!\n")
				if s.fmtKey.spec != formatNull {
					stdout.Printf("    %s >= %s\n",
						lastKey.Pretty(s.fmtKey.fn), kv.K.Pretty(s.fmtKey.fn))
				}
			}
			lastKey.Trailer = kv.K.Trailer
			lastKey.UserKey = append(lastKey.UserKey[:0], kv.K.UserKey...)

			n := r.Comparer.Split(kv.K.UserKey)
			prefix := kv.K.UserKey[:n]
			kv2 := prefixIter.SeekPrefixGE(prefix, kv.K.UserKey, base.SeekGEFlagsNone)
			if kv2 == nil {
				stdout.Printf("WARNING: PREFIX ITERATION FAILURE!\n")
				if s.fmtKey.spec != formatNull {
					stdout.Printf("    %s not found\n", kv.K.Pretty(s.fmtKey.fn))
				}
			}
		}

		if err := iter.Close(); err != nil {
			stdout.Printf("%s\n", err)
		}
		if err := prefixIter.Close(); err != nil {
			stdout.Printf("%s\n", err)
		}
	})
}

func (s *sstableT) runLayout(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	defer reportWriteError(stdout, stderr)
	s.foreachSstable(stderr, args, func(path string, r *sstable.Reader, props sstable.Properties) {
		// If the file is empty, print a message and return.
		stdout.Printf("%s\n", path)

		// Update the internal formatter if this comparator has one specified.
		s.fmtKey.setForComparer(props.ComparerName, s.comparers)
		s.fmtValue.setForComparer(props.ComparerName, s.comparers)

		l, err := r.Layout()
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}
		var fmtRecord func(key *base.InternalKey, value []byte) string
		if s.fmtKey.spec != formatNull || s.fmtValue.spec != formatNull {
			var buf bytes.Buffer
			fmtRecord = func(key *base.InternalKey, value []byte) string {
				buf.Reset()
				p := errprint.New(&buf)
				formatKeyValue(p, s.fmtKey, s.fmtValue, key, value)
				_ = p.Err() // Writes to buf cannot fail.
				return strings.TrimRight(buf.String(), "\n")
			}
		}
		stdout.Print(l.Describe(s.verbose, r, fmtRecord))
	})
}

func (s *sstableT) runProperties(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	defer reportWriteError(stdout, stderr)
	s.foreachSstable(stderr, args, func(path string, r *sstable.Reader, props sstable.Properties) {
		stdout.Printf("%s\n", path)

		if s.verbose {
			stdout.Printf("%s", props.String())
			return
		}

		stat, err := s.opts.FS.Stat(path)
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}

		formatNull := func(s string) string {
			switch s {
			case "", "nullptr":
				return "-"
			}
			return s
		}

		tw := newTablePrinter(stdout, 2)
		tw.Printf("format\t")
		format, err := r.TableFormat()
		if err != nil {
			tw.Printf("error when retrieving format %s\n", err)
		} else {
			tw.Printf("%s\n", format.String())
		}
		tw.Printf("size\t\n")
		tw.Printf("  file\t%s\n", humanize.Bytes.Int64(stat.Size()))
		tw.Printf("  data\t%s\n", humanize.Bytes.Uint64(props.DataSize))
		tw.Printf("    blocks\t%d\n", props.NumDataBlocks)
		tw.Printf("  index\t%s\n", humanize.Bytes.Uint64(props.IndexSize))
		tw.Printf("    blocks\t%d\n", 1+props.IndexPartitions)
		tw.Printf("    top-level\t%s\n", humanize.Bytes.Uint64(props.TopLevelIndexSize))
		tw.Printf("  filter\t%s\n", humanize.Bytes.Uint64(props.FilterSize))
		tw.Printf("  raw-key\t%s\n", humanize.Bytes.Uint64(props.RawKeySize))
		tw.Printf("  raw-value\t%s\n", humanize.Bytes.Uint64(props.RawValueSize))
		tw.Printf("  pinned-key\t%d\n", props.SnapshotPinnedKeySize)
		tw.Printf("  pinned-val\t%d\n", props.SnapshotPinnedValueSize)
		tw.Printf("  point-del-key-size\t%d\n", props.RawPointTombstoneKeySize)
		tw.Printf("  point-del-value-size\t%d\n", props.RawPointTombstoneValueSize)
		tw.Printf("records\t%d\n", props.NumEntries)
		tw.Printf("  set\t%d\n", props.NumEntries-
			(props.NumDeletions+props.NumMergeOperands))
		tw.Printf("  delete\t%d\n", props.NumPointDeletions())
		tw.Printf("  delete-sized\t%d\n", props.NumSizedDeletions)
		tw.Printf("  range-delete\t%d\n", props.NumRangeDeletions)
		tw.Printf("  range-key-set\t%d\n", props.NumRangeKeySets)
		tw.Printf("  range-key-unset\t%d\n", props.NumRangeKeyUnsets)
		tw.Printf("  range-key-delete\t%d\n", props.NumRangeKeyDels)
		tw.Printf("  merge\t%d\n", props.NumMergeOperands)
		tw.Printf("  pinned\t%d\n", props.SnapshotPinnedKeys)
		tw.Printf("index\t\n")
		tw.Printf("  key\t")
		tw.Printf("  value\t")
		tw.Printf("comparer\t%s\n", props.ComparerName)
		tw.Printf("key-schema\t%s\n", formatNull(props.KeySchemaName))
		tw.Printf("merger\t%s\n", formatNull(props.MergerName))
		tw.Printf("filter\t%s\n", formatNull(props.FilterFamily))
		tw.Printf("compression\t%s\n", props.CompressionName)
		if props.CompressionStats != "" {
			tw.Printf("compression stats\t%s\n", props.CompressionStats)
		}
		tw.Printf("user properties\t\n")
		tw.Printf("  collectors\t%s\n", props.PropertyCollectorNames)
		// Read UserProperties directly from reader.
		for _, key := range slices.Sorted(maps.Keys(r.UserProperties)) {
			tw.Printf("  %s\t%s\n", key, r.UserProperties[key])
		}
		tw.flush()
	})
}

func (s *sstableT) runScan(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	s.scan(stdout, stderr, args)
	if !reportWriteError(stdout, stderr) {
		os.Exit(1)
	}
}

// scan prints the records in the sstables at the given paths.
func (s *sstableT) scan(stdout, stderr *errprint.Printer, args []string) {
	var blobMappings *blobFileMappings
	if s.blobModeLoad != "" {
		manifests := findManifests(stderr, s.opts.FS, s.blobModeLoad)
		var err error
		blobMappings, err = newBlobFileMappings(stderr, s.opts.FS, s.blobModeLoad, manifests)
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}
		defer func() { _ = blobMappings.Close() }()
	}

	s.foreachSstable(stderr, args, func(path string, r *sstable.Reader, props sstable.Properties) {
		// Update the internal formatter if this comparator has one specified.
		s.fmtKey.setForComparer(props.ComparerName, s.comparers)
		s.fmtValue.setForComparer(props.ComparerName, s.comparers)

		// In filter-mode, we prefix ever line that is output with the sstable
		// filename.
		var prefix string
		if s.filter == nil {
			stdout.Printf("%s\n", path)
		} else {
			prefix = path + ": "
		}

		blobContext := sstable.DebugHandlesBlobContext
		if s.blobModeLoad != "" {
			// If the file number is unset, we are likely trying to read a
			// non numerically named file.
			if r.BlockReader().FileNum() == 0 {
				stderr.Printf("unset file in path %s\n", path)
				return
			}
			blobContext = blobMappings.LoadValueBlobContext(base.PhysicalTableFileNum(r.BlockReader().FileNum()))
		}
		iter, err := r.NewIter(sstable.NoTransforms, nil, s.end, blobContext)
		if err != nil {
			stderr.Printf("%s%s\n", prefix, err)
			return
		}
		iterCloser := base.CloseHelper(iter)
		defer func() { _ = iterCloser.Close() }()
		var kv *base.InternalKV
		if s.start == nil {
			kv = iter.First()
		} else {
			kv = iter.SeekGE(s.start, base.SeekGEFlagsNone)
		}

		// We configured sstable.Reader to return raw tombstones which requires a
		// bit more work here to put them in a form that can be iterated in
		// parallel with the point records.
		rangeDelIter, err := func() (keyspan.FragmentIterator, error) {
			iter, err := r.NewRawRangeDelIter(context.Background(), sstable.NoFragmentTransforms, sstable.NoReadEnv)
			if err != nil {
				return nil, err
			}
			if iter == nil {
				return keyspan.NewIter(r.Comparer.Compare, nil), nil
			}
			defer iter.Close()

			var tombstones []keyspan.Span
			t, err := iter.First()
			for ; t != nil; t, err = iter.Next() {
				if s.end != nil && r.Comparer.Compare(s.end, t.Start) <= 0 {
					// The range tombstone lies after the scan range.
					continue
				}
				if s.start != nil && r.Comparer.Compare(s.start, t.End) >= 0 {
					// The range tombstone lies before the scan range.
					continue
				}
				tombstones = append(tombstones, t.Clone())
			}
			if err != nil {
				return nil, err
			}

			slices.SortFunc(tombstones, func(a, b keyspan.Span) int {
				return r.Comparer.Compare(a.Start, b.Start)
			})
			return keyspan.NewIter(r.Comparer.Compare, tombstones), nil
		}()
		if err != nil {
			stdout.Printf("%s%s\n", prefix, err)
			return
		}

		defer rangeDelIter.Close()
		rangeDel, err := rangeDelIter.First()
		if err != nil {
			stdout.Printf("%s%s\n", prefix, err)
			return
		}
		count := s.count

		var lastKey base.InternalKey
		for kv != nil || rangeDel != nil {
			if kv != nil && (rangeDel == nil || r.Comparer.Compare(kv.K.UserKey, rangeDel.Start) < 0) {
				// The filter specifies a prefix of the key.
				//
				// TODO(peter): Is using prefix comparison like this kosher for all
				// comparers? Probably not, but it is for common ones such as the
				// Pebble default and CockroachDB's comparer.
				if s.filter == nil || bytes.HasPrefix(kv.K.UserKey, s.filter) {
					stdout.Print(prefix)
					v, _, err := kv.Value(nil)
					if err != nil {
						stdout.Printf("%s%s\n", prefix, err)
						return
					}
					formatKeyValue(stdout, s.fmtKey, s.fmtValue, &kv.K, v)
				}
				if base.InternalCompare(r.Comparer.Compare, lastKey, kv.K) >= 0 {
					stdout.Printf("%s    WARNING: OUT OF ORDER KEYS!\n", prefix)
				}
				lastKey.Trailer = kv.K.Trailer
				lastKey.UserKey = append(lastKey.UserKey[:0], kv.K.UserKey...)
				kv = iter.Next()
			} else {
				// If a filter is specified, we want to output any range tombstone
				// which overlaps the prefix. The comparison on the start key is
				// somewhat complex. Consider the tombstone [aaa,ccc). We want to
				// output this tombstone if filter is "aa", and if it "bbb".
				if s.filter == nil ||
					((r.Comparer.Compare(s.filter, rangeDel.Start) >= 0 ||
						bytes.HasPrefix(rangeDel.Start, s.filter)) &&
						r.Comparer.Compare(s.filter, rangeDel.End) < 0) {
					stdout.Print(prefix)
					if err := rangedel.Encode(*rangeDel, func(k base.InternalKey, v []byte) error {
						formatKeyValue(stdout, s.fmtKey, s.fmtValue, &k, v)
						return nil
					}); err != nil {
						stdout.Printf("%s\n", err)
						exitFailure(stdout, stderr)
					}
				}
				rangeDel, err = rangeDelIter.Next()
				if err != nil {
					stdout.Printf("%s\n", err)
					exitFailure(stdout, stderr)
				}
			}

			if count > 0 {
				count--
				if count == 0 {
					break
				}
			}
		}

		// Handle range keys.
		rkIter, err := r.NewRawRangeKeyIter(context.Background(), sstable.NoFragmentTransforms, sstable.NoReadEnv)
		if err != nil {
			stdout.Printf("%s\n", err)
			exitFailure(stdout, stderr)
		}
		if rkIter != nil {
			defer rkIter.Close()
			var span *keyspan.Span
			var err error
			if s.start == nil {
				span, err = rkIter.First()
			} else {
				span, err = rkIter.SeekGE(s.start)
			}
			for ; span != nil; span, err = rkIter.Next() {
				// By default, emit the key, unless there is a filter.
				emit := s.filter == nil
				// Skip spans that start after the end key (if provided). End keys are
				// exclusive, e.g. [a, b), so we consider the interval [b, +inf).
				if s.end != nil && r.Comparer.Compare(span.Start, s.end) >= 0 {
					emit = false
				}
				// Filters override the provided start / end bounds, if provided.
				if s.filter != nil && bytes.HasPrefix(span.Start, s.filter) {
					// In filter mode, each line is prefixed with the filename.
					stdout.Print(prefix)
					emit = true
				}
				if emit {
					formatSpan(stdout, s.fmtKey, s.fmtValue, span)
				}
			}
			if err != nil {
				stdout.Printf("%s\n", err)
				exitFailure(stdout, stderr)
			}
		}

		if err := iterCloser.Close(); err != nil {
			stdout.Printf("%s\n", err)
		}
	})
}

func (s *sstableT) runSpace(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	defer reportWriteError(stdout, stderr)
	s.foreachSstable(stderr, args, func(path string, r *sstable.Reader, _ sstable.Properties) {
		usage, err := r.EstimateDiskUsage(s.start, s.end, sstable.NoReadEnv, sstable.NoTransforms)
		if err != nil {
			stderr.Printf("%s\n", err)
			return
		}
		stdout.Printf("%s: %d\n", path, usage)
	})
}

// foreachSstable opens each sstable specified in the args (if an arg is a
// directory, it is walked for sstable files) and calls the given function.
func (s *sstableT) foreachSstable(
	stderr *errprint.Printer,
	args []string,
	fn func(path string, r *sstable.Reader, props sstable.Properties),
) {
	processFileFn := func(path string, r *sstable.Reader) error {
		props, err := r.ReadPropertiesBlock(context.Background(), nil /* buffer pool */)
		if err != nil {
			return err
		}
		fn(path, r, props)
		return nil
	}
	closeReaderFn := func(r *sstable.Reader) error {
		return r.Close()
	}
	processFiles(stderr, s.opts.FS, args, []string{".sst", ".ldb"}, s.newReader, closeReaderFn, processFileFn)
}
