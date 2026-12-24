// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package wal

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode"

	"github.com/cockroachdb/crlib/crstrings"
	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/batchrepr"
	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/datadrivenutil"
	"github.com/quadrant-ch/pebble/v2/record"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/vfstest"
)

// TestList runs data-driven tests of listing the logs in a set of directories.
func TestList(t *testing.T) {
	var buf bytes.Buffer
	filesystems := map[string]*vfs.MemFS{}
	getFS := func(name string) *vfs.MemFS {
		if _, ok := filesystems[name]; !ok {
			filesystems[name] = vfs.NewMem()
		}
		return filesystems[name]
	}

	datadriven.RunTest(t, "testdata/list", func(t *testing.T, td *datadriven.TestData) string {
		buf.Reset()
		switch td.Cmd {
		case "list":
			dirs := make([]Dir, 0, len(td.CmdArgs))
			for _, arg := range td.CmdArgs {
				var dirname string
				if len(arg.Vals) > 1 {
					dirname = arg.Vals[1]
				}
				dirs = append(dirs, Dir{
					FS:      getFS(arg.Vals[0]),
					Dirname: dirname,
				})
			}
			logs, err := Scan(dirs...)
			if err != nil {
				return err.Error()
			}
			for i := range logs {
				fmt.Fprintln(&buf, logs[i].String())
			}
			return buf.String()
		case "reset":
			clear(filesystems)
			return ""
		case "touch":
			for l := range crstrings.LinesSeq(td.Input) {
				if l == "" {
					continue
				}
				fields := strings.Fields(l)
				fsName := fields[0]
				filename := fields[1]

				fs := getFS(fsName)
				require.NoError(t, fs.MkdirAll(fs.PathDir(filename), os.ModePerm))
				f, err := fs.Create(filename, vfs.WriteCategoryUnspecified)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			}

			// Sort the filesystem names for determinism.
			var names []string
			for name := range filesystems {
				names = append(names, name)
			}
			slices.Sort(names)
			for _, name := range names {
				fmt.Fprintf(&buf, "%s:\n", name)
				fmt.Fprint(&buf, filesystems[name].String())
			}
			return buf.String()
		default:
			return fmt.Sprintf("unrecognized command %q", td.Cmd)
		}
	})
}

// TestReader tests the virtual WAL reader that merges across multiple physical
// log files.
func TestReader(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rng := rand.New(rand.NewPCG(1, 1))
	var buf bytes.Buffer
	var fs vfs.FS
	var memFS *vfs.MemFS
	setFS := func(mem *vfs.MemFS) {
		memFS = mem
		fs = vfs.WithLogging(mem, func(format string, args ...any) {
			s := fmt.Sprintf("# "+format, args...)
			fmt.Fprintln(&buf, strings.TrimRightFunc(s, unicode.IsSpace))
		})
	}
	setFS(vfs.NewCrashableMem())
	datadriven.RunTest(t, "testdata/reader", func(t *testing.T, td *datadriven.TestData) string {
		buf.Reset()
		switch td.Cmd {
		case "define":
			var logNum uint64
			var index int64
			var recycleFilename string
			td.ScanArgs(t, "logNum", &logNum)
			td.MaybeScanArgs(t, "logNameIndex", &index)
			td.MaybeScanArgs(t, "recycleFilename", &recycleFilename)

			filename := makeLogFilename(NumWAL(logNum), LogNameIndex(index))
			var f vfs.File
			var err error
			if recycleFilename != "" {
				f, err = fs.ReuseForWrite(recycleFilename, filename, vfs.WriteCategoryUnspecified)
				require.NoError(t, err)
				fmt.Fprintf(&buf, "recycled %q as %q\n", recycleFilename, filename)
			} else {
				f, err = fs.Create(filename, vfs.WriteCategoryUnspecified)
				require.NoError(t, err)
				fmt.Fprintf(&buf, "created %q\n", filename)
			}
			dir, err := fs.OpenDir("")
			require.NoError(t, err)
			require.NoError(t, dir.Sync())
			require.NoError(t, dir.Close())
			w := record.NewLogWriter(f, base.DiskFileNum(logNum), record.LogWriterConfig{
				WriteWALSyncOffsets: func() bool { return false },
			})

			lines := datadrivenutil.Lines(td.Input)
			var offset int64
			for len(lines) > 0 {
				fields := lines.Next().Fields()
				switch fields[0] {
				case "batch":
					// Fake a batch of the provided size.
					size := fields.MustKeyValue("size").Int()
					repr := make([]byte, size)
					var seq uint64
					if len(repr) >= batchrepr.HeaderLen {
						count := uint32(fields.MustKeyValue("count").Uint64())
						seq = fields.MustKeyValue("seq").Uint64()
						for i := range repr[batchrepr.HeaderLen:] {
							repr[i] = byte(rng.Uint32())
						}
						batchrepr.SetSeqNum(repr, base.SeqNum(seq))
						batchrepr.SetCount(repr, count)
					}

					var tailOffset int64
					if fields.HasValue("sync") {
						var wg sync.WaitGroup
						var writeErr, syncErr error
						wg.Add(1)
						tailOffset, writeErr = w.SyncRecord(repr, &wg, &syncErr)
						if writeErr != nil {
							return writeErr.Error()
						}
						wg.Wait()
						if syncErr != nil {
							return syncErr.Error()
						}
					} else {
						var writeErr error
						tailOffset, writeErr = w.WriteRecord(repr)
						if writeErr != nil {
							return writeErr.Error()
						}
					}

					fmt.Fprintf(&buf, "%d..%d: batch #%d\n", offset, tailOffset, seq)
					offset = tailOffset
				case "write-garbage":
					size := fields.MustKeyValue("size").Int()
					garbage := make([]byte, size)
					for i := range garbage {
						garbage[i] = byte(rng.Uint32())
					}
					_, err := f.Write(garbage)
					require.NoError(t, err)
					if fields.HasValue("sync") {
						require.NoError(t, f.Sync())
					}

					fmt.Fprintf(&buf, "%d..%d: write-garbage\n", offset, offset+int64(size))
				case "corrupt-tail":
					length := int64(fields.MustKeyValue("len").Int())
					garbage := make([]byte, length)
					for i := range garbage {
						garbage[i] = byte(rng.Uint32())
					}
					_, err := f.WriteAt(garbage, offset-length)
					require.NoError(t, err)

					fmt.Fprintf(&buf, "%d..%d: corrupt-tail\n", offset-length, offset)
				default:
					t.Fatalf("unrecognized command %q", fields[0])
				}
			}
			if td.HasArg("close-unclean") {
				crashFS := memFS.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
				require.NoError(t, w.Close())
				setFS(crashFS)
			} else {
				require.NoError(t, w.Close())
			}
			return buf.String()
		case "copy":
			var logNum uint64
			var copyDir string
			var visibleSeqNum uint64
			td.ScanArgs(t, "logNum", &logNum)
			td.ScanArgs(t, "copyDir", &copyDir)
			td.ScanArgs(t, "visibleSeqNum", &visibleSeqNum)
			// written is the record-boundary limit the live store had reached
			// when the snapshot was taken, as the checkpoint passes it. The most
			// recent log, which can have a crash-torn tail beyond the boundary,
			// is copied with its boundary; an older log, which must close
			// cleanly, is copied with -1 (the default).
			written := int64(-1)
			td.MaybeScanArgs(t, "written", &written)
			logs, err := Scan(Dir{FS: fs})
			require.NoError(t, err)
			log, ok := logs.Get(NumWAL(logNum))
			if !ok {
				return fmt.Sprintf("log with logNum %d not found", logNum)
			}
			require.NoError(t, fs.MkdirAll(copyDir, os.ModePerm))
			cfg := record.LogWriterConfig{
				WriteWALSyncOffsets: func() bool { return false },
			}
			err = Copy(fs, copyDir, log, written, base.SeqNum(visibleSeqNum), cfg)
			if err != nil {
				return err.Error()
			}
			return buf.String()
		case "read":
			var logNum uint64
			var forceLogNameIndexes []uint64
			dirname := ""
			td.ScanArgs(t, "logNum", &logNum)
			td.MaybeScanArgs(t, "forceLogNameIndexes", &forceLogNameIndexes)
			td.MaybeScanArgs(t, "dirname", &dirname)
			logs, err := Scan(Dir{Dirname: dirname, FS: fs})
			require.NoError(t, err)
			log, ok := logs.Get(NumWAL(logNum))
			if !ok {
				return fmt.Sprintf("log with logNum %d not found", logNum)
			}

			segments := log.segments
			// If forceLogNameIndexes is provided, pretend we found some
			// additional segments. This can be used to exercise the case where
			// opening the next physical segment file fails.
			if len(forceLogNameIndexes) > 0 {
				for _, li := range forceLogNameIndexes {
					j, found := slices.BinarySearchFunc(segments, LogNameIndex(li), func(s segment, li LogNameIndex) int {
						return cmp.Compare(s.logNameIndex, li)
					})
					require.False(t, found)
					segments = slices.Insert(segments, j, segment{logNameIndex: LogNameIndex(li), dir: Dir{FS: fs}})
				}
			}
			ll := LogicalLog{Num: log.Num, segments: segments}
			r := ll.OpenForRead()
			for {
				rr, off, err := r.NextRecord()
				fmt.Fprintf(&buf, "r.NextRecord() = (rr, %s, %v)\n", off, err)
				if err != nil {
					break
				}
				b, err := io.ReadAll(rr)
				fmt.Fprintf(&buf, "  io.ReadAll(rr) = (\"")
				if len(b) < 32 {
					fmt.Fprintf(&buf, "%x", b)
				} else {
					fmt.Fprintf(&buf, "%x... <%d-byte record>", b[:32], len(b))
				}
				fmt.Fprintf(&buf, "\", %v)\n", err)
				if h, ok := batchrepr.ReadHeader(b); !ok {
					fmt.Fprintln(&buf, "  failed to parse batch header")
				} else {
					fmt.Fprintf(&buf, "  BatchHeader: %s\n", h)
				}
			}
			if err := r.Close(); err != nil {
				fmt.Fprintf(&buf, "r.Close() = %q", err)
			}
			return buf.String()
		default:
			return fmt.Sprintf("unrecognized command %q", td.Cmd)
		}
	})
}

// TestCopyClosesWriterOnError verifies that wal.Copy closes the destination
// file even when copying fails due to a corrupt WAL. This is a regression
// test for https://github.com/cockroachdb/cockroach/issues/164128 where Copy
// would leak the destination file handle on error.
func TestCopyClosesWriterOnError(t *testing.T) {
	defer leaktest.AfterTest(t)()

	memFS := vfs.NewMem()
	fs, dumpOpenFiles := vfstest.WithOpenFileTracking(memFS)

	// Write a WAL containing a record shorter than batchrepr.HeaderLen.
	// The record will decode successfully at the record layer (valid
	// chunk and checksum), but virtualWALReader.nextRecord will fail
	// to parse the batch header, returning a CorruptionError that is
	// not io.EOF or ErrUnexpectedEOF.
	const logNum = 1
	filename := makeLogFilename(NumWAL(logNum), 0)
	f, err := fs.Create(filename, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := record.NewLogWriter(f, base.DiskFileNum(logNum), record.LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})
	// Write a record that is too short to contain a valid batch header.
	_, err = w.WriteRecord([]byte("short"))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	// Copy should fail.
	logs, err := Scan(Dir{FS: fs})
	require.NoError(t, err)
	ll, ok := logs.Get(NumWAL(logNum))
	require.True(t, ok)
	copyDir := "copy"
	require.NoError(t, fs.MkdirAll(copyDir, os.ModePerm))
	err = Copy(fs, copyDir, ll, -1, base.SeqNum(100), record.LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})
	require.Error(t, err)
	t.Logf("Copy error (expected): %v", err)

	// Verify that no files are leaked.
	var buf bytes.Buffer
	dumpOpenFiles(&buf)
	if buf.Len() > 0 {
		t.Fatalf("leaked open files after Copy error:\n%s", buf.String())
	}
}

// TestCopyLimitInsideARecordIsRefused shows, without any timing, why a
// checkpoint must take its copy limit at a record boundary. A healthy log holds
// one record that crosses a block: its first chunk fills block 0 and its tail
// continues in block 1. The block boundary at blockSize lies inside the record.
//
// Copied with the limit at that inside boundary -- the flushed length a writer
// can be at while a record is only half on disk, which is what a checkpoint
// read without the record boundary could pass -- the copy must be refused,
// because the record has no end before the limit. Copied with the limit at the
// record's own boundary, the copy must succeed and read back whole. The repair
// makes the checkpoint pass the second limit, never the first.
func TestCopyLimitInsideARecordIsRefused(t *testing.T) {
	const blockSize = 32 << 10
	fs := vfs.NewMem()
	const logNum = 1
	filename := makeLogFilename(NumWAL(logNum), 0)
	f, err := fs.Create(filename, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := record.NewLogWriter(f, base.DiskFileNum(logNum), record.LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})
	// A batch larger than a block, so its first chunk fills block 0 and its tail
	// continues into block 1. The block boundary at blockSize is inside it.
	repr := make([]byte, blockSize+4096)
	batchrepr.SetSeqNum(repr, base.SeqNum(10))
	batchrepr.SetCount(repr, 1)
	var wg sync.WaitGroup
	var syncErr error
	wg.Add(1)
	boundary, err := w.SyncRecord(repr, &wg, &syncErr)
	require.NoError(t, err)
	wg.Wait()
	require.NoError(t, syncErr)
	require.NoError(t, w.Close())
	require.Greater(t, boundary, int64(blockSize), "the record must cross a block")

	logs, err := Scan(Dir{FS: fs})
	require.NoError(t, err)
	ll, ok := logs.Get(NumWAL(logNum))
	require.True(t, ok)
	cfg := record.LogWriterConfig{WriteWALSyncOffsets: func() bool { return false }}

	// A limit inside the record: the copy is refused, it must not report success
	// with a short log that drops the record.
	require.NoError(t, fs.MkdirAll("inside", os.ModePerm))
	err = Copy(fs, "inside", ll, int64(blockSize), base.SeqNum(100), cfg)
	require.Error(t, err, "a copy cut inside a record must be refused")

	// A limit at the record boundary: the copy succeeds and reads back whole.
	require.NoError(t, fs.MkdirAll("boundary", os.ModePerm))
	err = Copy(fs, "boundary", ll, boundary, base.SeqNum(100), cfg)
	require.NoError(t, err)
	copied, err := Scan(Dir{Dirname: "boundary", FS: fs})
	require.NoError(t, err)
	cl, ok := copied.Get(NumWAL(logNum))
	require.True(t, ok)
	r := cl.OpenForRead()
	defer func() { require.NoError(t, r.Close()) }()
	rr, _, err := r.NextRecord()
	require.NoError(t, err)
	got, err := io.ReadAll(rr)
	require.NoError(t, err)
	require.Equal(t, len(repr), len(got), "the copied record must be whole")
	_, _, err = r.NextRecord()
	require.ErrorIs(t, err, io.EOF, "the copy holds exactly one record")
}
