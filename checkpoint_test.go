// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package pebble

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/errors/oserror"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider"
	"github.com/quadrant-ch/pebble/v2/objstorage/remote"
	"github.com/quadrant-ch/pebble/v2/sstable"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
	"github.com/quadrant-ch/pebble/v2/wal"
)

func testCheckpointImpl(t *testing.T, ddFile string, createOnShared bool) {
	dbs := make(map[string]*DB)
	defer func() {
		for _, db := range dbs {
			if db.closed.Load() == nil {
				require.NoError(t, db.Close())
			}
		}
	}()

	mem := vfs.NewMem()
	var memLog base.InMemLogger
	remoteMem := remote.NewInMem()
	makeOptions := func() *Options {
		opts := &Options{
			FS:                          vfs.WithLogging(mem, memLog.Infof),
			FormatMajorVersion:          internalFormatNewest,
			L0CompactionThreshold:       10,
			DisableAutomaticCompactions: true,
			Logger:                      testutils.Logger{T: t},
		}
		opts.RemoteStorage = remote.MakeSimpleFactory(map[remote.Locator]remote.Storage{
			remote.MakeLocator(""): remoteMem,
		})
		if createOnShared {
			opts.CreateOnShared = remote.CreateOnSharedAll
		}
		opts.DisableTableStats = true
		opts.private.testingAlwaysWaitForCleanup = true
		// The testdata captures file open patterns that match the V1 iterator
		// stack. TODO(radu): port to V2.
		opts.IteratorStack = IteratorStackV1
		return opts
	}

	datadriven.RunTest(t, ddFile, func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "batch":
			if len(td.CmdArgs) != 1 {
				return "batch <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			b := d.NewBatch()
			if err := runBatchDefineCmd(td, b); err != nil {
				return err.Error()
			}
			if err := b.Commit(Sync); err != nil {
				return err.Error()
			}
			return memLog.String()

		case "checkpoint":
			if len(td.CmdArgs) < 2 {
				return "checkpoint <db> <dir> [restrict=(start-end, ...)]"
			}
			var opts []CheckpointOption
			if len(td.CmdArgs) == 3 {
				var spans []CheckpointSpan
				for _, v := range td.CmdArgs[2].Vals {
					splits := strings.SplitN(v, "-", 2)
					if len(splits) != 2 {
						return fmt.Sprintf("invalid restrict range %q", v)
					}
					spans = append(spans, CheckpointSpan{
						Start: []byte(splits[0]),
						End:   []byte(splits[1]),
					})
				}
				opts = append(opts, WithRestrictToSpans(spans))
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Checkpoint(td.CmdArgs[1].String(), opts...); err != nil {
				return err.Error()
			}
			if td.HasArg("nondeterministic") {
				memLog.Reset()
				return ""
			}
			return memLog.String()

		case "ingest-and-excise":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			if err := runIngestAndExciseCmd(td, d); err != nil {
				return err.Error()
			}
			return ""

		case "build":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			if err := runBuildCmd(td, d, mem); err != nil {
				return err.Error()
			}
			return ""

		case "lsm":
			d := dbs[td.CmdArgs[0].String()]

			// Hacky but the command doesn't expect a db string. Get rid of it.
			td.CmdArgs = td.CmdArgs[1:]
			return runLSMCmd(td, d)

		case "compact":
			if len(td.CmdArgs) != 1 {
				return "compact <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Compact(context.Background(), nil, []byte("\xff"), false); err != nil {
				return err.Error()
			}
			d.TestOnlyWaitForCleaning()
			return memLog.String()

		case "print-backing":
			// Print the virtual backings in the version. Used to test whether the
			// checkpoint removed the backings correctly.
			if len(td.CmdArgs) != 1 {
				return "print-backing <db>"
			}
			d := dbs[td.CmdArgs[0].String()]
			d.mu.Lock()
			d.mu.versions.logLock()
			fileNums := d.mu.versions.latest.virtualBackings.DiskFileNums()
			d.mu.versions.logUnlock()
			d.mu.Unlock()

			var buf bytes.Buffer
			for _, f := range fileNums {
				buf.WriteString(f.String() + "\n")
			}
			return buf.String()

		case "close":
			if len(td.CmdArgs) != 1 {
				return "close <db>"
			}
			d := dbs[td.CmdArgs[0].String()]
			require.NoError(t, d.Close())
			return ""

		case "flush":
			if len(td.CmdArgs) != 1 {
				return "flush <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			if err := d.Flush(); err != nil {
				return err.Error()
			}
			return memLog.String()

		case "list":
			if len(td.CmdArgs) != 1 {
				return "list <dir>"
			}
			paths, err := mem.List(td.CmdArgs[0].String())
			if err != nil {
				return err.Error()
			}
			sort.Strings(paths)
			return strings.Join(paths, "\n") + "\n"

		case "open":
			if len(td.CmdArgs) < 1 {
				return "open <dir> [readonly]"
			}
			opts := makeOptions()
			require.NoError(t, parseDBOptionsArgs(opts, td.CmdArgs[1:]))

			memLog.Reset()
			dir := td.CmdArgs[0].String()
			if _, ok := dbs[dir]; ok {
				require.NoError(t, dbs[dir].Close())
				dbs[dir] = nil
			}

			d, err := Open(dir, opts)
			if err != nil {
				return err.Error()
			}
			dbs[dir] = d
			if len(dbs) == 1 && createOnShared {
				// This is the first db. Set a creator ID.
				if err := d.SetCreatorID(1); err != nil {
					return err.Error()
				}
			}
			waitForCompactionsAndTableStats(d)

			if td.HasArg("nondeterministic") {
				memLog.Reset()
				return ""
			}
			return memLog.String()

		case "scan":
			if len(td.CmdArgs) != 1 {
				return "scan <db>"
			}
			memLog.Reset()
			d := dbs[td.CmdArgs[0].String()]
			iter, _ := d.NewIter(nil)
			for valid := iter.First(); valid; valid = iter.Next() {
				memLog.Infof("%s %s", iter.Key(), iter.Value())
			}
			memLog.Infof(".")
			if err := iter.Close(); err != nil {
				memLog.Infof("%v\n", err)
			}
			return memLog.String()

		default:
			return "unknown command: " + td.Cmd
		}
	})
}

// TestCopyCheckpointOptions runs data-driven tests of copying the OPTIONS file
// into a checkpoint.
func TestCopyCheckpointOptions(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.NewMem()
	datadriven.RunTest(t, "testdata/copy_checkpoint_options", func(t *testing.T, td *datadriven.TestData) string {
		switch td.Cmd {
		case "copy":
			f, err := fs.Create("old", vfs.WriteCategoryUnspecified)
			require.NoError(t, err)
			_, err = io.WriteString(f, td.Input)
			require.NoError(t, err)
			require.NoError(t, f.Close())

			if err := copyCheckpointOptions(fs, "old", "new"); err != nil {
				return err.Error()
			}

			f, err = fs.Open("new")
			require.NoError(t, err)
			newFile, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			return string(newFile)
		default:
			t.Fatalf("unrecognized command %q", td.Cmd)
			return ""
		}
	})
}

// TestCheckpoint runs data-driven tests of checkpoints, with and without shared
// storage.
func TestCheckpoint(t *testing.T) {
	defer leaktest.AfterTest(t)()
	t.Run("shared=false", func(t *testing.T) {
		testCheckpointImpl(t, "testdata/checkpoint", false /* createOnShared */)
	})
	t.Run("shared=true", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skipf("skipped on windows")
		}
		testCheckpointImpl(t, "testdata/checkpoint_shared", true /* createOnShared */)
	})
}

// TestCheckpointCompaction tests taking checkpoints concurrently with writes
// and compactions.
func TestCheckpointCompaction(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.NewMem()
	d, err := Open("", &Options{FS: fs, Logger: testutils.Logger{T: t}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())

	var wg sync.WaitGroup
	wg.Go(func() {
		defer cancel()
		for i := 0; ctx.Err() == nil; i++ {
			if err := d.Set([]byte(fmt.Sprintf("key%06d", i)), nil, nil); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Go(func() {
		defer cancel()
		for ctx.Err() == nil {
			//nolint:contextcheck // The compaction must not fail when the writer cancels ctx.
			if err := d.Compact(t.Context(), []byte("key"), []byte("key999999"), false); err != nil {
				t.Error(err)
				return
			}
		}
	})
	check := make(chan string, 100)
	wg.Go(func() {
		defer cancel()
		defer close(check)
		for i := 0; ctx.Err() == nil && i < 50; i++ {
			dir := fmt.Sprintf("checkpoint%06d", i)
			if err := d.Checkpoint(dir); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case check <- dir:
			}
		}
	})
	wg.Go(func() {
		opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}
		defer cancel()
		for dir := range check {
			d2, err := Open(dir, opts)
			if err != nil {
				t.Error(err)
				return
			}
			// Check the checkpoint has all the sstables that the manifest
			// claims it has.
			tableInfos, _ := d2.SSTables()
			for _, tables := range tableInfos {
				for _, tbl := range tables {
					if tbl.Virtual {
						continue
					}
					if _, err := fs.Stat(base.MakeFilepath(
						fs, dir, base.FileTypeTable, base.PhysicalTableDiskFileNum(tbl.FileNum),
					)); err != nil {
						t.Error(err)
						return
					}
				}
			}
			if err := d2.Close(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	<-ctx.Done()
	wg.Wait()
	require.NoError(t, d.Close())
}

// TestCheckpointFlushWAL tests that a checkpoint taken with WithFlushedWAL
// contains unsynced writes.
func TestCheckpointFlushWAL(t *testing.T) {
	defer leaktest.AfterTest(t)()
	const checkpointPath = "checkpoints/checkpoint"
	fs := vfs.NewCrashableMem()
	opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}
	key, value := []byte("key"), []byte("value")

	// Create a checkpoint from an unsynced DB.
	{
		d, err := Open("", opts)
		require.NoError(t, err)
		{
			wb := d.NewBatch()
			err = wb.Set(key, value, nil)
			require.NoError(t, err)
			err = d.Apply(wb, NoSync)
			require.NoError(t, err)
		}
		err = d.Checkpoint(checkpointPath, WithFlushedWAL())
		require.NoError(t, err)
		require.NoError(t, d.Close())
		fs = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	}

	// Check that the WAL has been flushed in the checkpoint.
	{
		files, err := fs.List(checkpointPath)
		require.NoError(t, err)
		hasLogFile := false
		for _, f := range files {
			info, err := fs.Stat(fs.PathJoin(checkpointPath, f))
			require.NoError(t, err)
			if strings.HasSuffix(f, ".log") {
				hasLogFile = true
				require.NotZero(t, info.Size())
			}
		}
		require.True(t, hasLogFile)
	}

	// Check that the checkpoint contains the expected data.
	{
		d, err := Open(checkpointPath, opts)
		require.NoError(t, err)
		iter, _ := d.NewIter(nil)
		require.True(t, iter.First())
		require.Equal(t, key, iter.Key())
		require.Equal(t, value, iter.Value())
		require.False(t, iter.Next())
		require.NoError(t, iter.Close())
		require.NoError(t, d.Close())
	}
}

// TestCheckpointAfterOpenWithoutWAL tests a checkpoint taken after an Open that
// replays no WAL, both with a clean manifest and with a torn trailing record that
// Open ignores.
func TestCheckpointAfterOpenWithoutWAL(t *testing.T) {
	defer leaktest.AfterTest(t)()
	testCases := []struct {
		name string
		tail []byte
	}{
		{
			name: "clean",
		},
		{
			name: "partial-header",
			tail: []byte{0x01, 0x02, 0x03},
		},
		{
			name: "corrupt-record",
			tail: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			const checkpointPath = "checkpoint"
			fs := vfs.NewMem()
			opts := &Options{FS: fs, Logger: testutils.Logger{T: t}}

			d, err := Open("db", opts)
			require.NoError(t, err)
			require.NoError(t, d.Set([]byte("key"), []byte("value"), Sync))
			require.NoError(t, d.Flush())
			require.NoError(t, d.Close())

			// Remove the WAL, as a crash that lost the creation of an empty WAL
			// would. The reopen then replays nothing: replaying a WAL is what
			// flushes and makes the first version edit with a table after Open.
			files, err := fs.List("db")
			require.NoError(t, err)
			var manifestPath string
			for _, name := range files {
				if strings.HasSuffix(name, ".log") {
					require.NoError(t, fs.Remove(fs.PathJoin("db", name)))
				}
				if strings.HasPrefix(name, "MANIFEST-") {
					manifestPath = fs.PathJoin("db", name)
				}
			}
			require.NotEmpty(t, manifestPath)

			var validManifestSize int64
			{
				info, err := fs.Stat(manifestPath)
				require.NoError(t, err)
				validManifestSize = info.Size()
			}
			if len(tc.tail) > 0 {
				// Append a torn trailing record to the manifest. Open ignores it.
				f, err := fs.OpenReadWrite(manifestPath, vfs.WriteCategoryUnspecified)
				require.NoError(t, err)
				_, err = f.WriteAt(tc.tail, validManifestSize)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			}

			d, err = Open("db", opts)
			require.NoError(t, err)
			require.NotNil(t, d.mu.versions.manifest, "Open writes the recovered version into a new manifest")

			require.NoError(t, d.Checkpoint(checkpointPath))
			require.NoError(t, d.Close())

			d, err = Open(checkpointPath, opts)
			require.NoError(t, err)
			v, closer, err := d.Get([]byte("key"))
			require.NoError(t, err)
			require.Equal(t, "value", string(v))
			require.NoError(t, closer.Close())
			require.NoError(t, d.Close())
		})
	}
}

// TestCheckpointManyFiles tests a span-restricted checkpoint that excludes
// enough files for the appended manifest record to cross a 32KB block boundary.
func TestCheckpointManyFiles(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping because of short flag")
	}
	const checkpointPath = "checkpoint"
	opts := &Options{
		FS:                          vfs.NewMem(),
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	// Disable compression to speed up the test.
	opts.EnsureDefaults()
	for i := range opts.Levels {
		opts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.NoCompression }
	}

	d, err := Open("", opts)
	require.NoError(t, err)
	defer func() { _ = d.Close() }()

	mkKey := func(x int) []byte {
		return []byte(fmt.Sprintf("key%06d", x))
	}
	// We want to test the case where the appended record with the excluded files
	// makes the manifest cross 32KB. This will happen for a range of values
	// around 450.
	n := 400 + rand.IntN(100)
	for i := range n {
		err := d.Set(mkKey(i), nil, nil)
		require.NoError(t, err)
		err = d.Flush()
		require.NoError(t, err)
	}
	err = d.Checkpoint(checkpointPath, WithRestrictToSpans([]CheckpointSpan{
		{
			Start: mkKey(0),
			End:   mkKey(10),
		},
	}))
	require.NoError(t, err)

	// Open the checkpoint and iterate through all the keys.
	{
		d, err := Open(checkpointPath, opts)
		require.NoError(t, err)
		iter, _ := d.NewIter(nil)
		require.True(t, iter.First())
		require.NoError(t, iter.Error())
		n := 1
		for iter.Next() {
			n++
		}
		require.NoError(t, iter.Error())
		require.NoError(t, iter.Close())
		require.NoError(t, d.Close())
		require.Equal(t, 10, n)
	}
}

// TestCheckpointFlushableIngest is a regression test: a Checkpoint taken while
// there are pending flushable ingest entries in the memtable queue must copy
// the corresponding SSTable files to the checkpoint directory. Without the fix,
// opening the checkpoint would fail with:
//
//	pebble: error when opening flushable ingest files: file does not exist
func TestCheckpointFlushableIngest(t *testing.T) {
	mem := vfs.NewMem()
	require.NoError(t, mem.MkdirAll("ext", 0o755))

	opts := &Options{
		FS:                          mem,
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	d, err := Open("db", opts)
	require.NoError(t, err)

	// Write a key to the memtable. A subsequent ingest whose key range overlaps
	// with the memtable is taken along the flushable-ingest path instead of
	// forcing a synchronous flush, which is the scenario under test.
	require.NoError(t, d.Set([]byte("b"), []byte("memtable"), Sync))

	// Build a small SSTable in the external directory containing the same key.
	sstPath := "ext/foo.sst"
	f, err := mem.Create(sstPath, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, d.TableFormat()))
	require.NoError(t, w.Set([]byte("b"), []byte("ingested")))
	require.NoError(t, w.Close())

	// Prevent automatic flushes from draining the flushable queue before we
	// can verify the ingestedFlushable and take a checkpoint.
	// DisableAutomaticCompactions does not disable flushes.
	d.mu.Lock()
	d.mu.compact.flushing = true
	d.mu.Unlock()

	// Ingest the SSTable. Because it overlaps with the memtable key "b", it is
	// added to the flushable queue as an ingestedFlushable rather than being
	// placed directly into L0.
	require.NoError(t, d.Ingest(context.Background(), []string{sstPath}))

	// Confirm that the ingest went through the flushable path.
	d.mu.Lock()
	var hasFlushableIngest bool
	for _, entry := range d.mu.mem.queue {
		if _, ok := entry.flushable.(*ingestedFlushable); ok {
			hasFlushableIngest = true
			break
		}
	}
	d.mu.Unlock()
	require.True(t, hasFlushableIngest, "expected ingest to be enqueued as a flushable ingest")

	// Checkpoint without flushing first. The checkpoint must copy the
	// ingestedFlushable SSTable files so that WAL replay on open succeeds.
	require.NoError(t, d.Checkpoint("checkpoint"))

	// Re-enable flushing so Close does not deadlock.
	d.mu.Lock()
	d.mu.compact.flushing = false
	d.mu.Unlock()

	require.NoError(t, d.Close())

	// Opening the checkpoint previously failed with:
	//   pebble: error when opening flushable ingest files: file does not exist
	d2, err := Open("checkpoint", &Options{
		FS:                 mem,
		FormatMajorVersion: internalFormatNewest,
		Logger:             testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, d2.Close()) }()

	// The ingested value (higher sequence number) should shadow the memtable
	// value for key "b".
	val, closer, err := d2.Get([]byte("b"))
	require.NoError(t, err)
	require.Equal(t, []byte("ingested"), val)
	require.NoError(t, closer.Close())
}

// TestCheckpointBatchBeforeIngest verifies that Checkpoint flushes buffered WAL
// records below its captured visibleSeqNum so a batch committed with NoSync
// before an ingest is not omitted when the checkpoint includes the ingest.
func TestCheckpointBatchBeforeIngest(t *testing.T) {
	defer leaktest.AfterTest(t)()

	type gate struct {
		armed   atomic.Bool
		fired   atomic.Bool
		reached chan struct{}
		release chan struct{}
		once    sync.Once
	}
	newGate := func() *gate {
		return &gate{reached: make(chan struct{}), release: make(chan struct{})}
	}
	hold := func(g *gate) {
		if g.armed.Load() && g.fired.CompareAndSwap(false, true) {
			close(g.reached)
			<-g.release
		}
	}
	openGate := func(g *gate) { g.once.Do(func() { close(g.release) }) }

	logSync, logWrite, manifestSync := newGate(), newGate(), newGate()
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if !strings.HasPrefix(op.Path, "db/") {
			return nil
		}
		isSync := op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData || op.Kind == errorfs.OpFileSyncTo
		switch {
		case isSync && strings.HasSuffix(op.Path, ".log"):
			hold(logSync)
		case op.Kind == errorfs.OpFileWrite && strings.HasSuffix(op.Path, ".log"):
			hold(logWrite)
		case isSync && strings.Contains(op.Path, "MANIFEST"):
			hold(manifestSync)
		}
		return nil
	}))

	opts := &Options{
		FS:                          fs,
		FormatMajorVersion:          internalFormatNewest,
		DisableAutomaticCompactions: true,
		Logger:                      testutils.Logger{T: t},
	}
	d, err := Open("db", opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()

	// Build an external SSTable that does not overlap the memtable so Ingest
	// applies directly to the LSM via a MANIFEST edit.
	f, err := fs.Create("ext.sst", vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), d.opts.MakeWriterOptions(0, d.TableFormat()))
	require.NoError(t, w.Set([]byte("z"), []byte("ingested")))
	require.NoError(t, w.Close())
	require.NoError(t, d.Set([]byte("a"), []byte("synced"), Sync))

	var wg sync.WaitGroup
	defer wg.Wait()
	defer openGate(logWrite)
	defer openGate(manifestSync)
	defer openGate(logSync)

	// 1. Start Checkpoint with WithFlushedWAL and hold its initial WAL sync.
	logSync.armed.Store(true)
	ckptErr := make(chan error, 1)
	wg.Go(func() { ckptErr <- d.Checkpoint("ckpt", WithFlushedWAL()) })
	<-logSync.reached

	// 2. Commit a NoSync batch; it is published while its WAL record stays
	// queued behind the held sync.
	require.NoError(t, d.Set([]byte("k"), []byte("v"), NoSync))

	// 3. Start an ingest sequenced after k and hold its MANIFEST sync while it
	// holds the manifest lock.
	manifestSync.armed.Store(true)
	ingestErr := make(chan error, 1)
	wg.Go(func() { ingestErr <- d.Ingest(t.Context(), []string{"ext.sst"}) })
	<-manifestSync.reached

	// 4. Release the initial WAL sync and hold the subsequent WAL write that
	// carries k's record, then wait for Checkpoint to block on the manifest lock.
	logWrite.armed.Store(true)
	openGate(logSync)
	<-logWrite.reached
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.mu.fileDeletions.disableCount > 0
	}, 10*time.Second, 100*time.Microsecond)

	// 5. Let the ingest finish. Checkpoint captures the version with z and
	// visibleSeqNum above both k and z, and must wait for k's WAL write before
	// copying the WAL.
	openGate(manifestSync)
	require.NoError(t, <-ingestErr)
	select {
	case err = <-ckptErr:
	//nolint:forbidigo // The checkpoint must stay blocked, and that has no event.
	case <-time.After(10 * time.Millisecond):
		openGate(logWrite)
		err = <-ckptErr
	}
	require.NoError(t, err)
	openGate(logWrite)

	ck, err := Open("ckpt", &Options{
		FS:       fs,
		ReadOnly: true,
		Logger:   testutils.Logger{T: t},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, ck.Close()) }()

	for _, kv := range []struct{ k, v string }{
		{"a", "synced"},
		{"k", "v"},
		{"z", "ingested"},
	} {
		val, closer, err := ck.Get([]byte(kv.k))
		require.NoError(t, err, "key %s", kv.k)
		require.Equal(t, kv.v, string(val))
		require.NoError(t, closer.Close())
	}
}

var errCheckpointFault = errors.New("injected checkpoint fault")

// checkpointFaultOp names a file operation that checkpointFaultFS fails.
type checkpointFaultOp int

const (
	faultOpWrite checkpointFaultOp = iota
	faultOpSync
	faultOpClose
)

func (op checkpointFaultOp) String() string {
	return [...]string{"write", "sync", "close"}[op]
}

// checkpointFault describes a fault for runCheckpointFault: files in the
// failing checkpoint whose base name has the prefix or suffix file fail the
// operation op, and RemoveAll also fails if failRemoveAll is set.
type checkpointFault struct {
	file          string
	op            checkpointFaultOp
	failRemoveAll bool
}

// checkpointFaultFS wraps an FS for checkpoint tests. Link always fails for a
// destination under ckptDir, as a cross-device link would, so that Checkpoint
// copies sstables instead of linking them. While armed, files under faultDir
// fail as described by fault. Every handle for a path under ckptDir is tracked
// so tests can check that each one is closed exactly once.
type checkpointFaultFS struct {
	vfs.FS

	ckptDir  string
	faultDir string
	fault    checkpointFault
	armed    atomic.Bool

	mu      sync.Mutex
	open    map[*checkpointFaultFile]string
	closeN  map[*checkpointFaultFile]int
	handles int
}

func newCheckpointFaultFS(
	backend vfs.FS, ckptDir, faultDir string, fault checkpointFault,
) *checkpointFaultFS {
	fs := new(checkpointFaultFS)
	fs.FS = backend
	fs.ckptDir = ckptDir
	fs.faultDir = faultDir
	fs.fault = fault
	fs.open = make(map[*checkpointFaultFile]string)
	fs.closeN = make(map[*checkpointFaultFile]int)
	return fs
}

func (fs *checkpointFaultFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	return fs.wrap(f, name), nil
}

func (fs *checkpointFaultFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.Open(name, opts...)
	if err != nil {
		return nil, err
	}
	return fs.wrap(f, name), nil
}

func (fs *checkpointFaultFS) OpenDir(name string) (vfs.File, error) {
	f, err := fs.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return fs.wrap(f, name), nil
}

func (fs *checkpointFaultFS) Link(oldname, newname string) error {
	if fs.underCkpt(newname) {
		return errors.Newf("link %s %s: cross-device link", oldname, newname)
	}
	return fs.FS.Link(oldname, newname)
}

func (fs *checkpointFaultFS) RemoveAll(name string) error {
	if fs.armed.Load() && fs.fault.failRemoveAll {
		return errCheckpointFault
	}
	return fs.FS.RemoveAll(name)
}

func (fs *checkpointFaultFS) underCkpt(name string) bool {
	return strings.HasPrefix(name, fs.ckptDir)
}

func (fs *checkpointFaultFS) failing(name string, op checkpointFaultOp) bool {
	if !fs.armed.Load() || op != fs.fault.op || !strings.HasPrefix(name, fs.faultDir) {
		return false
	}
	baseName := fs.PathBase(name)
	return strings.HasPrefix(baseName, fs.fault.file) || strings.HasSuffix(baseName, fs.fault.file)
}

func (fs *checkpointFaultFS) wrap(f vfs.File, name string) vfs.File {
	if !fs.underCkpt(name) {
		return f
	}
	cf := &checkpointFaultFile{File: f, fs: fs, name: name}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.open[cf] = name
	fs.handles++
	return cf
}

// checkClosed fails the test unless every tracked handle was closed exactly
// once, and resets the tracking.
func (fs *checkpointFaultFS) checkClosed(t *testing.T) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	require.Empty(t, fs.open, "checkpoint files left open")
	require.Len(t, fs.closeN, fs.handles)
	for f, n := range fs.closeN {
		require.Equal(t, 1, n, "close count of %s", f.name)
	}
	fs.closeN = make(map[*checkpointFaultFile]int)
	fs.handles = 0
}

type checkpointFaultFile struct {
	vfs.File

	fs   *checkpointFaultFS
	name string
}

func (f *checkpointFaultFile) Write(p []byte) (int, error) {
	if f.fs.failing(f.name, faultOpWrite) {
		return 0, errCheckpointFault
	}
	return f.File.Write(p)
}

func (f *checkpointFaultFile) Sync() error {
	if f.fs.failing(f.name, faultOpSync) {
		return errCheckpointFault
	}
	return f.File.Sync()
}

func (f *checkpointFaultFile) SyncData() error {
	if f.fs.failing(f.name, faultOpSync) {
		return errCheckpointFault
	}
	return f.File.SyncData()
}

func (f *checkpointFaultFile) SyncTo(length int64) (bool, error) {
	if f.fs.failing(f.name, faultOpSync) {
		return false, errCheckpointFault
	}
	return f.File.SyncTo(length)
}

// Close closes the underlying file even when it reports an injected error, as
// a real file whose close fails no longer holds a descriptor.
func (f *checkpointFaultFile) Close() error {
	f.fs.mu.Lock()
	delete(f.fs.open, f)
	f.fs.closeN[f]++
	f.fs.mu.Unlock()
	err := f.File.Close()
	if f.fs.failing(f.name, faultOpClose) {
		return errCheckpointFault
	}
	return err
}

// TestCheckpointDestinationFaults verifies that Checkpoint returns errors from
// writing, syncing and closing files in the checkpoint directory, including
// sstables copied because hard links fail. Repeated failures must close every
// file they open and remove the incomplete checkpoint, an earlier checkpoint
// must stay intact, and a retry after the fault clears must succeed.
func TestCheckpointDestinationFaults(t *testing.T) {
	t.Parallel()
	files := []string{".sst", "MANIFEST-", "OPTIONS-", ".log"}
	ops := []checkpointFaultOp{faultOpWrite, faultOpSync, faultOpClose}
	faults := make([]checkpointFault, 0, len(files)*len(ops))
	for _, file := range files {
		for _, op := range ops {
			faults = append(faults, checkpointFault{file: file, op: op, failRemoveAll: false})
		}
	}

	backends := map[string]func(t *testing.T) (vfs.FS, string){
		"mem":  func(*testing.T) (vfs.FS, string) { return vfs.NewMem(), "" },
		"disk": func(t *testing.T) (vfs.FS, string) { return vfs.Default, t.TempDir() },
	}
	for backendName, newBackend := range backends {
		for _, fault := range faults {
			name := fmt.Sprintf("%s/%s/%s", backendName, strings.Trim(fault.file, ".-"), fault.op)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				backend, root := newBackend(t)
				runCheckpointFault(t, backend, root, fault)
			})
		}
	}
}

// TestCheckpointCleanupFailure verifies that Checkpoint reports a failure to
// remove an incomplete checkpoint, since the directory it leaves behind must
// not be used.
func TestCheckpointCleanupFailure(t *testing.T) {
	t.Parallel()
	runCheckpointFault(t, vfs.NewMem(), "", checkpointFault{
		file: ".sst", op: faultOpClose, failRemoveAll: true,
	})
}

// runCheckpointFault checkpoints a DB on backend under root once, then fails
// repeated checkpoints into another directory with fault, and finally retries
// that checkpoint without the fault. Both checkpoints must hold every key.
func runCheckpointFault(t *testing.T, backend vfs.FS, root string, fault checkpointFault) {
	t.Helper()
	const failures = 16
	dbDir := backend.PathJoin(root, "db")
	ckptDir := backend.PathJoin(root, "ckpt")
	goodDir := backend.PathJoin(ckptDir, "good")
	badDir := backend.PathJoin(ckptDir, "bad")
	fs := newCheckpointFaultFS(backend, ckptDir, badDir, fault)

	opts := new(Options)
	opts.FS = fs
	opts.DisableAutomaticCompactions = true
	opts.Logger = testutils.Logger{T: t}
	d, err := Open(dbDir, opts)
	require.NoError(t, err)
	defer func() {
		if d != nil {
			require.NoError(t, d.Close())
		}
	}()

	// Flush some keys to sstables and leave the rest in the WAL.
	want := make(map[string]string)
	set := func(k, v string) {
		require.NoError(t, d.Set([]byte(k), []byte(v), Sync))
		want[k] = v
	}
	for i := range 10 {
		set(fmt.Sprintf("flushed-%02d", i), fmt.Sprintf("value-%d", i))
	}
	require.NoError(t, d.Flush())
	for i := range 10 {
		set(fmt.Sprintf("unflushed-%02d", i), fmt.Sprintf("value-%d", i))
	}

	require.NoError(t, d.Checkpoint(goodDir, WithFlushedWAL()))
	fs.checkClosed(t)

	fs.armed.Store(true)
	for range failures {
		err := d.Checkpoint(badDir, WithFlushedWAL())
		require.ErrorIs(t, err, errCheckpointFault)
		fs.checkClosed(t)
		_, statErr := backend.Stat(badDir)
		if fault.failRemoveAll {
			require.ErrorContains(t, err, "incomplete checkpoint")
			require.NoError(t, statErr)
			return
		}
		require.True(t, oserror.IsNotExist(statErr), "incomplete checkpoint left behind: %v", statErr)
	}
	fs.armed.Store(false)

	require.NoError(t, d.Checkpoint(badDir, WithFlushedWAL()))
	fs.checkClosed(t)
	require.NoError(t, d.Close())
	d = nil

	for _, dir := range []string{goodDir, badDir} {
		ckptOpts := new(Options)
		ckptOpts.FS = backend
		ckptOpts.ReadOnly = true
		ckptOpts.Logger = testutils.Logger{T: t}
		ckpt, err := Open(dir, ckptOpts)
		require.NoError(t, err)
		for k, v := range want {
			got, closer, err := ckpt.Get([]byte(k))
			require.NoError(t, err, "%s: key %s", dir, k)
			require.Equal(t, v, string(got), "%s: key %s", dir, k)
			require.NoError(t, closer.Close())
		}
		require.NoError(t, ckpt.Close())
	}
}

// checkpointCrashFS captures the destination before the first WAL is copied.
// The clone never observes cleanup or subsequent writes by Checkpoint.
type checkpointCrashFS struct {
	*vfs.MemFS
	crashed *vfs.MemFS
}

func (fs *checkpointCrashFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	if fs.PathDir(name) == "pending" && strings.HasSuffix(name, ".log") && fs.crashed == nil {
		fs.crashed = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0, RNG: nil})
	}
	return fs.MemFS.Create(name, category)
}

// TestInterruptedCheckpointBeforeWAL checks that only a completed backup can be restored.
func TestInterruptedCheckpointBeforeWAL(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := new(checkpointCrashFS)
	fs.MemFS = vfs.NewCrashableMem()
	opts := new(Options)
	opts.FS = fs
	d, err := Open("source", opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	require.NoError(t, d.Set([]byte("k"), []byte("old"), Sync))
	require.NoError(t, d.Checkpoint("good"))
	require.NoError(t, d.Set([]byte("k"), []byte("new"), Sync))
	require.NoError(t, d.Checkpoint("pending"))
	require.NotNil(t, fs.crashed)
	restore := new(Options)
	restore.FS = fs.crashed
	restore.ErrorIfNotExists = true
	partial, err := Open("pending", restore)
	if err == nil {
		require.NoError(t, partial.Close())
		t.Fatal("incomplete checkpoint opened before its WAL was copied")
	}
	previous, err := Open("good", restore)
	require.NoError(t, err)
	require.Equal(t, "old", readValue(t, previous))
	require.NoError(t, previous.Close())
	require.NoError(t, d.Checkpoint("retry"))
	restore.FS = fs
	retry, err := Open("retry", restore)
	require.NoError(t, err)
	require.Equal(t, "new", readValue(t, retry))
	require.NoError(t, retry.Close())
}

// TestCheckpointDuringLogRotation proves that a checkpoint succeeds and holds all
// commits if it starts while a rotation has created the next log and still has
// the writer of the log before it.
func TestCheckpointDuringLogRotation(t *testing.T) {
	for _, fmv := range []FormatMajorVersion{FormatMinSupported, FormatWALSyncChunks} {
		t.Run(fmv.String(), func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			fs := vfs.NewMem()
			var d *DB
			var rotating bool
			var recycled base.DiskFileNum
			done := make(chan error, 1)
			opts := &Options{
				FS: fs, FormatMajorVersion: fmv, Logger: testutils.Logger{T: t},
				DisableAutomaticCompactions: true, DisableTableStats: true,
			}
			// The rotation calls WALCreated without DB.mu, in front of the swap.
			opts.EventListener = &EventListener{WALCreated: func(info WALCreateInfo) {
				if !rotating {
					return
				}
				rotating, recycled = false, info.RecycledFileNum
				refs := func() int32 {
					d.mu.Lock()
					defer d.mu.Unlock()
					return d.mu.versions.currentVersion().Refs()
				}
				before := refs()
				go func() { done <- d.Checkpoint("checkpoint") }()
				// The checkpoint takes its reference after it has read the logs and the
				// writer. It then waits for the end of the rotation. No event shows that.
				require.Eventually(t, func() bool { return refs() > before }, 30*time.Second, time.Millisecond)
			}}
			var err error
			d, err = Open("db", opts)
			require.NoError(t, err)
			for i := range 4 {
				require.NoError(t, d.Set(fmt.Appendf(nil, "key-%d", i), []byte("value"), Sync))
				// No write follows the last rotation, so the next log holds only the
				// bytes of the log whose file it uses again.
				rotating = i == 3
				require.NoError(t, d.Flush())
				if i < 3 {
					d.TestOnlyWaitForCleaning()
				}
			}
			require.NoError(t, <-done)
			require.NotZero(t, recycled)
			require.NoError(t, d.Close())

			c, err := Open("checkpoint", &Options{FS: fs, Logger: testutils.Logger{T: t}})
			require.NoError(t, err)
			for i := range 4 {
				_, closer, err := c.Get(fmt.Appendf(nil, "key-%d", i))
				require.NoError(t, err)
				require.NoError(t, closer.Close())
			}
			require.NoError(t, c.Close())
		})
	}
}

// TestCheckpointWithWALFailover proves that a checkpoint accepts the old bytes
// behind the last commit of a live log, whose file was used before. The size of a
// log that can have several files is not known.
func TestCheckpointWithWALFailover(t *testing.T) {
	for _, fmv := range []FormatMajorVersion{FormatMinSupported, FormatWALSyncChunks} {
		t.Run(fmv.String(), func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			fs := vfs.NewMem()
			var created atomic.Pointer[WALCreateInfo]
			d, err := Open("db", &Options{
				FS: fs, FormatMajorVersion: fmv, Logger: testutils.Logger{T: t},
				WALFailover: &WALFailoverOptions{
					Secondary: wal.Dir{FS: fs, Dirname: "secondary"},
					FailoverOptions: wal.FailoverOptions{
						// A slow test runner must not cause a switch to the secondary, whose
						// log is in a new file.
						UnhealthyOperationLatencyThreshold: func() (time.Duration, bool) { return 0, false },
					},
				},
				EventListener: &EventListener{WALCreated: func(info WALCreateInfo) {
					created.Store(&info)
				}},
			})
			require.NoError(t, err)
			// Each log has two commits of one size. The last one has only one, so the
			// second commit of an older log is behind it.
			commits := 0
			commit := func() {
				require.NoError(t, d.Set(fmt.Appendf(nil, "key-%02d", commits), []byte("value"), Sync))
				commits++
			}
			for round := 0; ; round++ {
				// The sync waits for the goroutine that creates the log and calls
				// WALCreated.
				commit()
				// If that goroutine runs after the flush of the round before, it takes the
				// file of the log before it, and the next log can find none. That log then
				// gets a new file, and the one after it finds an old file again.
				if round >= 5 && created.Load().RecycledFileNum != 0 {
					break
				}
				require.Less(t, round, 10, "no log uses an old file")
				commit()
				require.NoError(t, d.Flush())
				d.TestOnlyWaitForCleaning()
			}
			f, err := fs.Open(created.Load().Path)
			require.NoError(t, err)
			log, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			_, tail, found := bytes.Cut(log, fmt.Appendf(nil, "key-%02d", commits-1))
			require.True(t, found)
			require.Contains(t, string(tail), "key-", "the second commit of the older log")

			require.NoError(t, d.Checkpoint("checkpoint"))
			require.NoError(t, d.Close())

			c, err := Open("checkpoint", &Options{FS: fs, Logger: testutils.Logger{T: t}})
			require.NoError(t, err)
			_, closer, err := c.Get(fmt.Appendf(nil, "key-%02d", commits-1))
			require.NoError(t, err)
			require.NoError(t, closer.Close())
			require.NoError(t, c.Close())
		})
	}
}
