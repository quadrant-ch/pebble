// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package wal

import (
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/record"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

type closeKind uint8

const (
	closeSync closeKind = iota
	closeAsync
	waitForCloseToFinish
	noneOfTheAbove
)

// TestFailoverWriter runs data-driven tests of the failover writer.
func TestFailoverWriter(t *testing.T) {
	defer leaktest.AfterTest(t)()

	datadriven.Walk(t, "testdata/failover_writer", func(t *testing.T, path string) {
		memFS := vfs.NewCrashableMem()
		dirs := [numDirIndices]dirAndFileHandle{
			{Dir: Dir{Dirname: "pri"}},
			{Dir: Dir{Dirname: "sec"}},
		}
		var testDirs [numDirIndices]dirAndFileHandle
		for i, dir := range dirs {
			require.NoError(t, memFS.MkdirAll(dir.Dirname, 0o755))
			f, err := memFS.OpenDir("")
			require.NoError(t, err)
			require.NoError(t, f.Sync())
			require.NoError(t, f.Close())
			testDirs[i].Dir = dir.Dir
		}
		setDirsFunc := func(t *testing.T, fs vfs.FS, dirs *[numDirIndices]dirAndFileHandle) {
			for i := range *dirs {
				f := dirs[i].File
				if f != nil {
					_ = f.Close()
				}
				dirs[i].FS = fs
				f, err := fs.OpenDir(dirs[i].Dirname)
				require.NoError(t, err)
				dirs[i].File = f
			}
		}
		setDirsFunc(t, memFS, &dirs)
		setDirsFunc(t, memFS, &testDirs)
		dirIndex := 0

		printLogFiles := func(b *strings.Builder, num NumWAL) {
			memFS = memFS.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
			setDirsFunc(t, memFS, &dirs)
			setDirsFunc(t, memFS, &testDirs)
			type filenameAndFS struct {
				name string
				fs   vfs.FS
			}
			var filenames []filenameAndFS
			prefix := base.DiskFileNum(num).String()
			for i := range dirs {
				fns, err := dirs[i].FS.List(dirs[i].Dirname)
				require.NoError(t, err)
				for _, fn := range fns {
					if strings.HasPrefix(fn, prefix) {
						filenames = append(filenames, filenameAndFS{
							name: dirs[i].FS.PathJoin(dirs[i].Dirname, fn),
							fs:   dirs[i].FS,
						})
					}
				}
			}
			slices.SortFunc(filenames, func(a, b filenameAndFS) int {
				return strings.Compare(a.name, b.name)
			})
			if len(filenames) > 0 {
				fmt.Fprintf(b, "log files:\n")
			}
			for _, fn := range filenames {
				fmt.Fprintf(b, "  %s\n", fn.name)
				func() {
					f, err := fn.fs.Open(fn.name)
					require.NoError(t, err)
					defer func() { _ = f.Close() }()
					rr := record.NewReader(f, base.DiskFileNum(num))
					for {
						offset := rr.Offset()
						r, err := rr.Next()
						if err == nil {
							var bb strings.Builder
							_, err = io.Copy(&bb, r)
							if err == nil {
								fmt.Fprintf(b, "    %d: %s\n", offset, bb.String())
							}
						}
						if err != nil {
							fmt.Fprintf(b, "    %s\n", err.Error())
							break
						}
					}
				}()
			}
		}
		var w *failoverWriter
		waitForQueueLen := func(t *testing.T, qlen int) {
			var n int
			require.Eventually(t, func() bool {
				n = w.q.length()
				return n <= qlen
			}, time.Minute, time.Millisecond)
			require.Equal(t, qlen, n)
		}
		checkLogWriters := func(t *testing.T, b *strings.Builder) {
			if w == nil {
				return
			}
			fmt.Fprintf(b, "log writers:\n")
			for i := LogNameIndex(0); i < w.mu.nextWriterIndex; i++ {
				rLatency, rErr := w.mu.writers[i].r.ongoingLatencyOrError()
				require.Equal(t, time.Duration(0), rLatency)
				if w.mu.writers[i].createError != nil {
					require.Equal(t, rErr, w.mu.writers[i].createError)
				}
				errStr := "no error"
				if rErr != nil {
					errStr = rErr.Error()
				}
				fmt.Fprintf(b, "  writer %d: %s\n", i, errStr)
			}
		}
		var nextWALNum NumWAL
		queueSemChanCap := 100
		queueSemChan := make(chan struct{}, queueSemChanCap)
		countSem := func() int {
			return queueSemChanCap - len(queueSemChan)
		}
		var stopper *stopper
		var logWriterCreated chan struct{}
		var syncs []SyncOptions
		resetStateAfterClose := func(t *testing.T) {
			done := false
			for !done {
				select {
				case <-queueSemChan:
				default:
					done = true
				}
			}
			syncs = nil
			w = nil
			dirIndex = 0
			setDirsFunc(t, memFS, &testDirs)
		}
		var (
			closeSemCount int
			closeErr      error
			closeWG       *sync.WaitGroup
			closeOffset   int64
		)
		datadriven.RunTest(t, path,
			func(t *testing.T, td *datadriven.TestData) string {
				getLogFunc := func(b *strings.Builder) {
					llse := w.getLog()
					fmt.Fprintf(b, "getLog: num: %d\n", llse.num)
					for _, s := range llse.segments {
						fmt.Fprintf(b, "  segment %d: size %d closed %t dir: %s\n",
							s.logNameIndex, s.approxFileSize, s.synchronouslyClosed, s.dir.Dirname)
					}
				}
				closeFunc := func(closeKind closeKind, stopGoroutines bool) string {
					if closeKind != waitForCloseToFinish {
						closeSemCount = queueSemChanCap
						closeErr = nil
						closeWG = nil
						closeOffset = 0
					}
					if td.HasArg("sem-count") {
						td.ScanArgs(t, "sem-count", &closeSemCount)
					}
					switch closeKind {
					case waitForCloseToFinish:
						closeWG.Wait()
					case closeAsync:
						closeWG = &sync.WaitGroup{}
						closeWG.Go(func() {
							closeOffset, closeErr = w.Close()
						})
						return ""
					case closeSync:
						closeOffset, closeErr = w.Close()
					case noneOfTheAbove:
						// The writer stays open.
					}
					var b strings.Builder
					if closeKind != noneOfTheAbove {
						// Print the close error and the record dispositions.
						errStr := "ok"
						if closeErr != nil {
							errStr = closeErr.Error()
						}
						fmt.Fprintf(&b, "close: %s, offset: %d\n", errStr, closeOffset)
						if len(syncs) > 0 {
							fmt.Fprintf(&b, "records:\n")
						}
						for i := range syncs {
							infoStr := "no sync"
							if syncs[i].Done != nil {
								infoStr = "synced"
								// Should already be done.
								syncs[i].Done.Wait()
								err := *syncs[i].Err
								if err != nil {
									infoStr = "sync error " + err.Error()
								}
							}
							fmt.Fprintf(&b, "  record %d: %s\n", i, infoStr)
						}
						metrics := w.Metrics()
						fmt.Fprintf(&b, "write bytes metric: %d\n", metrics.WriteThroughput.Bytes)
						if metrics.WriteThroughput.Bytes > 0 {
							testutils.DurationIsAtLeast(t, metrics.WriteThroughput.WorkDuration, time.Nanosecond)
						}
						getLogFunc(&b)
					}
					if stopGoroutines {
						// We expect the Close to complete without stopping all the
						// goroutines. But for deterministic log file output we stop all
						// goroutines.
						stopper.stop()
						printLogFiles(&b, nextWALNum-1)
						checkLogWriters(t, &b)
						require.Equal(t, closeSemCount, countSem())
						resetStateAfterClose(t)
					}
					return b.String()
				}
				createWriter := func(noWaitForLogWriterCreation bool, firstCallInitialFileSize int) {
					wn := nextWALNum
					nextWALNum++
					stopper = newStopper()
					numCreateCalls := 0
					testLogCreator := simpleLogCreator
					if firstCallInitialFileSize > 0 {
						testLogCreator = func(
							dir Dir, wn NumWAL, li LogNameIndex, r *latencyAndErrorRecorder, jobID int,
						) (f vfs.File, initialFileSize uint64, err error) {
							f, _, err = simpleLogCreator(dir, wn, li, r, jobID)
							if numCreateCalls == 0 {
								initialFileSize = uint64(firstCallInitialFileSize)
							}
							numCreateCalls++
							return f, initialFileSize, err
						}
					}
					logWriterCreated = make(chan struct{}, 100)
					w = newFailoverWriter(failoverWriterOpts{
						wn:                          wn,
						primaryDir:                  testDirs[primaryDirIndex].Dir,
						secondaryDir:                testDirs[secondaryDirIndex].Dir,
						timeSource:                  defaultTime{},
						logCreator:                  testLogCreator,
						preallocateSize:             func() int { return 0 },
						queueSemChan:                queueSemChan,
						stopper:                     stopper,
						failoverWriteAndSyncLatency: prometheus.NewHistogram(prometheus.HistogramOpts{}),
						writerClosed:                func(_ logicalLogWithSizesEtc) {},
						segmentClosed:               func(_ logicalLogWithSizesEtc) {},
						writerCreatedForTest:        logWriterCreated,
						writeWALSyncOffsets:         func() bool { return false },
					}, testDirs[dirIndex])
					if !noWaitForLogWriterCreation {
						<-logWriterCreated
					}
				}
				switch td.Cmd {
				case "init":
					var injs []errorfs.Injector
					var noWriter bool
					var initialFileSize int
					for _, cmdArg := range td.CmdArgs {
						switch cmdArg.Key {
						case "inject-errors":
							if len(injs) != 0 {
								return "duplicate inject-errors"
							}
							injs = make([]errorfs.Injector, len(cmdArg.Vals))
							for i := range len(cmdArg.Vals) {
								inj, err := errorfs.ParseDSL(cmdArg.Vals[i])
								if err != nil {
									return fmt.Sprintf("%s: %s", cmdArg.Vals[i], err.Error())
								}
								injs[i] = inj
							}
						case "no-writer":
							noWriter = true
						case "initial-file-size":
							td.ScanArgs(t, "initial-file-size", &initialFileSize)
						default:
							return "unknown arg " + cmdArg.Key
						}
					}
					fs := vfs.FS(memFS)
					if len(injs) != 0 {
						fs = errorfs.Wrap(memFS, errorfs.Any(injs...))
					}
					fs = newBlockingFS(fs)
					setDirsFunc(t, fs, &testDirs)
					if !noWriter {
						createWriter(false, initialFileSize)
					}
					return ""

				case "create-writer-after-init":
					noWaitForLogWriterCreation := false
					if td.HasArg("no-wait") {
						noWaitForLogWriterCreation = true
					}
					var initialFileSize int
					if td.HasArg("initial-file-size") {
						td.ScanArgs(t, "initial-file-size", &initialFileSize)
					}
					createWriter(noWaitForLogWriterCreation, initialFileSize)
					return ""

				case "write":
					var synco SyncOptions
					var doSync bool
					td.ScanArgs(t, "sync", &doSync)
					if doSync {
						wg := &sync.WaitGroup{}
						wg.Add(1)
						synco = SyncOptions{
							Done: wg,
							Err:  new(error),
						}
						queueSemChan <- struct{}{}
					}
					syncs = append(syncs, synco)
					var value string
					td.ScanArgs(t, "value", &value)
					offset, err := w.WriteRecord([]byte(value), synco, nil)
					require.NoError(t, err)
					// The offset can be non-deterministic depending on which LogWriter
					// is being written to, so print it only when requested.
					if td.HasArg("print-offset") {
						return fmt.Sprintf("offset: %d\n", offset)
					}
					return ""

				case "wait-for-queue":
					var qlen int
					td.ScanArgs(t, "length", &qlen)
					waitForQueueLen(t, qlen)
					return ""

				case "switch":
					noWaitForLogWriterCreation := false
					if td.HasArg("no-wait") {
						noWaitForLogWriterCreation = true
					}
					dirIndex = (dirIndex + 1) % 2
					err := w.switchToNewDir(testDirs[dirIndex])
					if err == nil {
						if !noWaitForLogWriterCreation {
							<-logWriterCreated
						}
						return "ok"
					}
					return err.Error()

				case "close":
					return closeFunc(closeSync, true)

				case "close-async":
					return closeFunc(closeAsync, false)

				case "get-log":
					var b strings.Builder
					getLogFunc(&b)
					return b.String()

				case "ongoing-latency":
					var index int
					td.ScanArgs(t, "writer-index", &index)
					expectedOngoing := true
					if td.HasArg("none") {
						expectedOngoing = false
					}
					//nolint:forbidigo // The test needs real time to pass so that an ongoing operation shows a latency.
					time.Sleep(5 * time.Millisecond)
					var d time.Duration
					returnStr := func() string {
						if d > 0 {
							return "found ongoing"
						}
						return "no ongoing"
					}
					// Timeout eventually, if the state is unexpected.
					for range 4000 {
						d, _ = w.mu.writers[index].r.ongoingLatencyOrError()
						if (d > 0) == expectedOngoing {
							return returnStr()
						}
						//nolint:forbidigo // The test needs real time to pass so that an ongoing operation shows a latency.
						time.Sleep(5 * time.Millisecond)
					}
					return returnStr()

				case "wait-for-close":
					stopGoroutines := true
					if td.HasArg("do-not-stop-goroutines") {
						stopGoroutines = false
					}
					return closeFunc(waitForCloseToFinish, stopGoroutines)

				case "stop-goroutines-after-close":
					return closeFunc(noneOfTheAbove, true)

				case "blocking-conf":
					var filename string
					td.ScanArgs(t, "filename", &filename)
					var conf blockingConf
					if td.HasArg("create") {
						conf |= blockingCreate
					}
					if td.HasArg("write") {
						conf |= blockingWrite
					}
					if td.HasArg("sync") {
						conf |= blockingSync
					}
					if td.HasArg("close") {
						conf |= blockingClose
					}
					if td.HasArg("open-dir") {
						conf |= blockingOpenDir
					}
					testutils.CheckedCast[*blockingFS](t, testDirs[0].FS).setConf(filename, conf)
					return fmt.Sprintf("%s: 0b%b", filename, uint8(conf))

				case "wait-for-and-unblock":
					var filename string
					td.ScanArgs(t, "filename", &filename)
					sendWithDeadline(t, td, "", testutils.CheckedCast[*blockingFS](t, testDirs[0].FS).waitForBlockAndUnblock(filename))
					return ""

				case "sleep":
					//nolint:forbidigo // No event marks how far a background close got; give it time to block.
					time.Sleep(time.Millisecond)
					return ""

				default:
					return "unknown command: " + td.Cmd
				}
			})
	})
}

type blockingFS struct {
	vfs.FS
	mu struct {
		sync.Mutex
		conf map[string]confAndState
	}
}

type blockingConf uint32

type confAndState struct {
	blockingConf
	block chan struct{}
}

const (
	blockingCreate  blockingConf = 1
	blockingWrite   blockingConf = 1 << 1
	blockingSync    blockingConf = 1 << 2
	blockingClose   blockingConf = 1 << 3
	blockingOpenDir blockingConf = 1 << 4
	blockingAll     blockingConf = math.MaxUint32
)

var _ vfs.FS = &blockingFS{}

func newBlockingFS(fs vfs.FS) *blockingFS {
	bfs := &blockingFS{
		FS: fs,
	}
	bfs.mu.conf = make(map[string]confAndState)
	return bfs
}

func (fs *blockingFS) setConf(baseFilename string, conf blockingConf) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	cs, ok := fs.mu.conf[baseFilename]
	if ok {
		close(cs.block)
	}
	if conf == 0 {
		delete(fs.mu.conf, baseFilename)
		return
	}
	fs.mu.conf[baseFilename] = confAndState{
		blockingConf: conf,
		block:        make(chan struct{}),
	}
}

func (fs *blockingFS) waitForBlockAndUnblock(baseFilename string) chan<- struct{} {
	fs.mu.Lock()
	cs, ok := fs.mu.conf[baseFilename]
	if !ok {
		panic(errors.AssertionFailedf("no conf for %s", baseFilename))
	}
	fs.mu.Unlock()
	return cs.block
}

func (fs *blockingFS) maybeBlock(baseFilename string, op blockingConf) {
	fs.mu.Lock()
	cs, ok := fs.mu.conf[baseFilename]
	fs.mu.Unlock()
	if ok && cs.blockingConf&op != 0 {
		<-cs.block
	}
}

func (fs *blockingFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	baseFilename := fs.PathBase(name)
	fs.maybeBlock(baseFilename, blockingCreate)
	f, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	return &blockingFile{baseFilename: baseFilename, File: f, fs: fs}, nil
}

func (fs *blockingFS) OpenDir(name string) (vfs.File, error) {
	baseFilename := fs.PathBase(name)
	fs.maybeBlock(baseFilename, blockingOpenDir)
	f, err := fs.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &blockingFile{baseFilename: baseFilename, File: f, fs: fs}, nil
}

type blockingFile struct {
	baseFilename string
	vfs.File
	fs *blockingFS
}

var _ vfs.File = blockingFile{}

func (f blockingFile) Write(p []byte) (n int, err error) {
	f.fs.maybeBlock(f.baseFilename, blockingWrite)
	return f.File.Write(p)
}

func (f blockingFile) Sync() error {
	f.fs.maybeBlock(f.baseFilename, blockingSync)
	return f.File.Sync()
}

func (f blockingFile) SyncData() error {
	f.fs.maybeBlock(f.baseFilename, blockingSync)
	return f.File.SyncData()
}

func (f blockingFile) Close() error {
	f.fs.maybeBlock(f.baseFilename, blockingClose)
	return f.File.Close()
}

// TestFailoverWriterFlush tests Flush with blocked and failing I/O, before and
// after the writer switches directories.
func TestFailoverWriterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newBlockingFS(errorfs.Wrap(vfs.NewMem(), errorfs.ErrInjected.If(errorfs.PathMatch("sec/*"))))
		openDir := func(name string) dirAndFileHandle {
			require.NoError(t, fs.MkdirAll(name, 0o755))
			handle, err := fs.OpenDir(name)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, handle.Close()) })
			return dirAndFileHandle{Dir: Dir{Dirname: name, FS: fs}, File: handle}
		}
		primary, secondary := openDir("pri"), openDir("sec")
		stopper := newStopper()
		writer := newFailoverWriter(failoverWriterOpts{
			primaryDir:                  primary.Dir,
			secondaryDir:                secondary.Dir,
			timeSource:                  defaultTime{},
			logCreator:                  simpleLogCreator,
			preallocateSize:             func() int { return 0 },
			stopper:                     stopper,
			failoverWriteAndSyncLatency: prometheus.NewHistogram(prometheus.HistogramOpts{}),
			writerClosed:                func(logicalLogWithSizesEtc) {},
			writeWALSyncOffsets:         func() bool { return false },
		}, primary)
		synctest.Wait()
		startFlush := func() <-chan error {
			t.Helper()
			result := make(chan error, 1)
			go func() {
				_, err := writer.Flush()
				result <- err
			}()
			synctest.Wait()
			assert.Empty(t, result, "Flush returned while primary I/O was blocked")
			return result
		}

		primaryLog, secondaryLog := makeLogFilename(0, 0), makeLogFilename(0, 1)
		fs.setConf(primaryLog, blockingWrite)
		_, err := writer.WriteRecord([]byte("first"), SyncOptions{}, nil)
		require.NoError(t, err)
		beforeSwitch := startFlush()
		fs.setConf(secondaryLog, blockingCreate)
		require.NoError(t, writer.switchToNewDir(secondary))
		fs.setConf(primaryLog, blockingSync)
		synctest.Wait()
		assert.Len(t, beforeSwitch, 1, "a successful flush on the primary should survive the switch")

		syncOpts := SyncOptions{Done: &sync.WaitGroup{}, Err: new(error)}
		syncOpts.Done.Add(1)
		_, err = writer.WriteRecord([]byte("second"), syncOpts, nil)
		require.NoError(t, err)
		afterSwitch := startFlush()
		fs.setConf(primaryLog, 0)
		synctest.Wait()
		assert.Len(t, afterSwitch, 1, "syncing on the primary should wake Flush")

		fs.setConf(secondaryLog, 0)
		require.NoError(t, <-beforeSwitch)
		require.NoError(t, <-afterSwitch)
		_, closeErr := writer.Close()
		stopper.stop()
		require.EqualError(t, closeErr, errorfs.ErrInjected.Error())
		_, err = writer.Flush()
		require.ErrorIs(t, err, closeErr)
	})
}

// TestConcurrentWritersWithManyRecords tests (a) resizing of the recordQueue,
// (b) resizing of the SyncOptions in recordQueue.pop, (c) competition to pop
// with CAS failure, and resulting retries. (c) is observable in this test by
// adding print statements in recordQueue.pop.
func TestConcurrentWritersWithManyRecords(t *testing.T) {
	defer leaktest.AfterTest(t)()

	seed := *seed
	if seed == 0 {
		seed = time.Now().UnixNano()
		t.Logf("seed: %d", seed)
	}
	rng := rand.New(rand.NewPCG(0, uint64(seed)))
	records := make([][]byte, 20<<10)
	recordsMap := map[string]int{}
	for i := range records {
		records[i] = make([]byte, 50+rng.IntN(100))
		for {
			randStr(records[i], rng)
			if _, ok := recordsMap[string(records[i])]; ok {
				continue
			}
			recordsMap[string(records[i])] = i
			break
		}
	}
	const numLogWriters = 4
	memFS := vfs.NewCrashableMem()
	dirs := [numDirIndices]dirAndFileHandle{{Dir: Dir{Dirname: "pri"}}, {Dir: Dir{Dirname: "sec"}}}
	for _, dir := range dirs {
		require.NoError(t, memFS.MkdirAll(dir.Dirname, 0o755))
		f, err := memFS.OpenDir("")
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		require.NoError(t, f.Close())
	}
	bFS := newBlockingFS(memFS)
	for i := range dirs {
		dirs[i].FS = bFS
		f, err := bFS.OpenDir(dirs[i].Dirname)
		require.NoError(t, err)
		dirs[i].File = f
	}
	for i := range numLogWriters {
		bFS.setConf(makeLogFilename(0, LogNameIndex(i)), blockingWrite)
	}
	stopper := newStopper()
	logWriterCreated := make(chan struct{}, 100)
	queueSemChan := make(chan struct{}, len(records))
	dirIndex := 0
	ww := newFailoverWriter(failoverWriterOpts{
		wn:                          0,
		primaryDir:                  dirs[primaryDirIndex].Dir,
		secondaryDir:                dirs[secondaryDirIndex].Dir,
		timeSource:                  defaultTime{},
		logCreator:                  simpleLogCreator,
		preallocateSize:             func() int { return 0 },
		queueSemChan:                queueSemChan,
		stopper:                     stopper,
		failoverWriteAndSyncLatency: prometheus.NewHistogram(prometheus.HistogramOpts{}),
		writerClosed:                func(_ logicalLogWithSizesEtc) {},
		segmentClosed:               func(_ logicalLogWithSizesEtc) {},
		writerCreatedForTest:        logWriterCreated,
		writeWALSyncOffsets:         func() bool { return false },
	}, dirs[dirIndex])
	<-logWriterCreated // Wait for initial writer to be created.
	wg := &sync.WaitGroup{}
	switchInterval := len(records) / 4
	for i := range records {
		queueSemChan <- struct{}{}
		wg.Add(1)
		synco := SyncOptions{Done: wg, Err: new(error)}
		_, err := ww.WriteRecord(records[i], synco, nil)
		require.NoError(t, err)
		if i > 0 && i%switchInterval == 0 {
			dirIndex = (dirIndex + 1) % 2
			require.NoError(t, ww.switchToNewDir(dirs[dirIndex]))
			// switchToNewDir does not synchronously create the new writer, so wait
			// until the writer is created.
			<-logWriterCreated
		}
	}
	//nolint:forbidigo // No event marks that all writers are blocked; give them time to get there.
	time.Sleep(5 * time.Millisecond)
	for i := range numLogWriters {
		bFS.setConf(makeLogFilename(0, LogNameIndex(i)), 0)
	}
	_, err := ww.Close()
	require.NoError(t, err)
	wg.Wait()
	require.Eventually(t, func() bool {
		return len(queueSemChan) == 0
	}, 10*time.Second, time.Millisecond)
	stopper.stop()
	type indexInterval struct {
		first, last int
	}
	for i := range numLogWriters {
		func() {
			f, err := memFS.Open(memFS.PathJoin(dirs[i%2].Dirname, makeLogFilename(0, LogNameIndex(i))))
			if err != nil {
				t.Logf("file %d: %s", i, err.Error())
				return
			}
			defer func() { _ = f.Close() }()
			rr := record.NewReader(f, base.DiskFileNum(0))
			interval := indexInterval{}
			for {
				r, err := rr.Next()
				if err != nil {
					require.Equal(t, io.EOF, err)
					break
				}
				var bb strings.Builder
				_, err = io.Copy(&bb, r)
				require.NoError(t, err)
				index, ok := recordsMap[bb.String()]
				require.True(t, ok)
				if interval.first == interval.last {
					interval.first = index
					interval.last = index + 1
				} else {
					require.Equal(t, interval.last, index)
					interval.last++
				}
			}
			require.Equal(t, 0, interval.first)
			t.Logf("file %d: interval [%d, %d)", i, interval.first, interval.last)
			if i == numLogWriters-1 {
				require.Equal(t, len(records), interval.last)
			}
		}()
	}
}

var seed = flag.Int64("seed", 0, "a pseudorandom number generator seed")

func randStr(fill []byte, rng *rand.Rand) {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	const lettersLen = len(letters)
	for i := range fill {
		fill[i] = letters[rng.IntN(lettersLen)]
	}
}

// TestFailoverWriterManyRecords tests writing enough records to grow the record
// queue.
func TestFailoverWriterManyRecords(t *testing.T) {
	defer leaktest.AfterTest(t)()

	stopper := newStopper()
	memFS := vfs.NewMem()
	f, err := memFS.OpenDir("")
	require.NoError(t, err)
	dir := dirAndFileHandle{
		Dir:  Dir{FS: memFS, Dirname: ""},
		File: f,
	}
	w := newFailoverWriter(failoverWriterOpts{
		wn:                          1,
		primaryDir:                  dir.Dir,
		timeSource:                  defaultTime{},
		logCreator:                  simpleLogCreator,
		preallocateSize:             func() int { return 0 },
		stopper:                     stopper,
		failoverWriteAndSyncLatency: prometheus.NewHistogram(prometheus.HistogramOpts{}),
		writerClosed:                func(_ logicalLogWithSizesEtc) {},
		segmentClosed:               func(_ logicalLogWithSizesEtc) {},
		writeWALSyncOffsets:         func() bool { return false },
	}, dir)
	var buf [1]byte
	const count = 4 * initialBufferLen
	wg := &sync.WaitGroup{}
	wg.Add(count)
	for range count {
		_, err := w.WriteRecord(buf[:], SyncOptions{Done: wg, Err: new(error)}, nil)
		require.NoError(t, err)
	}
	_, err = w.Close()
	require.NoError(t, err)
	stopper.stop()
}

// TestRecordQueuePushAfterFull checks that a record pushed into the slot of the
// oldest popped record keeps its sync notification.
func TestRecordQueuePushAfterFull(t *testing.T) {
	var q recordQueue
	q.init(prometheus.NewHistogram(prometheus.HistogramOpts{}))
	// The last of these pushes fills the buffer without growing it.
	for range len(q.buffer) {
		q.push([]byte("x"), SyncOptions{}, nil, 0, 0, nil)
	}
	q.pop(0, nil)

	var wg sync.WaitGroup
	var err error
	wg.Add(1)
	index, _, _ := q.push([]byte("y"), SyncOptions{Done: &wg, Err: &err}, nil, 0, 0, nil)
	require.Equal(t, 1, q.pop(index, nil), "popped records with a sync notification")
	wg.Wait()
	require.NoError(t, err)
}

// TODO(sumeer): randomized error injection and delay injection test.
