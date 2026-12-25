// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package record

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	prometheusgo "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/humanize"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
	"github.com/quadrant-ch/pebble/v2/vfs/vfstest"
)

type syncErrorFile struct {
	vfs.File
	err error
}

func (f syncErrorFile) Sync() error {
	return f.err
}

// TestSyncQueue tests concurrent pushes to and pops from the sync queue.
func TestSyncQueue(t *testing.T) {
	var q syncQueue
	var closed atomic.Bool

	var flusherWG sync.WaitGroup
	flusherWG.Go(func() {
		for {
			if closed.Load() {
				return
			}
			head, tail, _ := q.load()
			if err := q.pop(head, tail, nil, nil); err != nil {
				t.Error(err)
			}
		}
	})

	var commitMu sync.Mutex
	var doneWG sync.WaitGroup
	for range SyncConcurrency {
		doneWG.Go(func() {
			for range 100 {
				wg := &sync.WaitGroup{}
				wg.Add(1)
				// syncQueue is a single-producer, single-consumer queue. We need to
				// provide mutual exclusion on the producer side.
				commitMu.Lock()
				q.push(wg, new(error))
				commitMu.Unlock()
				wg.Wait()
			}
		})
	}
	doneWG.Wait()

	closed.Store(true)
	flusherWG.Wait()
}

// TestFlusherCond tests that no signals of the flusher's condition variable are
// lost.
func TestFlusherCond(t *testing.T) {
	var mu sync.Mutex
	var c flusherCond
	var closed bool

	psq := &pendingSyncsWithSyncQueue{}
	c.init(&mu, psq)
	q := &psq.syncQueue

	var flusherWG sync.WaitGroup
	flusherWG.Go(func() {
		mu.Lock()
		defer mu.Unlock()

		for {
			for {
				if closed {
					return
				}
				if !q.empty() {
					break
				}
				c.Wait()
			}

			head, tail, _ := q.load()
			if err := q.pop(head, tail, nil, nil); err != nil {
				t.Error(err)
			}
		}
	})

	var commitMu sync.Mutex
	// NB: we're testing with low concurrency here, because what we want to
	// stress is that signalling of the flusherCond works
	// correctly. Specifically, we want to make sure that a signal is "lost",
	// causing the test to wedge.
	var doneWG sync.WaitGroup
	for range 2 {
		doneWG.Go(func() {
			for range 10000 {
				wg := &sync.WaitGroup{}
				wg.Add(1)
				// syncQueue is a single-producer, single-consumer queue. We need to
				// provide mutual exclusion on the producer side.
				commitMu.Lock()
				q.push(wg, new(error))
				commitMu.Unlock()
				c.Signal()
				wg.Wait()
			}
		})
	}
	doneWG.Wait()

	mu.Lock()
	closed = true
	c.Signal()
	mu.Unlock()
	flusherWG.Wait()
}

// TestSyncError tests that a sync error is returned to the waiter of a synced
// record.
func TestSyncError(t *testing.T) {
	mem := vfs.NewMem()
	f, err := mem.Create("log", vfs.WriteCategoryUnspecified)
	require.NoError(t, err)

	injectedErr := errors.New("injected error")
	w := NewLogWriter(syncErrorFile{f, injectedErr}, 0, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})

	syncRecord := func() {
		var syncErr error
		var syncWG sync.WaitGroup
		syncWG.Add(1)
		_, err = w.SyncRecord([]byte("hello"), &syncWG, &syncErr)
		require.NoError(t, err)
		syncWG.Wait()
		if !errors.Is(syncErr, injectedErr) {
			t.Fatalf("expected %v but found %v", injectedErr, syncErr)
		}
	}
	// First waiter receives error.
	syncRecord()
	// All subsequent waiters also receive the error.
	syncRecord()
	syncRecord()
}

type syncFile struct {
	writePos atomic.Int64
	syncPos  atomic.Int64
	buffer   bytes.Buffer
}

func (f *syncFile) Write(buf []byte) (int, error) {
	n := len(buf)
	f.writePos.Add(int64(n))
	f.buffer.Write(buf)
	return n, nil
}

func (f *syncFile) Sync() error {
	f.syncPos.Store(f.writePos.Load())
	return nil
}

// TestSyncRecord tests that a record is synced to the file when its sync
// completes.
func TestSyncRecord(t *testing.T) {
	f := &syncFile{}
	w := NewLogWriter(f, 0, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})

	var syncErr error
	for range 100000 {
		var syncWG sync.WaitGroup
		syncWG.Add(1)
		offset, err := w.SyncRecord([]byte("hello"), &syncWG, &syncErr)
		require.NoError(t, err)
		syncWG.Wait()
		require.NoError(t, syncErr)
		if v := f.writePos.Load(); offset != v {
			t.Fatalf("expected write pos %d, but found %d", offset, v)
		}
		if v := f.syncPos.Load(); offset != v {
			t.Fatalf("expected sync pos %d, but found %d", offset, v)
		}
	}
}

// TestSyncRecordWithSignalChan tests that each completed sync receives a value
// from the queue semaphore channel.
func TestSyncRecordWithSignalChan(t *testing.T) {
	f := &syncFile{}
	semChan := make(chan struct{}, 5)
	for range cap(semChan) {
		semChan <- struct{}{}
	}
	w := NewLogWriter(f, 0, LogWriterConfig{
		QueueSemChan:        semChan,
		WriteWALSyncOffsets: func() bool { return false },
	})
	require.Len(t, semChan, cap(semChan))
	var syncErr error
	for i := range 5 {
		var syncWG sync.WaitGroup
		syncWG.Add(1)
		_, err := w.SyncRecord([]byte("hello"), &syncWG, &syncErr)
		require.NoError(t, err)
		syncWG.Wait()
		require.NoError(t, syncErr)
		// The waitgroup is released before the channel is read, so wait if
		// necessary.
		require.Eventually(t, func() bool {
			return cap(semChan)-(i+1) == len(semChan)
		}, 10*time.Second, time.Millisecond)
	}
}

type fakeTimer struct {
	f func()
}

func (t *fakeTimer) Reset(_ time.Duration) bool {
	return false
}

func (t *fakeTimer) Stop() bool {
	return false
}

// TestMinSyncInterval tests that syncs are spaced by the minimum sync interval.
func TestMinSyncInterval(t *testing.T) {
	const minSyncInterval = 100 * time.Millisecond

	f := &syncFile{}
	w := NewLogWriter(f, 0, LogWriterConfig{
		WALMinSyncInterval: func() time.Duration {
			return minSyncInterval
		},
		WriteWALSyncOffsets: func() bool { return false },
	})

	var timer fakeTimer
	w.afterFunc = func(d time.Duration, f func()) syncTimer {
		if d != minSyncInterval {
			t.Fatalf("expected minSyncInterval %s, but found %s", minSyncInterval, d)
		}
		timer.f = f
		timer.Reset(d)
		return &timer
	}

	syncRecord := func(n int) *sync.WaitGroup {
		wg := &sync.WaitGroup{}
		wg.Add(1)
		_, err := w.SyncRecord(bytes.Repeat([]byte{'a'}, n), wg, new(error))
		require.NoError(t, err)
		return wg
	}

	// Sync one record which will cause the sync timer to kick in.
	syncRecord(1).Wait()

	startWritePos := f.writePos.Load()
	startSyncPos := f.syncPos.Load()

	// Write a bunch of large records. The sync position should not change
	// because we haven't triggered the timer. But note that the writes should
	// not block either even though syncing isn't being done.
	var wg *sync.WaitGroup
	for i := range 100 {
		wg = syncRecord(10000)
		if v := f.syncPos.Load(); startSyncPos != v {
			t.Fatalf("expected syncPos %d, but found %d", startSyncPos, v)
		}
		// NB: we can't use syncQueue.load() here as that will return 0,0 while the
		// syncQueue is blocked.
		syncQ := testutils.CheckedCast[*pendingSyncsWithSyncQueue](t, w.flusher.pendingSyncs)
		head, tail := syncQ.unpack(syncQ.headTail.Load())
		waiters := head - tail
		if waiters != uint32(i+1) {
			t.Fatalf("expected %d waiters, but found %d", i+1, waiters)
		}
	}

	require.Eventually(t, func() bool {
		return f.writePos.Load() > startWritePos
	}, 5*time.Second, time.Millisecond, "expected writePos > %d", startWritePos)

	// Fire the timer, and then wait for the last record to sync.
	timer.f()
	wg.Wait()

	if w, s := f.writePos.Load(), f.syncPos.Load(); w != s {
		t.Fatalf("expected syncPos %d, but found %d", s, w)
	}
}

// TestMinSyncIntervalClose tests closing the writer while a sync is delayed by
// the minimum sync interval.
func TestMinSyncIntervalClose(t *testing.T) {
	const minSyncInterval = 100 * time.Millisecond

	f := &syncFile{}
	w := NewLogWriter(f, 0, LogWriterConfig{
		WALMinSyncInterval: func() time.Duration {
			return minSyncInterval
		},
		WriteWALSyncOffsets: func() bool { return false },
	})

	var timer fakeTimer
	w.afterFunc = func(d time.Duration, f func()) syncTimer {
		if d != minSyncInterval {
			t.Fatalf("expected minSyncInterval %s, but found %s", minSyncInterval, d)
		}
		timer.f = f
		timer.Reset(d)
		return &timer
	}

	syncRecord := func(n int) *sync.WaitGroup {
		wg := &sync.WaitGroup{}
		wg.Add(1)
		_, err := w.SyncRecord(bytes.Repeat([]byte{'a'}, n), wg, new(error))
		require.NoError(t, err)
		return wg
	}

	// Sync one record which will cause the sync timer to kick in.
	syncRecord(1).Wait()

	// Syncing another record will not complete until the timer is fired OR the
	// writer is closed.
	wg := syncRecord(1)
	require.NoError(t, w.Close())
	wg.Wait()
}

type syncFileWithWait struct {
	f       syncFile
	writeWG sync.WaitGroup
	syncWG  sync.WaitGroup
}

func (f *syncFileWithWait) Write(buf []byte) (int, error) {
	f.writeWG.Wait()
	return f.f.Write(buf)
}

func (f *syncFileWithWait) Sync() error {
	f.syncWG.Wait()
	return f.f.Sync()
}

// TestLogWriterFlush tests that Flush waits until buffered records are written,
// without syncing them.
func TestLogWriterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		file := &syncFileWithWait{}
		writer := NewLogWriter(file, 0, LogWriterConfig{WriteWALSyncOffsets: func() bool { return false }})
		synctest.Wait()
		file.writeWG.Add(1)
		offset, err := writer.WriteRecord([]byte("buffered"))
		require.NoError(t, err)
		result := make(chan error, 1)
		go func() {
			_, err := writer.Flush()
			result <- err
		}()
		synctest.Wait()
		if len(result) != 0 {
			t.Error("Flush returned before the underlying write")
		}
		file.writeWG.Done()
		require.NoError(t, <-result)
		require.Equal(t, offset, file.f.writePos.Load())
		require.Zero(t, file.f.syncPos.Load())
		require.NoError(t, writer.Close())
	})
}

// TestMetricsWithoutSync tests the writer's metrics when no syncs are
// requested.
func TestMetricsWithoutSync(t *testing.T) {
	f := &syncFileWithWait{}
	f.writeWG.Add(1)
	w := NewLogWriter(f, 0, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})
	offset, err := w.SyncRecord([]byte("hello"), nil, nil)
	require.NoError(t, err)
	const recordSize = 16
	require.EqualValues(t, recordSize, offset)
	// We have 512KB of buffer capacity, and 5 bytes + overhead = 16 bytes for
	// each record. Write 28 * 1024 records to fill it up to 87.5%. This
	// constitutes ~14 blocks (each 32KB).
	const numRecords = 28 << 10
	for range numRecords {
		_, err = w.SyncRecord([]byte("hello"), nil, nil)
		require.NoError(t, err)
	}
	// Unblock the flush loop. It will run once or twice to write these blocks,
	// plus may run one more time due to the Close, so up to 3 runs. So ~14
	// blocks flushed over up to 3 runs.
	f.writeWG.Done()
	require.NoError(t, w.Close())
	m := w.Metrics()
	// Mean is >= 4 filled blocks.
	require.LessOrEqual(t, float64(4), m.PendingBufferLen.Mean())
	// None of these writes asked to be synced.
	require.Equal(t, 0, int(m.SyncQueueLen.Mean()))
	require.Less(t, int64(numRecords*recordSize), m.WriteThroughput.Bytes)
}

// TestMetricsWithSync tests the writer's metrics when syncs are requested.
func TestMetricsWithSync(t *testing.T) {
	f := &syncFileWithWait{}
	f.syncWG.Add(1)
	syncLatencyMicros := prometheus.NewHistogram(prometheus.HistogramOpts{
		Buckets: []float64{0,
			float64(time.Millisecond),
			float64(2 * time.Millisecond),
			float64(3 * time.Millisecond),
			float64(4 * time.Millisecond),
			float64(5 * time.Millisecond),
			float64(6 * time.Millisecond),
			float64(7 * time.Millisecond),
			float64(8 * time.Millisecond),
			float64(9 * time.Millisecond),
			float64(10 * time.Millisecond)},
	})

	w := NewLogWriter(f, 0, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
		WALFileOpHistogram:  syncLatencyMicros,
	})
	var wg sync.WaitGroup
	wg.Add(100)
	for range 100 {
		var syncErr error
		_, err := w.SyncRecord([]byte("hello"), &wg, &syncErr)
		require.NoError(t, err)
	}

	const syncLatency = 100 * time.Millisecond
	go func() {
		//nolint:forbidigo // The sleep is the sync latency that the test measures.
		time.Sleep(syncLatency)
		// Unblock the flush loop. It may have run once or twice for these writes,
		// plus may run one more time due to the Close, so up to 3 runs. So 100
		// elements in the sync queue, spread over up to 3 runs.
		f.syncWG.Done()
	}()

	// Close() will only return after flushing is finished.
	require.NoError(t, w.Close())

	m := w.Metrics()
	require.LessOrEqual(t, float64(30), m.SyncQueueLen.Mean())

	writeTo := &prometheusgo.Metric{}
	require.NoError(t, syncLatencyMicros.Write(writeTo))
	for i := 0; i < 100; i += 10 {
		t.Logf("%d%%: %v", i, valueAtQuantileWindowed(writeTo.GetHistogram(), float64(i)))
	}
	// Allow for some inaccuracy in sleep and for two syncs, one of which was
	// fast.
	require.LessOrEqual(t, float64(syncLatency/(2*time.Microsecond)),
		valueAtQuantileWindowed(writeTo.GetHistogram(), 90))
	require.LessOrEqual(t, syncLatency/2, m.WriteThroughput.WorkDuration)
}

func valueAtQuantileWindowed(histogram *prometheusgo.Histogram, q float64) float64 {
	buckets := histogram.GetBucket()
	n := float64(histogram.GetSampleCount())
	if n == 0 {
		return 0
	}

	// NB: The 0.5 is added for rounding purposes; it helps in cases where
	// SampleCount is small.
	rank := uint64(((q / 100) * n) + 0.5)

	// Since we are missing the +Inf bucket, CumulativeCounts may never exceed
	// rank. By omitting the highest bucket we have from the search, the failed
	// search will land on that last bucket and we don't have to do any special
	// checks regarding landing on a non-existent bucket.
	b := sort.Search(len(buckets)-1, func(i int) bool { return buckets[i].GetCumulativeCount() >= rank })

	var (
		bucketStart float64 // defaults to 0, which we assume is the lower bound of the smallest bucket.
		bucketEnd   = buckets[b].GetUpperBound()
		count       = buckets[b].GetCumulativeCount()
	)

	// Calculate the linearly interpolated value within the bucket.
	if b > 0 {
		bucketStart = buckets[b-1].GetUpperBound()
		count -= buckets[b-1].GetCumulativeCount()
		rank -= buckets[b-1].GetCumulativeCount()
	}
	val := bucketStart + (bucketEnd-bucketStart)*(float64(rank)/float64(count))
	if math.IsNaN(val) || math.IsInf(val, -1) {
		return 0
	}

	// Should not extrapolate past the upper bound of the largest bucket.
	//
	// NB: SampleCount includes the implicit +Inf bucket but the
	// buckets[len(buckets)-1].UpperBound refers to the largest bucket defined
	// by us -- the client library doesn't give us access to the +Inf bucket
	// which Prometheus uses under the hood. With a high enough quantile, the
	// val computed further below surpasses the upper bound of the largest
	// bucket. Using that interpolated value feels wrong since we'd be
	// extrapolating. Also, for specific metrics if we see our q99 values to be
	// hitting the top-most bucket boundary, that's an indication for us to
	// choose better buckets for more accuracy. It's also worth noting that the
	// prometheus client library does the same thing when the resulting value is
	// in the +Inf bucket, whereby they return the upper bound of the second
	// last bucket -- see [1].
	//
	// [1]: https://github.com/prometheus/prometheus/blob/d9162189/promql/quantile.go#L103.
	if val > buckets[len(buckets)-1].GetUpperBound() {
		return buckets[len(buckets)-1].GetUpperBound()
	}

	return val
}

// TestQueueWALBlocks tests queueing many un-flushed WAL blocks when syncing is
// blocked.
func TestQueueWALBlocks(t *testing.T) {
	blockWriteCh := make(chan struct{}, 1)
	f := errorfs.WrapFile(vfstest.DiscardFile, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpFileWrite {
			<-blockWriteCh
		}
		return nil
	}))
	w := NewLogWriter(f, 0, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return false },
	})
	const numBlocks = 1024
	var b [blockSize]byte
	var logSize int64
	for range numBlocks {
		var err error
		logSize, err = w.SyncRecord(b[:], nil, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	close(blockWriteCh)
	require.NoError(t, w.Close())

	m := w.Metrics()
	t.Logf("LogSize is %s", humanize.Bytes.Int64(logSize))
	t.Logf("Mean pending buffer len is %.2f", m.PendingBufferLen.Mean())
	require.GreaterOrEqual(t, logSize, int64(numBlocks*blockSize))
}

// TestPendingSyncsWithHighestSyncIndex tests the pending sync queue that tracks
// only the highest index.
func TestPendingSyncsWithHighestSyncIndex(t *testing.T) {
	var psi PendingSyncIndex
	psi.Index = NoSyncIndex
	require.True(t, psi.empty())
	require.False(t, psi.syncRequested())
	psi.Index = 0
	require.False(t, psi.empty())
	require.True(t, psi.syncRequested())

	type indexAndErr struct {
		PendingSyncIndex
		error
	}
	var cbValues []indexAndErr
	var q pendingSyncsWithHighestSyncIndex
	q.init(func(doneSync PendingSyncIndex, err error) {
		cbValues = append(cbValues, indexAndErr{PendingSyncIndex: doneSync, error: err})
	})
	require.True(t, q.empty())
	q.push(&psi)
	require.False(t, q.empty())
	require.Equal(t, int64(0), q.load())
	require.Equal(t, int64(0), testutils.CheckedCast[*PendingSyncIndex](t, q.snapshotForPop()).Index)
	q.setBlocked()
	require.True(t, q.empty())
	require.Equal(t, int64(NoSyncIndex), q.load())
	require.Equal(t, int64(NoSyncIndex), testutils.CheckedCast[*PendingSyncIndex](t, q.snapshotForPop()).Index)
	q.clearBlocked()
	require.False(t, q.empty())
	require.Equal(t, int64(0), q.load())

	const highestIndex = 100
	testErr := errors.New("test error")
	// Goroutine that pops.
	var popDone sync.WaitGroup
	popDone.Go(func() {
		var poppedIndex int64
		for poppedIndex != highestIndex {
			if q.empty() {
				continue
			}
			snap := q.snapshotForPop()
			require.False(t, snap.empty())
			poppedIndex = testutils.CheckedCast[*PendingSyncIndex](t, snap).Index
			require.NotEqual(t, int64(NoSyncIndex), poppedIndex)
			var err error
			// Inject error for all even index pops.
			if poppedIndex%2 == 0 {
				err = testErr
			}
			require.NoError(t, q.pop(snap, err))
		}
	})
	// Goroutine that pushes.
	go func() {
		// Already pushed 0, so start at index 1.
		for i := 1; i <= highestIndex; i++ {
			psi.Index = int64(i)
			q.push(&psi)
			// Randomly inject sleep, to allow pop to catch up, so that highestIndex
			// doesn't overwrite everything. With this, we see some sparseness of
			// indices in pops, but we get enough popped indices.
			if rand.IntN(2) == 0 {
				//nolint:forbidigo // The random pauses vary how far the popping goroutine lags behind.
				time.Sleep(time.Millisecond)
			}
		}
	}()
	popDone.Wait()
	latestValue := int64(NoSyncIndex)
	for _, cbVal := range cbValues {
		if cbVal.Index%2 == 0 {
			require.Equal(t, testErr, cbVal.error)
		} else {
			require.NoError(t, cbVal.error)
		}
		require.Less(t, latestValue, cbVal.Index)
		latestValue = cbVal.Index
	}
	require.Equal(t, int64(highestIndex), latestValue)
}

// TestSyncRecordGeneralized tests the external sync callback for synced records
// and for records that are synced on close.
func TestSyncRecordGeneralized(t *testing.T) {
	f := &syncFile{}
	// Write two records, where the first one requests a sync. The callback
	// should execute for both since the second is synced on close.
	lastSync := int64(-1)
	cbChan := make(chan struct{}, 2)
	w := NewLogWriter(f, 0, LogWriterConfig{
		ExternalSyncQueueCallback: func(doneSync PendingSyncIndex, err error) {
			require.NoError(t, err)
			require.Equal(t, lastSync+1, doneSync.Index)
			lastSync++
			cbChan <- struct{}{}
		},
		WriteWALSyncOffsets: func() bool { return false },
	})
	offset, err := w.SyncRecordGeneralized([]byte("hello"), &PendingSyncIndex{})
	require.NoError(t, err)
	<-cbChan
	require.Equal(t, offset, f.writePos.Load())
	require.Equal(t, offset, f.syncPos.Load())

	offset, err = w.SyncRecordGeneralized([]byte("world"), &PendingSyncIndex{Index: NoSyncIndex})
	require.NoError(t, err)
	//nolint:forbidigo // No event marks that a sync did not happen; give a wrong one time to appear.
	time.Sleep(5 * time.Millisecond)
	select {
	case <-cbChan:
		t.Fatalf("should not sync")
	default:
	}
	if f.writePos.Load() == offset {
		require.NotEqual(t, f.writePos.Load(), f.syncPos.Load())
	}
	require.NoError(t, w.CloseWithLastQueuedRecord(PendingSyncIndex{Index: 1}))
	<-cbChan
	require.Equal(t, int64(1), lastSync)
	require.Equal(t, f.syncPos.Load(), f.writePos.Load())
}

type syncFileWithError struct {
	syncFile
	err error
}

func (f *syncFileWithError) Sync() error {
	if f.err != nil {
		return f.err
	}
	return f.syncFile.Sync()
}

// TestSyncRecordGeneralizedWithCloseError tests that the external sync callback
// receives an error that occurs when syncing on close.
func TestSyncRecordGeneralizedWithCloseError(t *testing.T) {
	f := &syncFileWithError{}
	// Write two records, where the first one requests a sync. The callback
	// should execute for both since the second attempts to sync on close. The
	// sync on close gets an error, so the callback has an error too.
	lastSync := int64(-1)
	cbChan := make(chan struct{}, 2)
	w := NewLogWriter(f, 0, LogWriterConfig{
		ExternalSyncQueueCallback: func(doneSync PendingSyncIndex, err error) {
			if doneSync.Index == 1 {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, lastSync+1, doneSync.Index)
			lastSync++
			cbChan <- struct{}{}
		},
		WriteWALSyncOffsets: func() bool { return false },
	})
	offset, err := w.SyncRecordGeneralized([]byte("hello"), &PendingSyncIndex{})
	require.NoError(t, err)
	<-cbChan
	require.Equal(t, offset, f.writePos.Load())
	require.Equal(t, offset, f.syncPos.Load())

	// Set error for next sync.
	f.err = errorfs.ErrInjected
	offset, err = w.SyncRecordGeneralized([]byte("world"), &PendingSyncIndex{Index: NoSyncIndex})
	require.NoError(t, err)
	//nolint:forbidigo // No event marks that a sync did not happen; give a wrong one time to appear.
	time.Sleep(5 * time.Millisecond)
	select {
	case <-cbChan:
		t.Fatalf("should not sync")
	default:
	}
	if f.writePos.Load() == offset {
		require.NotEqual(t, f.writePos.Load(), f.syncPos.Load())
	}
	require.Error(t, w.CloseWithLastQueuedRecord(PendingSyncIndex{Index: 1}))
	<-cbChan
	require.Equal(t, int64(1), lastSync)
	require.Less(t, f.syncPos.Load(), f.writePos.Load())
}

func writeWALSyncRecords(t *testing.T, numRecords int, recordSizes []int) *syncFile {
	f := &syncFile{}
	w := NewLogWriter(f, 1, LogWriterConfig{
		WriteWALSyncOffsets: func() bool { return true },
	})
	var syncErr error
	for i := range numRecords {
		var syncWG sync.WaitGroup
		syncWG.Add(1)
		data := []byte(strings.Repeat(strconv.Itoa(i%10), recordSizes[i]))
		offset, err := w.SyncRecord(data, &syncWG, &syncErr)
		require.NoError(t, err)
		syncWG.Wait()
		require.NoError(t, syncErr)
		if v := f.writePos.Load(); offset != v {
			t.Fatalf("expected write pos %d, but found %d", offset, v)
		}
		if v := f.syncPos.Load(); offset != v {
			t.Fatalf("expected sync pos %d, but found %d", offset, v)
		}
	}
	return f
}

func validateWALSyncRecords(t *testing.T, buf *bytes.Buffer) {
	var largestOffset uint64
	i := 0
	bufBytes := (*buf).Bytes()
	for i < len(bufBytes) {
		if blockSize-(i%blockSize) < walSyncHeaderSize {
			i += blockSize - (i % blockSize)
			continue
		}

		checksum := binary.LittleEndian.Uint32(bufBytes[i+0 : i+4])
		length := binary.LittleEndian.Uint16(bufBytes[i+4 : i+6])
		chunkEncoding := bufBytes[i+6]
		logNum := binary.LittleEndian.Uint32(bufBytes[i+7 : i+11])

		// Reader and Writer have a logNum of 1, so a logNum of 2 is EOF.
		if logNum == 2 {
			// reached EOF trailer.
			if checksum != 0 && length != 0 {
				t.Fatal("Mismatched logNum but not EOF trailer")
			}
			break
		}
		offset := binary.LittleEndian.Uint64(bufBytes[i+11 : i+19])
		if offset < largestOffset {
			t.Fatal("Expected monotonitcally increasing offsets.")
		}
		largestOffset = offset
		headerFormat := headerFormatMappings[chunkEncoding]
		headerSize := headerFormat.headerSize
		i += headerSize + int(length)
	}

	r := NewReader(bytes.NewBuffer(bufBytes), 1)
	for {
		rr, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Error Next(): %v", err)
		}
		_, err = io.ReadAll(rr)
		if err != nil {
			t.Fatalf("Error Next(): %v", err)
		}
	}
}

// TestWALSyncOffsetSimple tests the sync offsets that are written with records
// that fill a block.
func TestWALSyncOffsetSimple(t *testing.T) {
	recordSizes := make([]int, 0, 1000)
	for range 1000 {
		recordSizes = append(recordSizes, blockSize-walSyncHeaderSize)
	}
	f := writeWALSyncRecords(t, len(recordSizes), recordSizes)
	validateWALSyncRecords(t, &f.buffer)
}

// TestWALSyncOffsetRandom tests the sync offsets that are written with records
// of random sizes.
func TestWALSyncOffsetRandom(t *testing.T) {
	recordSizes := make([]int, 0, 1000)
	for range 1000 {
		recordSizes = append(recordSizes, 1+rand.IntN(blockSize-walSyncHeaderSize))
	}
	f := writeWALSyncRecords(t, len(recordSizes), recordSizes)
	validateWALSyncRecords(t, &f.buffer)
}

// BenchmarkQueueWALBlocks exercises queueing within the LogWriter. It can be
// useful to measure allocations involved when flushing is slow enough to
// accumulate a large backlog fo queued blocks.
func BenchmarkQueueWALBlocks(b *testing.B) {
	const dataVolume = 64 << 20 /* 64 MB */
	for _, writeSize := range []int64{64, 512, 1024, 2048, 32768} {
		b.Run(fmt.Sprintf("record-size=%s", humanize.Bytes.Int64(writeSize)), func(b *testing.B) {
			record := make([]byte, writeSize)
			numRecords := int(dataVolume / writeSize)

			for range b.N {
				b.StopTimer()
				blockWriteCh := make(chan struct{}, 1)
				f := errorfs.WrapFile(vfstest.DiscardFile, errorfs.InjectorFunc(func(op errorfs.Op) error {
					if op.Kind == errorfs.OpFileWrite {
						<-blockWriteCh
					}
					return nil
				}))
				w := NewLogWriter(f, 0, LogWriterConfig{
					WriteWALSyncOffsets: func() bool { return false },
				})

				b.StartTimer()
				for n := numRecords; n > 0; n-- {
					if _, err := w.SyncRecord(record, nil, nil); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()

				b.SetBytes(dataVolume)
				close(blockWriteCh)
				require.NoError(b, w.Close())
			}
		})
	}
}

// BenchmarkWriteWALBlocksAllocs exercises the PendingSync and related
// interfaces for the generalized write path, to ensure there are no extra
// allocations.
func BenchmarkWriteWALBlocksAllocs(b *testing.B) {
	const dataVolume = 64 << 20 /* 64 MB */
	writeSize := 64
	record := make([]byte, writeSize)
	numRecords := dataVolume / writeSize

	for range b.N {
		b.StopTimer()
		f := vfstest.DiscardFile
		w := NewLogWriter(f, 0, LogWriterConfig{
			ExternalSyncQueueCallback: func(_ PendingSyncIndex, _ error) {},
			WriteWALSyncOffsets:       func() bool { return false },
		})

		var psi PendingSyncIndex
		b.StartTimer()
		for i := range numRecords {
			psi.Index = int64(i)
			if _, err := w.SyncRecordGeneralized(record, &psi); err != nil {
				b.Fatal(err)
			}
		}
		// Close to ensure everything is written.
		require.NoError(b, w.CloseWithLastQueuedRecord(psi))
		b.StopTimer()
		b.SetBytes(dataVolume)
	}
}

// walSyncChunk describes a WAL sync chunk of a log.
type walSyncChunk struct {
	// pos is the offset of the chunk header in the log.
	pos int
	// encoding is the chunk encoding byte.
	encoding byte
	// syncedOffset is the synced offset encoded in the chunk header.
	syncedOffset uint64
}

// parseWALSyncChunks returns the chunks of a log with log number 1 that was
// written with WAL sync chunks, up to its EOF trailer.
func parseWALSyncChunks(t *testing.T, log []byte) []walSyncChunk {
	t.Helper()
	var chunks []walSyncChunk
	for i := 0; i < len(log); {
		if rem := blockSize - i%blockSize; rem < walSyncHeaderSize {
			i += rem
			continue
		}
		length := binary.LittleEndian.Uint16(log[i+4 : i+6])
		encoding := log[i+6]
		if binary.LittleEndian.Uint32(log[i+7:i+11]) != 1 {
			// EOF trailer.
			break
		}
		require.GreaterOrEqual(t, encoding, byte(walSyncFullChunkEncoding), "chunk at %d", i)
		require.LessOrEqual(t, encoding, byte(walSyncLastChunkEncoding), "chunk at %d", i)
		chunks = append(chunks, walSyncChunk{
			pos:          i,
			encoding:     encoding,
			syncedOffset: binary.LittleEndian.Uint64(log[i+11 : i+19]),
		})
		i += walSyncHeaderSize + int(length)
	}
	return chunks
}

// readAllRecords reads a log with log number 1 until the first error. It
// returns the records read and the error, which is [io.EOF] if the log ended
// cleanly.
func readAllRecords(log []byte) ([][]byte, error) {
	r := NewReader(bytes.NewReader(log), 1)
	var recs [][]byte
	for {
		rr, err := r.Next()
		if err != nil {
			return recs, err
		}
		b, err := io.ReadAll(rr)
		if err != nil {
			return recs, err
		}
		recs = append(recs, b)
	}
}

// walSyncConfig returns a LogWriterConfig that writes WAL sync chunks.
func walSyncConfig() LogWriterConfig {
	var cfg LogWriterConfig
	cfg.WriteWALSyncOffsets = func() bool { return true }
	return cfg
}

// syncRecordAndWait writes a record of size bytes of c, waits for its sync
// and returns the offset past the record and the sync error.
func syncRecordAndWait(t *testing.T, w *LogWriter, c byte, size int) (end int64, syncErr error) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Add(1)
	end, err := w.SyncRecord(bytes.Repeat([]byte{c}, size), &wg, &syncErr)
	require.NoError(t, err)
	wg.Wait()
	return end, syncErr
}

// TestWALSyncedOffsetCoversFullBlocks checks that the synced offset a
// LogWriter publishes, and encodes in WAL sync chunk headers, counts every
// byte that a sync made durable: full blocks queued for flushing as well as
// the partial final block.
func TestWALSyncedOffsetCoversFullBlocks(t *testing.T) {
	t.Parallel()
	cases := map[string][]int{
		// Records larger than a block: each sync writes full blocks and a
		// partial final block.
		"large-records": {36 << 10, 36 << 10, 36 << 10, 36 << 10, 36 << 10, 36 << 10},
		// Records that fill blocks exactly: each sync writes only full blocks.
		"exact-blocks": {
			blockSize - walSyncHeaderSize,
			2 * (blockSize - walSyncHeaderSize),
			blockSize - walSyncHeaderSize,
		},
		// A partially flushed block that a later record completes, followed by a
		// record spanning several blocks.
		"partial-then-spanning": {256, blockSize, 1024, 3 * blockSize, 100, blockSize + 1, 10},
	}
	for name, sizes := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := new(syncFile)
			w := NewLogWriter(f, 1, walSyncConfig())
			// ends[i] is the log offset just past record i.
			ends := make([]int64, len(sizes))
			for i, size := range sizes {
				end, syncErr := syncRecordAndWait(t, w, 'x', size)
				require.NoError(t, syncErr)
				require.Equal(t, end, f.syncPos.Load(), "record %d", i)
				require.EqualValues(t, end, w.syncedOffset.Load(), "record %d", i)
				ends[i] = end
			}
			require.NoError(t, w.Close())

			// Every chunk of record i encodes the offset synced before record i
			// was written: the end of record i-1.
			rec := 0
			for _, c := range parseWALSyncChunks(t, f.buffer.Bytes()) {
				var want int64
				if rec > 0 {
					want = ends[rec-1]
				}
				require.EqualValues(t, want, c.syncedOffset, "record %d chunk at %d", rec, c.pos)
				if c.encoding == walSyncFullChunkEncoding || c.encoding == walSyncLastChunkEncoding {
					rec++
				}
			}
			require.Len(t, sizes, rec)
		})
	}
}

// TestWALSyncedOffsetDetectsCorruption checks that damage to a synced record
// is reported as corruption when a later block holds a chunk whose synced
// offset covers the damage, instead of being read as an incomplete tail.
func TestWALSyncedOffsetDetectsCorruption(t *testing.T) {
	t.Parallel()
	const numRecords = 6
	f := new(syncFile)
	w := NewLogWriter(f, 1, walSyncConfig())
	starts := make([]int64, numRecords)
	for i := range numRecords {
		starts[i] = w.Size()
		_, syncErr := syncRecordAndWait(t, w, 'x', 36<<10)
		require.NoError(t, syncErr)
	}
	require.NoError(t, w.Close())
	log := f.buffer.Bytes()

	recs, err := readAllRecords(log)
	require.ErrorIs(t, err, io.EOF)
	require.Len(t, recs, numRecords)

	// Damage the first payload byte of each record but the last. The chunks of
	// the following record lie in later blocks and encode a synced offset past
	// the damage.
	for i := range numRecords - 1 {
		damaged := bytes.Clone(log)
		damaged[starts[i]+walSyncHeaderSize] ^= 0xff
		recs, err := readAllRecords(damaged)
		require.ErrorIs(t, err, ErrInvalidChunk, "record %d", i)
		require.Len(t, recs, i, "record %d", i)
	}

	// Damage to the last record is indistinguishable from an incomplete tail:
	// no later chunk records that it was synced.
	damaged := bytes.Clone(log)
	damaged[starts[numRecords-1]+walSyncHeaderSize] ^= 0xff
	recs, err = readAllRecords(damaged)
	require.ErrorIs(t, err, ErrUnexpectedEOF)
	require.Len(t, recs, numRecords-1)
}

// TestWALSyncedOffsetPublishedBeforeNotify checks that the synced offset is
// published before sync waiters are notified, so a record written in
// response to a completed sync encodes that sync.
func TestWALSyncedOffsetPublishedBeforeNotify(t *testing.T) {
	t.Parallel()
	f := new(syncFile)
	var w *LogWriter
	// observed receives the synced offset seen by each sync notification.
	observed := make(chan uint64, 1)
	cfg := walSyncConfig()
	cfg.ExternalSyncQueueCallback = func(_ PendingSyncIndex, err error) {
		require.NoError(t, err)
		observed <- w.syncedOffset.Load()
	}
	w = NewLogWriter(f, 1, cfg)
	sizes := []int{100, 2 * blockSize, 36 << 10, blockSize - walSyncHeaderSize, 10}
	for i, size := range sizes {
		end, err := w.SyncRecordGeneralized(bytes.Repeat([]byte{'x'}, size), &PendingSyncIndex{Index: int64(i)})
		require.NoError(t, err)
		require.EqualValues(t, end, <-observed, "record %d", i)
	}
	require.NoError(t, w.Close())
}

// TestWALSyncedOffsetAfterUnsyncedBlocks checks that blocks flushed without a
// sync are counted by the next sync.
func TestWALSyncedOffsetAfterUnsyncedBlocks(t *testing.T) {
	t.Parallel()
	f := new(syncFile)
	w := NewLogWriter(f, 1, walSyncConfig())
	// Two full blocks and a partial block, flushed without a sync.
	unsyncedEnd, err := w.WriteRecord(bytes.Repeat([]byte{'x'}, 2*blockSize+100))
	require.NoError(t, err)
	written, err := w.Flush()
	require.NoError(t, err)
	require.Equal(t, unsyncedEnd, written)
	require.Equal(t, unsyncedEnd, f.writePos.Load())
	require.Zero(t, w.syncedOffset.Load())

	end, syncErr := syncRecordAndWait(t, w, 'y', 256)
	require.NoError(t, syncErr)
	require.Equal(t, end, f.syncPos.Load())
	require.EqualValues(t, end, w.syncedOffset.Load())
	require.NoError(t, w.Close())
}

// TestWALSyncedOffsetSyncFailure checks that a failed sync does not advance
// the synced offset and that its waiters receive the error.
func TestWALSyncedOffsetSyncFailure(t *testing.T) {
	t.Parallel()
	f := new(syncFileWithError)
	w := NewLogWriter(f, 1, walSyncConfig())
	end, syncErr := syncRecordAndWait(t, w, 'x', 36<<10)
	require.NoError(t, syncErr)
	require.EqualValues(t, end, w.syncedOffset.Load())

	f.err = errorfs.ErrInjected
	_, syncErr = syncRecordAndWait(t, w, 'x', 36<<10)
	require.ErrorIs(t, syncErr, errorfs.ErrInjected)
	require.EqualValues(t, end, w.syncedOffset.Load())

	// The error is sticky: later syncs fail and the offset stays.
	f.err = nil
	_, syncErr = syncRecordAndWait(t, w, 'x', 10)
	require.ErrorIs(t, syncErr, errorfs.ErrInjected)
	require.EqualValues(t, end, w.syncedOffset.Load())
	require.ErrorIs(t, w.Close(), errorfs.ErrInjected)
}

// chunkTypes is a file that keeps the type of the first chunk of each log.
type chunkTypes struct {
	first byte
	size  int64
}

func (c *chunkTypes) Write(p []byte) (int, error) {
	if c.size == 0 {
		c.first = p[6]
	}
	c.size += int64(len(p))
	return len(p), nil
}

// TestLogWriterLargeRecord proves that the first chunk of a record of 2 GiB does
// not claim to be the whole record. A reader would end the record there.
func TestLogWriterLargeRecord(t *testing.T) {
	if strconv.IntSize < 64 || buildtags.Race || testing.Short() {
		t.Skip("a record of 2 GiB does not fit, or the race detector needs several GiB for it")
	}
	// A constant length would not compile for 32 bits.
	size := int64(1) << 31
	record := make([]byte, size)
	for _, tc := range []struct {
		name        string
		syncOffsets bool
		first       byte
	}{
		{"recyclable", false, recyclableFirstChunkEncoding},
		{"wal-sync", true, walSyncFirstChunkEncoding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f chunkTypes
			w := NewLogWriter(&f, 1, LogWriterConfig{WriteWALSyncOffsets: func() bool { return tc.syncOffsets }})
			_, err := w.WriteRecord(record)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			require.Equal(t, tc.first, f.first)
			require.Greater(t, f.size, int64(len(record)))
		})
	}
}
