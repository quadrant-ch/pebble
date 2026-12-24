// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/testutils"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

// The tests in this file check durability guarantees that applications rely on.
// Each test keeps its own record of the expected state instead of trusting the
// database.

// contractOracle records the logical state after each commit.
type contractOracle struct {
	state  map[string]string
	digest []string
}

// newContractOracle returns an oracle for an empty store.
func newContractOracle() *contractOracle {
	o := &contractOracle{state: make(map[string]string), digest: nil}
	o.commit()
	return o
}

// stateDigest returns a canonical description of the current state.
func (o *contractOracle) stateDigest() string {
	keys := make([]string, 0, len(o.state))
	for k := range o.state {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%s\n", k, o.state[k])
	}
	return b.String()
}

// commit records the state after a commit and returns the number of commits.
func (o *contractOracle) commit() int {
	o.digest = append(o.digest, o.stateDigest())
	return len(o.digest) - 1
}

// prefix returns the largest number of commits whose state equals digest, or
// -1 if no commit prefix matches.
func (o *contractOracle) prefix(digest string) int {
	for i, d := range slices.Backward(o.digest) {
		if d == digest {
			return i
		}
	}
	return -1
}

// readDigest returns the canonical description of the database contents.
func readDigest(t *testing.T, d *pebble.DB) string {
	t.Helper()
	iter, err := d.NewIter(nil)
	require.NoError(t, err)
	var b strings.Builder
	for valid := iter.First(); valid; valid = iter.Next() {
		fmt.Fprintf(&b, "%s=%s\n", iter.Key(), iter.Value())
	}
	require.NoError(t, iter.Close())
	return b.String()
}

// memOptions returns options for a store on fs at the minimum supported format.
func memOptions(t *testing.T, fs vfs.FS) *pebble.Options {
	opts := new(pebble.Options)
	opts.FS = fs
	opts.FormatMajorVersion = pebble.FormatMinSupported
	opts.Logger = testutils.Logger{T: t}
	return opts
}

// writeRandomBatch fills b with one to four random sets, point deletions and
// range deletions, and applies them to the oracle.
func writeRandomBatch(t *testing.T, rng *rand.Rand, b *pebble.Batch, o *contractOracle, value string) {
	t.Helper()
	key := func() string { return fmt.Sprintf("k%02d", rng.IntN(40)) }
	for range 1 + rng.IntN(4) {
		switch r := rng.IntN(10); {
		case r < 6:
			k := key()
			require.NoError(t, b.Set([]byte(k), []byte(value), nil))
			o.state[k] = value
		case r < 8:
			k := key()
			require.NoError(t, b.Delete([]byte(k), nil))
			delete(o.state, k)
		default:
			start, end := key(), key()
			if start > end {
				start, end = end, start
			}
			require.NoError(t, b.DeleteRange([]byte(start), []byte(end), nil))
			for k := range o.state {
				if k >= start && k < end {
					delete(o.state, k)
				}
			}
		}
	}
}

// crashTrial writes random commits, crashes the store and checks the
// recovered state.
func crashTrial(t *testing.T, rng *rand.Rand, trial int) {
	t.Helper()
	fs := vfs.NewCrashableMem()
	opts := memOptions(t, fs)
	opts.MemTableSize = 64 << 10
	d, err := pebble.Open("", opts)
	require.NoError(t, err)

	o := newContractOracle()
	// synced is the number of commits that must survive a crash.
	synced := 0
	for i := range 200 {
		b := d.NewBatch()
		writeRandomBatch(t, rng, b, o, fmt.Sprintf("v%d.%d", trial, i))
		withSync := rng.IntN(5) == 0
		require.NoError(t, b.Commit(&pebble.WriteOptions{Sync: withSync}))
		require.NoError(t, b.Close())
		n := o.commit()
		if withSync {
			synced = n
		}
		// An empty synced write makes every earlier commit durable.
		if rng.IntN(20) == 0 {
			require.NoError(t, d.LogData(nil, pebble.Sync))
			synced = n
		}
		if rng.IntN(50) == 0 {
			require.NoError(t, d.Flush())
		}
	}

	crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: rng.IntN(101), RNG: rng})
	require.NoError(t, d.Close())

	d, err = pebble.Open("", memOptions(t, crashed))
	require.NoError(t, err)
	recovered := o.prefix(readDigest(t, d))
	require.NoError(t, d.Close())
	require.GreaterOrEqual(t, recovered, 0, "trial %d: recovered state matches no commit prefix", trial)
	require.GreaterOrEqual(t, recovered, synced,
		"trial %d: recovered %d commits, but %d were synced", trial, recovered, synced)
}

// TestCrashKeepsSyncedPrefix checks that after a crash the store contains the
// state after some prefix of the commits, and that the prefix includes every
// commit made before the last synced write. Commits include overwrites, point
// and range deletions and multi-operation batches, written with and without
// sync, and empty synced LogData barriers.
func TestCrashKeepsSyncedPrefix(t *testing.T) {
	defer leaktest.AfterTest(t)()

	seed := uint64(time.Now().UnixNano())
	if value := os.Getenv("PEBBLE_CRASH_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseUint(value, 10, 64)
		require.NoError(t, err)
	}
	t.Logf("PEBBLE_CRASH_SEED=%d", seed)
	rng := rand.New(rand.NewPCG(seed, seed))
	for trial := range 20 {
		t.Logf("trial %d", trial)
		crashTrial(t, rng, trial)
	}
}

// TestCheckpointFlushedWALIncludesUnsynced checks that a checkpoint taken with
// WithFlushedWAL contains writes committed without sync, and that the
// checkpoint survives a crash immediately after it is created.
func TestCheckpointFlushedWALIncludesUnsynced(t *testing.T) {
	defer leaktest.AfterTest(t)()

	fs := vfs.NewCrashableMem()
	d, err := pebble.Open("db", memOptions(t, fs))
	require.NoError(t, err)

	o := newContractOracle()
	for i := range 100 {
		k, v := fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i)
		require.NoError(t, d.Set([]byte(k), []byte(v), pebble.NoSync))
		o.state[k] = v
		if i == 50 {
			require.NoError(t, d.Flush())
		}
	}
	require.NoError(t, d.Checkpoint("checkpoint", pebble.WithFlushedWAL()))

	crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0, RNG: nil})
	require.NoError(t, d.Close())

	restored, err := pebble.Open("checkpoint", memOptions(t, crashed))
	require.NoError(t, err)
	require.Equal(t, o.stateDigest(), readDigest(t, restored))
	require.Equal(t, pebble.FormatMinSupported, restored.FormatMajorVersion())
	require.NoError(t, restored.Close())
}

// errFatal is the panic value of fatalLogger.Fatalf.
var errFatal = errors.New("fatal error logged")

// fatalLogger logs to a test and panics on fatal errors instead of exiting.
type fatalLogger struct {
	t     testing.TB
	fatal atomic.Pointer[string]
}

// Infof logs an informational message.
func (l *fatalLogger) Infof(format string, args ...any) { l.t.Logf(format, args...) }

// Errorf logs an error.
func (l *fatalLogger) Errorf(format string, args ...any) { l.t.Logf(format, args...) }

// Fatalf records the message and panics with errFatal.
func (l *fatalLogger) Fatalf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.fatal.Store(&msg)
	panic(errFatal)
}

// isWALSync reports whether op syncs a WAL file.
func isWALSync(op errorfs.Op) bool {
	if !strings.HasSuffix(op.Path, ".log") {
		return false
	}
	return op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData || op.Kind == errorfs.OpFileSyncTo
}

// TestWALSyncFailureIsSticky checks that once a WAL sync fails, no later
// synced commit reports success. Pebble may return an error or report a fatal
// error, which this test turns into a panic.
func TestWALSyncFailureIsSticky(t *testing.T) {
	// The database cannot be closed after a fatal commit error, so this test
	// does not check for leaked goroutines.
	var failing atomic.Bool
	injector := errorfs.InjectorFunc(func(op errorfs.Op) error {
		if failing.Load() && isWALSync(op) {
			return errorfs.ErrInjected
		}
		return nil
	})
	logger := &fatalLogger{t: t, fatal: atomic.Pointer[string]{}}
	opts := memOptions(t, errorfs.Wrap(vfs.NewMem(), injector))
	opts.Logger = logger
	d, err := pebble.Open("", opts)
	require.NoError(t, err)
	require.NoError(t, d.Set([]byte("before"), []byte("ok"), pebble.Sync))

	// commit reports whether a synced write succeeded, treating a fatal error
	// as a failure.
	commit := func(k string) (ok bool) {
		defer func() {
			if r := recover(); r != nil {
				require.Equal(t, errFatal, r)
				ok = false
			}
		}()
		return d.Set([]byte(k), []byte("v"), pebble.Sync) == nil
	}

	failing.Store(true)
	require.False(t, commit("first"), "a commit whose WAL sync failed reported success")
	// Later syncs succeed again, but the WAL may have lost data. Commits must
	// keep failing.
	failing.Store(false)
	for i := range 3 {
		require.False(t, commit(fmt.Sprintf("later%d", i)),
			"a commit after a failed WAL sync reported success")
	}
	if msg := logger.fatal.Load(); msg != nil {
		t.Logf("fatal error: %s", *msg)
	}
}

// TestPowerLossInOpenAfterKill proves that synced writes survive a power loss
// during the Open that follows a kill. The kill comes after a flush or a
// compaction wrote its version edit and before it synced it, so Open reads an
// edit that is not on the disk. A second kill hits that Open after it made the
// marker of its new manifest and before it synced the marker.
func TestPowerLossInOpenAfterKill(t *testing.T) {
	defer leaktest.AfterTest(t)()
	flush := func(d *pebble.DB) error {
		if err := d.Set([]byte("c"), []byte("synced"), pebble.Sync); err != nil {
			return err
		}
		return d.Flush()
	}
	compact := func(d *pebble.DB) error {
		return d.Compact(t.Context(), []byte("0"), []byte("z"), false /* parallelize */)
	}
	for _, walDir := range []string{"", "wal"} {
		t.Run("flush"+walDir, func(t *testing.T) { testPowerLossInOpenAfterKill(t, walDir, flush, "a", "b", "c") })
		t.Run("compaction"+walDir, func(t *testing.T) { testPowerLossInOpenAfterKill(t, walDir, compact, "a", "b") })
	}
}

func testPowerLossInOpenAfterKill(
	t *testing.T, walDir string, change func(*pebble.DB) error, keys ...string,
) {
	open := func(fs vfs.FS, deleted func(dir string)) *pebble.DB {
		d, err := pebble.Open("db", &pebble.Options{
			FS: fs, WALDir: walDir, Logger: testutils.Logger{T: t}, DisableAutomaticCompactions: true,
			EventListener: &pebble.EventListener{
				TableDeleted: func(pebble.TableDeleteInfo) { deleted("db") },
				WALDeleted:   func(pebble.WALDeleteInfo) { deleted(cmp.Or(walDir, "db")) },
			},
		})
		require.NoError(t, err)
		return d
	}
	var killed []*vfs.MemFS
	var armed atomic.Bool
	fs := vfs.NewCrashableMem()
	d := open(errorfs.Wrap(fs, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpFileSync && strings.Contains(op.Path, "MANIFEST") && armed.CompareAndSwap(true, false) {
			killed = append(killed, fs.KillClone())
		}
		return nil
	})), func(string) {})
	for _, key := range []string{"a", "b"} {
		// The key 0 makes the tables overlap, so a compaction writes a new one.
		require.NoError(t, d.Set([]byte("0"), nil, pebble.Sync))
		require.NoError(t, d.Set([]byte(key), []byte("synced"), pebble.Sync))
		require.NoError(t, d.Flush())
	}
	armed.Store(true)
	require.NoError(t, change(d))
	require.NoError(t, d.Close())
	require.Len(t, killed, 1)

	for i := 0; i < len(killed); i++ {
		// The power fails before each write of the next Open, and after each
		// deletion, when the deletion alone is on the disk.
		fs := killed[i]
		var mu sync.Mutex
		lost := make(map[string]*vfs.MemFS)
		powerLoss := func(at string) {
			mu.Lock()
			defer mu.Unlock()
			lost[fmt.Sprintf("%d %s", len(lost), at)] = fs.CrashClone(vfs.CrashCloneCfg{})
		}
		var marked atomic.Bool
		d := open(errorfs.Wrap(fs, errorfs.InjectorFunc(func(op errorfs.Op) error {
			if !op.Kind.IsWrite() {
				return nil
			}
			powerLoss(fmt.Sprint(op.Kind, " ", op.Path))
			switch {
			case i == 0 && op.Kind == errorfs.OpCreate && strings.Contains(op.Path, "marker.manifest"):
				marked.Store(true)
			case op.Kind == errorfs.OpFileSync && op.Path == "db" && marked.CompareAndSwap(true, false):
				killed = append(killed, fs.KillClone())
			}
			return nil
		})), func(name string) {
			dir, err := fs.OpenDir(name)
			if err == nil {
				err = errors.CombineErrors(dir.Sync(), dir.Close())
			}
			if err != nil {
				t.Error(err)
			}
			powerLoss("deletion in " + name)
		})
		require.NoError(t, d.Close())
		require.NotEmpty(t, lost)
		for at, fs := range lost {
			d := open(fs, func(string) {})
			for _, key := range keys {
				value, closer, err := d.Get([]byte(key))
				require.NoError(t, err, "key %s, kill %d, power loss at %s", key, i+1, at)
				require.Equal(t, "synced", string(value))
				require.NoError(t, closer.Close())
			}
			require.NoError(t, d.Close())
		}
	}
	require.Len(t, killed, 2)
}

// TestOpenRemovesOldLogsFirst proves that Open removes the logs that no version
// edit in doubt made obsolete before it writes a file, because they can hold the
// space that Open needs.
func TestOpenRemovesOldLogsFirst(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.NewCrashableMem()
	opts := &pebble.Options{FS: fs, Logger: testutils.Logger{T: t}, DisableAutomaticCompactions: true}
	d, err := pebble.Open("db", opts)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, d.Set([]byte("a"), nil, pebble.Sync))
		require.NoError(t, d.Flush())
	}
	// The edit of the compaction is the last one, so the edits of the flushes are
	// not in doubt.
	require.NoError(t, d.Compact(t.Context(), []byte("a"), []byte("b"), false /* parallelize */))
	killed := fs.KillClone()
	require.NoError(t, d.Close())

	// The delete pacer calls the injector too.
	var removed atomic.Int32
	var created atomic.Bool
	opts.FS = errorfs.Wrap(killed, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpCreate {
			created.Store(true)
		} else if op.Kind == errorfs.OpRemove && !created.Load() && strings.HasSuffix(op.Path, ".log") {
			removed.Add(1)
		}
		return nil
	}))
	d, err = pebble.Open("db", opts)
	require.NoError(t, err)
	require.NoError(t, d.Close())
	require.Positive(t, removed.Load())
}

// TestOpenReturnsManifestError proves that a full disk at the new manifest of
// Open is an error of Open that leaves no file behind, and that the next Open
// works.
func TestOpenReturnsManifestError(t *testing.T) {
	defer leaktest.AfterTest(t)()
	mem := vfs.NewMem()
	var full errorfs.OpKind
	fs := errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if full != 0 && op.Kind == full && strings.Contains(op.Path, "MANIFEST") {
			return syscall.ENOSPC
		}
		return nil
	}))
	manifests := func() int {
		names, err := mem.List("db")
		require.NoError(t, err)
		return len(slices.DeleteFunc(names, func(name string) bool { return !strings.HasPrefix(name, "MANIFEST") }))
	}
	opts := &pebble.Options{FS: fs, Logger: testutils.Logger{T: t}}
	d, err := pebble.Open("db", opts)
	require.NoError(t, err)
	require.NoError(t, d.Set([]byte("a"), []byte("synced"), pebble.Sync))
	require.NoError(t, d.Close())

	want := manifests()
	for _, full = range []errorfs.OpKind{errorfs.OpFileWrite, errorfs.OpFileSync} {
		_, err = pebble.Open("db", opts)
		require.ErrorIs(t, err, syscall.ENOSPC)
		require.Equal(t, want, manifests())
	}
	full = 0
	d, err = pebble.Open("db", opts)
	require.NoError(t, err)
	value, closer, err := d.Get([]byte("a"))
	require.NoError(t, err)
	require.Equal(t, "synced", string(value))
	require.NoError(t, closer.Close())
	require.NoError(t, d.Close())
}
