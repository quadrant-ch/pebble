// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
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
		sync := rng.IntN(5) == 0
		require.NoError(t, b.Commit(&pebble.WriteOptions{Sync: sync}))
		require.NoError(t, b.Close())
		n := o.commit()
		if sync {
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
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
func TestCrashKeepsSyncedPrefix(t *testing.T) {
	defer leaktest.AfterTest(t)()

	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	//nolint:gosec // G404: a seeded generator makes failures reproducible.
	rng := rand.New(rand.NewPCG(seed, seed))
	for trial := range 20 {
		crashTrial(t, rng, trial)
	}
}

// TestCheckpointFlushedWALIncludesUnsynced checks that a checkpoint taken with
// WithFlushedWAL contains writes committed without sync, and that the
// checkpoint survives a crash immediately after it is created.
//
//nolint:paralleltest // leaktest.AfterTest requires the test to run alone.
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
//
//nolint:paralleltest // The database cannot be closed after a fatal commit error.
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
