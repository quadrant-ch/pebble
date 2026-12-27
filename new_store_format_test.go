// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble_test

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/objstorage/remote"
	"github.com/quadrant-ch/pebble/v2/vfs"
	"github.com/quadrant-ch/pebble/v2/vfs/errorfs"
)

// formatOptions returns options for a store at fmv, with shared storage of its
// own if shared is set.
func formatOptions(t *testing.T, fs vfs.FS, fmv pebble.FormatMajorVersion, shared bool) *pebble.Options {
	opts := memOptions(t, fs)
	opts.FormatMajorVersion = fmv
	if shared {
		opts.CreateOnShared = remote.CreateOnSharedAll
		opts.RemoteStorage = remote.MakeSimpleFactory(map[remote.Locator]remote.Storage{
			remote.MakeLocator(""): remote.NewInMem(),
		})
	}
	return opts
}

// TestOpenFormatMarkers proves that a new store gets one synced format marker
// with the requested version, and that an existing store gets one for each step.
func TestOpenFormatMarkers(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name     string
		existing bool
		shared   bool
		want     string
	}{
		{name: "new", want: "024"},
		{name: "new-shared", shared: true, want: "024"},
		{name: "existing", existing: true, want: "014 015 016 017 018 019 020 021 022 023 024"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			if tc.existing {
				d, err := pebble.Open("db", formatOptions(t, mem, pebble.FormatMinSupported, tc.shared))
				require.NoError(t, err)
				require.NoError(t, d.Close())
			}
			var created, synced []string
			fs := errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op) error {
				if !strings.Contains(op.Path, "marker.format-version.") {
					return nil
				}
				version := strings.TrimPrefix(filepath.Ext(op.Path), ".")
				switch op.Kind {
				case errorfs.OpCreate:
					created = append(created, version)
				case errorfs.OpFileSync:
					synced = append(synced, version)
				default:
				}
				return nil
			}))
			d, err := pebble.Open("db", formatOptions(t, fs, pebble.FormatValueSeparation, tc.shared))
			require.NoError(t, err)
			require.Equal(t, pebble.FormatValueSeparation, d.FormatMajorVersion())
			require.NoError(t, d.Close())
			require.Equal(t, strings.Fields(tc.want), created)
			require.Equal(t, created, synced)
		})
	}
}

// TestStopInCreation proves that a kill or a power loss before any write of the
// creation of a store leaves a directory that opens at the requested format and
// keeps a synced record.
func TestStopInCreation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		shared bool
		// steps is the number of upgrades from the lowest format to the requested one.
		steps int
	}{{shared: false, steps: 11}, {shared: true, steps: 8}} {
		t.Run(fmt.Sprintf("shared=%t", tc.shared), func(t *testing.T) {
			var mu sync.Mutex
			stopped := make(map[string]*vfs.MemFS)
			mem := vfs.NewCrashableMem()
			rng := rand.New(rand.NewPCG(1, 1))
			fs := errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op) error {
				if !op.Kind.IsWrite() {
					return nil
				}
				mu.Lock()
				defer mu.Unlock()
				at := fmt.Sprintf("%03d operation %d on %s", len(stopped), op.Kind, op.Path)
				stopped[at+", kill"] = mem.KillClone()
				stopped[at+", power loss"] = mem.CrashClone(vfs.CrashCloneCfg{})
				for i := range 4 {
					stopped[fmt.Sprintf("%s, partial power loss %d", at, i)] = mem.CrashClone(
						vfs.CrashCloneCfg{UnsyncedDataPercent: 50, RNG: rng})
				}
				return nil
			}))
			d, err := pebble.Open("db", formatOptions(t, fs, pebble.FormatValueSeparation, tc.shared))
			require.NoError(t, err)
			require.NoError(t, d.Close())

			withoutFormat := 0
			for at, fs := range stopped {
				// Only a stop between the two markers leaves a store that takes steps.
				want, upgrades := 0, 0
				files := fs.String()
				if strings.Contains(files, "marker.manifest.") && !strings.Contains(files, "marker.format-version.") {
					want = tc.steps
					withoutFormat++
				}
				opts := formatOptions(t, fs, pebble.FormatValueSeparation, tc.shared)
				opts.EventListener = &pebble.EventListener{
					FormatUpgrade: func(pebble.FormatMajorVersion) { upgrades++ },
				}
				d, err := pebble.Open("db", opts)
				require.NoError(t, err, at)
				require.Equal(t, pebble.FormatValueSeparation, d.FormatMajorVersion(), at)
				require.Equal(t, want, upgrades, at)
				if tc.shared {
					// The next Open flushes the log into a shared object.
					require.NoError(t, d.SetCreatorID(1), at)
				}
				require.NoError(t, d.Set([]byte("a"), []byte("synced"), pebble.Sync), at)
				lost := fs.CrashClone(vfs.CrashCloneCfg{})
				require.NoError(t, d.Close(), at)

				opts.FS = lost
				d, err = pebble.Open("db", opts)
				require.NoError(t, err, at)
				require.Equal(t, pebble.FormatValueSeparation, d.FormatMajorVersion(), at)
				value, closer, err := d.Get([]byte("a"))
				require.NoError(t, err, at)
				require.Equal(t, "synced", string(value), at)
				require.NoError(t, closer.Close())
				require.NoError(t, d.Close(), at)
			}
			require.Positive(t, withoutFormat)
		})
	}
}
