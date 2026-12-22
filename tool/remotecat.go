// Copyright 2023 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package tool

import (
	"io"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/spf13/cobra"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/errprint"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/objstorage/objstorageprovider/remoteobjcat"
	"github.com/quadrant-ch/pebble/v2/record"
)

// remoteCatalogT implements tools for the remote object catalog.
type remoteCatalogT struct {
	Root *cobra.Command
	Dump *cobra.Command

	verbose bool
	opts    *pebble.Options
}

func newRemoteCatalog(opts *pebble.Options) *remoteCatalogT {
	m := &remoteCatalogT{
		opts: opts,
	}

	m.Root = &cobra.Command{
		Use:   "remotecat",
		Short: "remote object catalog introspection tools",
	}

	// Add dump command.
	m.Dump = &cobra.Command{
		Use:   "dump <remote-catalog-files>",
		Short: "print remote object catalog contents",
		Long: `
Print the contents of the REMOTE-OBJ-CATALOG files.
`,
		Args: cobra.MinimumNArgs(1),
		Run:  m.runDump,
	}
	m.Dump.Flags().BoolVarP(&m.verbose, "verbose", "v", false, "show each record in the catalog")
	m.Root.AddCommand(m.Dump)

	return m
}

func (m *remoteCatalogT) runDump(cmd *cobra.Command, args []string) {
	stdout, stderr := errprint.New(cmd.OutOrStdout()), errprint.New(cmd.OutOrStderr())
	defer reportWriteError(stdout, stderr)
	for _, arg := range args {
		err := m.runDumpOne(stdout, arg)
		if err != nil {
			stderr.Printf("%s\n", err)
		}
	}
}

func (m *remoteCatalogT) runDumpOne(stdout *errprint.Printer, filename string) error {
	f, err := m.opts.FS.Open(filename)
	if err != nil {
		return err
	}

	var creatorID objstorage.CreatorID
	objects := make(map[base.DiskFileNum]remoteobjcat.RemoteObjectMetadata)

	stdout.Printf("%s\n", filename)
	var editIdx int
	rr := record.NewReader(f, 0 /* logNum */)
	for {
		offset := rr.Offset()
		r, err := rr.Next()
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return err
		}

		var ve remoteobjcat.VersionEdit
		err = ve.Decode(r)
		if err != nil {
			return err
		}

		if m.verbose {
			stdout.Printf("%d/%d\n", offset, editIdx)
			if ve.CreatorID.IsSet() {
				stdout.Printf("  CreatorID: %s\n", ve.CreatorID)
			}
			if len(ve.NewObjects) > 0 {
				stdout.Printf("  NewObjects:\n")
				for _, m := range ve.NewObjects {
					stdout.Printf(
						"    %s  CreatorID: %s  CreatorFileNum: %s  Locator: %q CustomObjectName: %q\n",
						m.FileNum, m.CreatorID, m.CreatorFileNum, m.Locator, m.CustomObjectName,
					)
				}
			}
			if len(ve.DeletedObjects) > 0 {
				stdout.Printf("  DeletedObjects:\n")
				for _, n := range ve.DeletedObjects {
					stdout.Printf("    %s\n", n)
				}
			}
		}
		editIdx++
		if err := ve.Apply(&creatorID, objects); err != nil {
			return err
		}
	}
	stdout.Printf("CreatorID: %v\n", creatorID)
	var filenums []base.DiskFileNum
	for n := range objects {
		filenums = append(filenums, n)
	}
	slices.Sort(filenums)
	stdout.Printf("Objects:\n")
	for _, n := range filenums {
		m := objects[n]
		stdout.Printf(
			"    %s  CreatorID: %s  CreatorFileNum: %s  Locator: %q CustomObjectName: %q\n",
			n, m.CreatorID, m.CreatorFileNum, m.Locator, m.CustomObjectName,
		)
	}
	return nil
}
