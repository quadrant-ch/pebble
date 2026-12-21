// Copyright 2023 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !pebble_obj_io_tracing

package objiotracing

import (
	"context"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/objstorage"
	"github.com/quadrant-ch/pebble/v2/sstable/block/blockkind"
	"github.com/quadrant-ch/pebble/v2/vfs"
)

// Enabled is used to short circuit tracing-related code in regular builds.
const Enabled = false

// Tracer manages the writing of object IO traces to files.
type Tracer struct{}

// Open creates a Tracer which generates trace files in the given directory.
// Each trace file contains a series of Events (as they are in memory).
func Open(_ vfs.FS, _ string) *Tracer {
	return nil
}

// Close the tracer, flushing any remaining events.
func (*Tracer) Close() {}

// WrapReadable wraps an objstorage.Readable with one that generates tracing
// events.
func (*Tracer) WrapReadable(
	_ context.Context, r objstorage.Readable, _ base.DiskFileNum,
) objstorage.Readable {
	return r
}

// WrapWritable wraps an objstorage.Writable with one that generates tracing
// events.
func (t *Tracer) WrapWritable(
	_ context.Context, w objstorage.Writable, _ base.DiskFileNum,
) objstorage.Writable {
	return w
}

// WithReason creates a context that has an associated Reason (which ends up in
// traces created under that context).
func WithReason(ctx context.Context, _ Reason) context.Context { return ctx }

// WithBlockKind creates a context that has an associated BlockType (which ends up in
// traces created under that context).
func WithBlockKind(ctx context.Context, _ blockkind.Kind) context.Context { return ctx }

// WithLevel creates a context that has an associated level (which ends up in
// traces created under that context).
func WithLevel(ctx context.Context, _ int) context.Context { return ctx }
