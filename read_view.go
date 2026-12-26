// Copyright 2026 The Pebble Authors. All rights reserved. Use of this source
// code is governed by a BSD-style license that can be found in the LICENSE
// file.

package pebble

import (
	"context"
	"io"
	"sync/atomic"

	"github.com/quadrant-ch/pebble/v2/internal/base"
)

// ReadView is a read-only view of the DB at one moment, for a short time. It is
// safe for concurrent use. Every method returns [ErrClosed] after [ReadView.Close].
// Do not copy a ReadView, because a copy can release the same state again.
type ReadView struct {
	// state is a copy of the readState of the DB with a reference count of its own,
	// because all clients write the count of the original. The open view holds one
	// reference, and so does each iterator.
	state  readState
	seqNum base.SeqNum
	closed atomic.Bool
}

var _ Reader = (*ReadView)(nil)

// NewReadView returns a view of the current DB state, like [DB.NewSnapshot] but
// without the main lock. It returns [ErrClosed] if the DB is closed.
//
// The caller must close the view before [DB.Close], else DB.Close returns an error,
// and Get and NewIter of the view panic, as those of a snapshot do. Like
// [DB.NewIter], NewReadView must not run beside DB.Close.
//
// A view shows commits whose sync still runs. If a power loss must not take back
// what the caller reads, open the view first and then wait for these syncs.
//
// A view has no time limit. Until it closes, it holds its memtables, their
// reservation in the block cache and the files that compactions replaced. Use a
// snapshot for a long time.
func (d *DB) NewReadView() (*ReadView, error) {
	if d.closed.Load() != nil {
		return nil, ErrClosed
	}
	// The pair stays exact for as long as the reference is held, because flushes
	// and compactions install a new readState and never change this one.
	shared, seqNum := d.loadReadStateAndSeqNum()
	v := &ReadView{
		state:  readState{db: d, current: shared.current, memtables: shared.memtables, shared: shared},
		seqNum: seqNum,
	}
	v.state.refcnt.Store(1)
	return v, nil
}

// Get is like [Snapshot.Get]. The returned value stays valid after
// [ReadView.Close], until its own Closer is closed.
func (v *ReadView) Get(key []byte) ([]byte, io.Closer, error) {
	if err := v.acquireState(); err != nil {
		return nil, nil, err
	}
	defer v.state.unref()
	return v.state.db.getInternal(key, nil /* batch */, v.seqNum, &v.state)
}

// NewIter is like [Snapshot.NewIter]. The iterator stays valid after
// [ReadView.Close].
func (v *ReadView) NewIter(o *IterOptions) (*Iterator, error) {
	return v.NewIterWithContext(context.Background(), o)
}

// NewIterWithContext is like [ReadView.NewIter], and additionally accepts a
// context for tracing.
func (v *ReadView) NewIterWithContext(ctx context.Context, o *IterOptions) (*Iterator, error) {
	if err := v.acquireState(); err != nil {
		return nil, err
	}
	defer v.state.unref()
	return v.state.db.newIter(ctx, nil /* batch */, newIterOpts{
		snapshot: snapshotIterOpts{seqNum: v.seqNum, readState: &v.state},
	}, o), nil
}

// Close releases the memory and the files of the view, or leaves that to the last
// open iterator. It takes the main lock only if nobody else needs them.
func (v *ReadView) Close() error {
	// The swap lets only one of two concurrent calls release the reference.
	if v.closed.Swap(true) {
		return ErrClosed
	}
	v.state.unref()
	return nil
}

// acquireState adds a reference to the state of an open view, which the caller must
// release.
func (v *ReadView) acquireState() error {
	// A concurrent Close can release the last reference after the load of closed.
	// The memory of the memtables then belongs to newer ones, so a read could return
	// wrong values.
	if v.closed.Load() || !v.state.refIfHeld() {
		return ErrClosed
	}
	return nil
}
