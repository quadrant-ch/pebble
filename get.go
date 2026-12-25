// Copyright 2018 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package pebble

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"

	"github.com/quadrant-ch/pebble/v2/internal/base"
	"github.com/quadrant-ch/pebble/v2/internal/keyspan"
)

// Get gets the value for the given key. It returns ErrNotFound if the DB does
// not contain the key.
//
// The caller should not modify the contents of the returned slice, but it is
// safe to modify the contents of the argument after Get returns. The returned
// slice will remain valid until the returned Closer is closed. On success, the
// caller MUST call closer.Close() or a memory leak will occur.
func (d *DB) Get(key []byte) ([]byte, io.Closer, error) {
	return d.getInternal(key, nil /* batch */, 0 /* seqNum */, nil /* state */)
}

// getInternal implements Get. Without a snapshot, seqNum is 0. A state is only for a
// ReadView, and the caller holds a reference on it.
func (d *DB) getInternal(
	key []byte, b *Batch, seqNum base.SeqNum, state *readState,
) ([]byte, io.Closer, error) {
	if err := d.closed.Load(); err != nil {
		panic(err)
	}
	// Without a snapshot, the seqnum stays unset so that newIter loads it after
	// pinning the read state. See the comment in newIter for why the order
	// matters.
	iter := d.newIter(
		context.Background(),
		b,
		newIterOpts{snapshot: snapshotIterOpts{seqNum: seqNum, readState: state}},
		&IterOptions{Category: categoryGet},
	)
	// Read sampling counts only the levels that a Get opens. The V2 stack keeps
	// the full seek, because its levels have another form.
	if iter.merging != nil {
		iter.alloc.get = getIter{mergingIter: iter.merging, equal: d.opts.Comparer.Equal}
		iter.iter = &iter.alloc.get
	}
	if !iter.SeekPrefixGE(key) || !d.opts.Comparer.Equal(iter.Key(), key) {
		if err := iter.Close(); err != nil {
			return nil, nil, err
		}
		return nil, nil, ErrNotFound
	}
	val, err := iter.ValueAndErr()
	if err != nil {
		return nil, nil, errors.CombineErrors(err, iter.Close())
	}
	return val, iter, nil
}

// getIter reads the versions of one key from the levels of a mergingIter. It
// implements only the operations that Iterator.SeekPrefixGE uses.
type getIter struct {
	*mergingIter
	equal base.Equal
	key   []byte
	// level is the index of the level being read. It is len(levels) once no
	// older version of key can matter.
	level int
	// deleted is true if a visible range deletion in the current level covers
	// key.
	deleted bool
}

// SeekPrefixGE returns the newest visible version of key, or nil if there is
// none or on an error. It never returns another key.
func (g *getIter) SeekPrefixGE(prefix, key []byte, _ base.SeekGEFlags) *base.InternalKV {
	g.prefix, g.key, g.level = prefix, key, 0
	return g.seekLevels()
}

// Next returns the next older version of the key if the current one is a merge
// operand, or nil.
func (g *getIter) Next() *base.InternalKV {
	if g.level >= len(g.levels) {
		return nil
	}
	l := &g.levels[g.level]
	// Every other kind hides the older versions, so they stay unread.
	if l.iterKV.K.Kind() != base.InternalKeyKindMerge {
		g.level = len(g.levels)
		return nil
	}
	l.iterKV = l.iter.Next()
	if kv := g.findVisible(l); kv != nil {
		return kv
	}
	g.level++
	return g.seekLevels()
}

// seekLevels returns the newest visible version of the key in the levels from
// g.level on.
func (g *getIter) seekLevels() *base.InternalKV {
	// The versions of a key are ordered by level, so the first level with a
	// visible version has the newest one, and a range deletion hides the key in
	// every later level.
	for ; g.level < len(g.levels) && !g.deleted && g.err == nil; g.level++ {
		l := &g.levels[g.level]
		l.iterKV = l.iter.SeekPrefixGE(g.prefix, g.key, base.SeekGEFlagsNone)
		// A range deletion boundary at the key sorts before its versions.
		for l.iterKV != nil && l.iterKV.K.IsExclusiveSentinel() && g.equal(l.iterKV.K.UserKey, g.key) {
			l.iterKV = l.iter.Next()
		}
		if l.iterKV == nil {
			// A failed read of the range deletions must not replace this error.
			if g.err = l.iter.Error(); g.err != nil {
				break
			}
		}
		if l.rangeDelIter != nil {
			// The level iterator sets rangeDelIter when it opens a table, so it is
			// valid only after the seek.
			if l.tombstone, g.err = keyspan.Get(g.heap.cmp, l.rangeDelIter, g.key); g.err != nil {
				break
			}
			g.deleted = l.tombstone != nil && l.tombstone.VisibleAt(g.snapshot)
		}
		if kv := g.findVisible(l); kv != nil {
			return kv
		}
	}
	g.level = len(g.levels)
	return nil
}

// findVisible returns the first visible version of the key at or after the
// position of l, or nil if the level has none or on an error.
func (g *getIter) findVisible(l *mergingIterLevel) *base.InternalKV {
	for ; l.iterKV != nil && g.equal(l.iterKV.K.UserKey, g.key); l.iterKV = l.iter.Next() {
		g.addItemStats(l)
		if g.deleted && l.tombstone.CoversAt(g.snapshot, l.iterKV.SeqNum()) {
			g.stats.PointsCoveredByRangeTombstones++
			return nil
		}
		if l.iterKV.Visible(g.snapshot, g.batchSnapshot) {
			return l.iterKV
		}
	}
	if l.iterKV == nil {
		g.err = l.iter.Error()
	}
	return nil
}
