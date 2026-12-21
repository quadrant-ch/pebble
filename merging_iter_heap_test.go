package pebble

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/crlib/testutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/base"
)

// TestMergingIterHeap tests the merging iterator's heap with random operations.
func TestMergingIterHeap(t *testing.T) {
	defer leaktest.AfterTest(t)()
	seed := time.Now().UnixNano()
	t.Logf("Using seed %d", seed)
	rng := rand.New(rand.NewPCG(0, uint64(seed)))

	keys := uniqueKeys{rng: rng, seen: map[string]struct{}{}}
	levels, heap := makeTestHeap(rng, &keys)
	heap.init()
	checkHeap(t, &heap, levels)
	for i := 0; i < 400 && heap.len() > 0; i++ {
		t.Logf("heap len: %d", heap.len())
		if rn := rng.IntN(100); rn <= 1 {
			// 1% of the cases, the iterator is exhausted.
			t.Logf("%d: popping heap index %d", i, heap.items[0].index)
			heap.items[0].iterKV = nil
			heap.pop()
		} else if rn <= 16 {
			// 15% of the cases, change the key of the top element. It will stay the
			// top in only 25% of these, so 11.25% will change the top of the heap.
			t.Logf("%d: fixing heap", i)
			heap.items[0].iterKV.K.UserKey = keys.next()
			t.Logf("generated key: %s", heap.items[0].iterKV.K.UserKey)
			heap.fixTop()
		} else {
			t.Logf("%d: noop fixing heap", i)
			heap.fixTop()
		}
		checkHeap(t, &heap, levels)
	}
}

// TestMergingIterHeapInit only measures the comparison savings during init,
// with uniform random keys. There is a ~3.7% saving, with the following being
// a representative result: cmp needed=104325 called=100416(frac=0.9625).
func TestMergingIterHeapInit(t *testing.T) {
	defer leaktest.AfterTest(t)()
	seed := time.Now().UnixNano()
	t.Logf("Using seed %d", seed)
	rng := rand.New(rand.NewPCG(0, uint64(seed)))

	keys := uniqueKeys{rng: rng, seen: map[string]struct{}{}}
	for range 10000 {
		levels, heap := makeTestHeap(rng, &keys)
		heap.init()
		checkHeap(t, &heap, levels)
	}
}

// uniqueKeys generates random user keys that never repeat.
type uniqueKeys struct {
	rng  *rand.Rand
	seen map[string]struct{}
}

func (u *uniqueKeys) next() []byte {
	key := make([]byte, 10+u.rng.IntN(20))
	for {
		randStr(key, u.rng)
		if _, ok := u.seen[string(key)]; !ok {
			u.seen[string(key)] = struct{}{}
			return key
		}
	}
}

// makeTestHeap returns levels with one key each and a heap over them that is not
// initialized yet.
func makeTestHeap(rng *rand.Rand, keys *uniqueKeys) ([]mergingIterHeapItem, mergingIterHeap) {
	// Memtable + 5 populated levels = 6 is the baseline. All levels populated +
	// memtable + batch = 9.
	levels := make([]mergingIterHeapItem, 6+rng.IntN(6))
	for i := range levels {
		levels[i].mergingIterLevel = &mergingIterLevel{
			index: i,
			iterKV: &base.InternalKV{
				K: InternalKey{
					UserKey: keys.next(),
				},
			},
		}
	}
	return levels, mergingIterHeap{
		cmp:     base.DefaultComparer.Compare,
		reverse: rng.IntN(2) != 0,
		items:   slices.Clone(levels),
	}
}

// checkHeap checks that the heap holds exactly the levels that have a key, with
// the first key in heap order at the top.
func checkHeap(t *testing.T, heap *mergingIterHeap, levels []mergingIterHeapItem) {
	t.Helper()
	for _, item := range heap.items {
		require.NotNil(t, levels[item.index].iterKV)
	}
	count := 0
	minIndex := 0
	for i, item := range levels {
		if item.iterKV == nil {
			continue
		}
		if count == 0 {
			minIndex = i
		} else {
			cmp := heap.cmp(item.iterKV.K.UserKey, levels[minIndex].iterKV.K.UserKey)
			if (cmp < 0 && !heap.reverse) || (cmp > 0 && heap.reverse) {
				minIndex = i
			} else if cmp == 0 {
				panic("test generated duplicate keys")
			}
		}
		count++
	}
	if count == 0 {
		require.Equal(t, 0, heap.len())
	} else {
		require.Equal(t, count, heap.len())
		require.Equal(t, levels[minIndex].index, heap.items[0].index)
	}
}
