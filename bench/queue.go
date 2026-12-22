// Copyright 2020 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package bench

import (
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quadrant-ch/pebble/v2"
	"github.com/quadrant-ch/pebble/v2/cockroachkvs"
	"github.com/quadrant-ch/pebble/v2/internal/randvar"
)

// QueueConfig configures the queue workload (used by the tombstone benchmark).
type QueueConfig struct {
	Size   int
	Values *randvar.BytesFlag
}

// DefaultQueueConfig returns a QueueConfig populated with the same defaults as
// the cmd/pebble CLI.
func DefaultQueueConfig() QueueConfig {
	return QueueConfig{
		Size:   256,
		Values: randvar.NewBytesFlag("16384"),
	}
}

// newQueueTest builds a Test running a single-writer fixed-size queue
// workload. The returned counter exposes the number of completed ops.
func newQueueTest(common *CommonConfig, cfg *QueueConfig) (Test, *atomic.Int64) {
	ops := new(atomic.Int64)
	var (
		lastOps     int64
		lastElapsed time.Duration

		value []byte
		rng   = rand.New(rand.NewPCG(0, 1449168817))
		queue = make([][]byte, cfg.Size)
	)
	// queueKey appends the key of the i'th queue entry to buf. The user key only
	// holds the low 32 bits of i; the timestamp keeps entries distinct.
	queueKey := func(buf []byte, i uint64) []byte {
		userKey := encodeUint32Ascending([]byte("queue-"), uint32(i&math.MaxUint32))
		return cockroachkvs.EncodeMVCCKey(buf, userKey, i+1, 0)
	}
	size := mustConvert[uint64](cfg.Size)
	return Test{
		Init: func(d DB) {
			for i := range size {
				b := d.NewBatch()
				queue[i] = queueKey(nil, i)
				value = cfg.Values.Bytes(rng, value)
				if err := b.Set(queue[i], value, pebble.NoSync); err != nil {
					log.Fatal(err)
				}
				if err := b.Commit(pebble.NoSync); err != nil {
					log.Fatal(err)
				}
			}
			if err := d.Flush(); err != nil {
				log.Fatal(err)
			}
		},

		Run: func(d DB, wg *sync.WaitGroup) {
			limiter := common.RateLimiter
			wg.Go(func() {
				for i := size; ; i++ {
					idx := i % size

					// Delete the head.
					b := d.NewBatch()
					if err := b.Delete(queue[idx], pebble.Sync); err != nil {
						log.Fatal(err)
					}
					if err := b.Commit(pebble.Sync); err != nil {
						log.Fatal(err)
					}
					_ = b.Close()
					wait(limiter)

					// Append to the tail.
					b = d.NewBatch()
					queue[idx] = queueKey(queue[idx][:0], i)
					value = cfg.Values.Bytes(rng, value)
					if err := b.Set(queue[idx], value, nil); err != nil {
						log.Fatal(err)
					}
					if err := b.Commit(pebble.Sync); err != nil {
						log.Fatal(err)
					}
					_ = b.Close()
					wait(limiter)
					ops.Add(1)
				}
			})
		},
		Tick: func(elapsed time.Duration, i int) {
			if i%20 == 0 {
				fmt.Println("Queue___elapsed_______ops/sec")
			}

			curOps := ops.Load()
			dur := elapsed - lastElapsed
			fmt.Printf("%15s %13.1f\n",
				time.Duration(elapsed.Seconds()+0.5)*time.Second,
				float64(curOps-lastOps)/dur.Seconds(),
			)
			lastOps = curOps
			lastElapsed = elapsed
		},
		Done: func(elapsed time.Duration) {
			curOps := ops.Load()
			fmt.Println("\nQueue___elapsed___ops/sec(cum)")
			fmt.Printf("%13.1fs %14.1f\n\n",
				elapsed.Seconds(),
				float64(curOps)/elapsed.Seconds())
		},
	}, ops
}
