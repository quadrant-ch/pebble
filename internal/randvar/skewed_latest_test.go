// Copyright 2018 The Cockroach Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License. See the AUTHORS file
// for names of contributors.

package randvar

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func dumpSamples(tb testing.TB, x []int) {
	tb.Helper()
	sort.Ints(x)

	maxValue := x[len(x)-1]
	step := maxValue / 20
	if step == 0 {
		step = 1
	}
	var buf strings.Builder
	index := 0
	for i := 0; i <= maxValue; i += step {
		count := 0
		for index < len(x) {
			if x[index] >= i+step {
				break
			}
			index++
			count++
		}
		fmt.Fprintf(&buf, "[%3d-%3d) ", i, i+step)
		for j := range count {
			if j%50 == 0 {
				buf.WriteRune('∎')
			}
		}
		buf.WriteByte('\n')
	}
	tb.Logf("distribution:\n%s", buf.String())
}

// TestSkewedLatest draws values from SkewedLatest and prints their distribution
// in verbose mode.
func TestSkewedLatest(t *testing.T) {
	rng := NewRand()
	z, err := NewSkewedLatest(0, 99, 0.99)
	require.NoError(t, err)

	x := make([]int, 10000)
	for i := range x {
		x[i] = int(z.Uint64(rng))
	}

	if testing.Verbose() {
		dumpSamples(t, x)
	}
}

// TestSkewedLatestMax tests increasing the maximum of SkewedLatest.
func TestSkewedLatestMax(t *testing.T) {
	const minValue, maxValue uint64 = 10, 99
	z, err := NewSkewedLatest(minValue, maxValue, 0.99)
	require.NoError(t, err)
	require.Equal(t, maxValue, z.Max())

	z.IncMax(50)
	require.Equal(t, maxValue+50, z.Max())

	rng := NewRand()
	for range 1000 {
		v := z.Uint64(rng)
		require.GreaterOrEqual(t, v, minValue)
		require.LessOrEqual(t, v, z.Max())
	}
}
