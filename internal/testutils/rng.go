// Copyright 2024 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package testutils

import "math/rand/v2"

// RandIntInRange returns a value in [minValue, maxValue).
func RandIntInRange(r *rand.Rand, minValue, maxValue int) int {
	return minValue + r.IntN(maxValue-minValue)
}

var randLetters = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

// RandBytes returns a byte slice of the given length with random
// data.
func RandBytes(r *rand.Rand, size int) []byte {
	if size <= 0 {
		return nil
	}

	arr := make([]byte, size)
	for i := range arr {
		arr[i] = randLetters[r.IntN(len(randLetters))]
	}
	return arr
}
