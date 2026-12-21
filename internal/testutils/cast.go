// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

// Package testutils holds helpers that are shared between tests.
package testutils

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// CheckedCast returns v as a T. It fails the test if v has another type.
//
//nolint:ireturn // The caller chooses the type.
func CheckedCast[T any](tb testing.TB, v any) T {
	tb.Helper()
	typed, ok := v.(T)
	require.Truef(tb, ok, "unexpected type %T", v)
	return typed
}
