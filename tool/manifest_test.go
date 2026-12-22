// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package tool

import "testing"

// TestManifest runs data-driven tests of the manifest commands.
func TestManifest(t *testing.T) {
	runTests(t, "testdata/manifest_*")
}
