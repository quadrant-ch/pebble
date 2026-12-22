package tool

import "testing"

// TestBlob runs data-driven tests of the blob commands.
func TestBlob(t *testing.T) {
	runTests(t, "testdata/blob_*")
}
