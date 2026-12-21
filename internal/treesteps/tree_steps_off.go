// Copyright 2025 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

//go:build !invariants

package treesteps

import _ "github.com/cockroachdb/errors" // Keeps the package dependencies the same in all builds.

// Enabled is false because treesteps recordings are not supported in this build.
const Enabled = false

// RecordingOption is an optional argument to StartRecording.
type RecordingOption struct{}

// MaxTreeDepth does nothing in this build.
func MaxTreeDepth(_ int) RecordingOption { return RecordingOption{} }

// MaxOpDepth does nothing in this build.
func MaxOpDepth(_ int) RecordingOption { return RecordingOption{} }

// StartRecording does nothing in this build and returns nil.
func StartRecording(_ Node, _ string, _ ...RecordingOption) *Recording { return nil }

// NodeUpdated does nothing in this build.
func NodeUpdated(_ Node, _ string) {}

// Node must be implemented by every node in the hierarchy.
type Node interface {
	TreeStepsNode() NodeInfo
}

// NodeInfo is empty in this build.
type NodeInfo struct{}

// NodeInfof returns an empty NodeInfo in this build.
func NodeInfof(_ Node, _ string, _ ...any) NodeInfo { return NodeInfo{} }

// AddPropf does nothing in this build.
func (ni *NodeInfo) AddPropf(_, _ string, _ ...any) {}

// AddChildren does nothing in this build.
func (ni *NodeInfo) AddChildren(_ ...Node) {}

// Recording is empty in this build.
type Recording struct{}

// Finish returns empty Steps in this build.
func (r *Recording) Finish() Steps { return Steps{} }

// IsRecording always returns false in this build.
func IsRecording(_ Node) bool { return false }

// Op is empty in this build.
type Op struct{}

// StartOpf does nothing in this build and returns nil.
func StartOpf(_ Node, _ string, _ ...any) *Op { return nil }

// Updatef does nothing in this build.
func (op *Op) Updatef(_ string, _ ...any) {}

// UpdateLastOpf does nothing in this build.
func UpdateLastOpf(_ Node, _ string, _ ...any) {}

// Finishf does nothing in this build.
func (op *Op) Finishf(_ string, _ ...any) {}

// TreeToString returns a fixed message in this build, as trees are not
// supported.
func TreeToString(_ Node) string { return "treesteps not supported in this build" }
