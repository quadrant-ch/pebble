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
func MaxTreeDepth(maxTreeDepth int) RecordingOption { return RecordingOption{} }

// MaxOpDepth does nothing in this build.
func MaxOpDepth(maxOpDepth int) RecordingOption { return RecordingOption{} }

// StartRecording does nothing in this build and returns nil.
func StartRecording(root Node, name string, opts ...RecordingOption) *Recording { return nil }

// NodeUpdated does nothing in this build.
func NodeUpdated(n Node, reason string) {}

// Node must be implemented by every node in the hierarchy.
type Node interface {
	TreeStepsNode() NodeInfo
}

// NodeInfo is empty in this build.
type NodeInfo struct{}

// NodeInfof returns an empty NodeInfo in this build.
func NodeInfof(node Node, format string, args ...any) NodeInfo { return NodeInfo{} }

// AddPropf does nothing in this build.
func (ni *NodeInfo) AddPropf(key string, format string, args ...any) {}

// AddChildren does nothing in this build.
func (ni *NodeInfo) AddChildren(nodes ...Node) {}

// Recording is empty in this build.
type Recording struct{}

// Finish returns empty Steps in this build.
func (r *Recording) Finish() Steps { return Steps{} }

// IsRecording always returns false in this build.
func IsRecording(n Node) bool { return false }

// Op is empty in this build.
type Op struct{}

// StartOpf does nothing in this build and returns nil.
func StartOpf(node Node, format string, args ...any) *Op { return nil }

// Updatef does nothing in this build.
func (op *Op) Updatef(format string, args ...any) {}

// UpdateLastOpf does nothing in this build.
func UpdateLastOpf(node Node, format string, args ...any) {}

// Finishf does nothing in this build.
func (op *Op) Finishf(format string, args ...any) {}

// TreeToString returns a fixed message in this build, as trees are not
// supported.
func TreeToString(n Node) string { return "treesteps not supported in this build" }
