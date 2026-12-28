// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	ktypes "k8s.io/apimachinery/pkg/types"
)

// ColdStartStatus holds one entry per destination container that was held for
// a cold start, keyed by container name.
type ColdStartStatus map[string]ColdStartEntry

// ColdStartState says how far the cold start of one destination went.
type ColdStartState string

const (
	// ColdStartHeld means the agent chose a cold start. The trigger may not be
	// written yet, so an agent that restarts must check the container.
	ColdStartHeld ColdStartState = "held"
	// ColdStartStarted means the agent checked after a restart that the
	// container takes or runs the cold start, or that it is gone.
	ColdStartStarted ColdStartState = "started"
	// ColdStartEnded means the cold start did not happen. The destination ended
	// the way it does without the feature.
	ColdStartEnded ColdStartState = "ended"
)

// ColdStartEntry is the cold start of one destination container.
type ColdStartEntry struct {
	// State is how far the cold start went.
	State ColdStartState `json:"state"`
	// ContainerID is the container that was held. A container that kubelet
	// starts again has another ID, so it is not mistaken for this one.
	ContainerID string `json:"containerID"`
	// Refused is set for a destination the compatibility check refused. Its
	// restore proxy keeps running when the cold start does not happen.
	Refused bool `json:"refused,omitempty"`
	// PodUID is the Pod the entry was written for, so an entry copied to
	// another Pod is not mistaken for that Pod's own.
	PodUID ktypes.UID `json:"podUID"`
}
