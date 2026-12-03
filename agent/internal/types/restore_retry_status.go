// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package types

import (
	"time"

	ktypes "k8s.io/apimachinery/pkg/types"
)

// FailureCauseMaxBytes bounds FailureSummary.Cause, the limit of an event
// message.
const FailureCauseMaxBytes = 1024

// RestoreRetryStatus holds one entry per destination container that started
// an attempt, keyed by container name.
type RestoreRetryStatus map[string]ContainerRetryStatus

// ContainerRetryStatus is one destination container's attempts.
type ContainerRetryStatus struct {
	// Attempt is the current or last attempt, from 1.
	Attempt int `json:"attempt"`
	// RetryLimit is the limit resolved at the first attempt.
	RetryLimit int `json:"retryLimit"`
	// LastFailure is the last failed attempt, absent until one fails.
	LastFailure *FailureSummary `json:"lastFailure,omitempty"`
	// RetryAt is when the next attempt is due, set while an in-place retry
	// waits.
	RetryAt time.Time `json:"retryAt,omitzero"`
	// Deadline ends every attempt, set at the first attempt.
	Deadline time.Time `json:"deadline,omitzero"`
	// ContainerID is the container the attempt ran in.
	ContainerID string `json:"containerID,omitempty"`
	// PodUID is the Pod the entry was written for, so an entry copied to
	// another Pod is not mistaken for that Pod's own.
	PodUID ktypes.UID `json:"podUID,omitempty"`
}

// FailureSummary says where and why a restore attempt failed.
type FailureSummary struct {
	// Step is where the attempt failed.
	Step string `json:"step"`
	// Cause is the failure, cut to FailureCauseMaxBytes.
	Cause string `json:"cause"`
	// SnapshotUnusable is set when the snapshot itself is missing, corrupt,
	// or unsupported, so no restore from it can succeed.
	SnapshotUnusable bool `json:"snapshotUnusable,omitempty"`
}
