// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// loadAttempts returns the destination's attempt record, and false when it
// has none yet.
func (op *restoreOperation) loadAttempts() (*types.ContainerRetryStatus, bool) {
	value, found := op.controller.restoreAttemptRecords.Load(restoreContainerKey(op.pod.UID, op.destination))
	if !found {
		return nil, false
	}
	record := value.(types.ContainerRetryStatus)
	return &record, true
}

// storeAttempts keeps the destination's record.
func (op *restoreOperation) storeAttempts(record *types.ContainerRetryStatus) {
	op.controller.restoreAttemptRecords.Store(restoreContainerKey(op.pod.UID, op.destination), *record)
}

// startAttempt resolves the attempt about to start. A restore that allows
// retries continues the destination's record, which keeps its limit and
// deadline, or saves the first attempt as a new record before it runs.
func (op *restoreOperation) startAttempt() (*types.ContainerRetryStatus, error) {
	now := op.controller.nowFn()
	limit, err := op.retryLimit()
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		// When the limit is 0 there are no retries, so the attempt is only
		// built and logged, not saved: the restore starts over with a full
		// timeout whenever it runs again, as before retries. With retries, the
		// attempt is saved, so this agent continues from its number and
		// deadline when it runs the restore again.
		record := op.newAttempt(limit, now)
		op.logAttempt(record, now)
		return record, nil
	}
	record, found := op.loadAttempts()
	if !found {
		record = op.newAttempt(limit, now)
	} else if !record.Deadline.IsZero() && !now.Before(record.Deadline) {
		return nil, fmt.Errorf("restore timed out at %s, before attempt %d could start",
			record.Deadline.UTC().Format(time.RFC3339), record.Attempt)
	}
	record.ContainerID = op.containerID
	op.storeAttempts(record)
	op.logAttempt(record, now)
	return record, nil
}

// newAttempt is attempt 1 of a restore, with the limit and the deadline
// that ends every attempt.
func (op *restoreOperation) newAttempt(limit int, now time.Time) *types.ContainerRetryStatus {
	record := &types.ContainerRetryStatus{
		Attempt:     1,
		RetryLimit:  limit,
		ContainerID: op.containerID,
		PodUID:      op.pod.UID,
	}
	if timeout := op.controller.config.Restore.RestoreTimeout(); timeout > 0 {
		record.Deadline = now.Add(timeout)
	}
	return record
}

// logAttempt names the attempt in the operation's log and logs its start.
func (op *restoreOperation) logAttempt(record *types.ContainerRetryStatus, now time.Time) {
	op.log = op.log.WithValues("attempt", record.Attempt, "retry_limit", record.RetryLimit)
	if record.Deadline.IsZero() {
		op.log.Info("Starting restore attempt")
		return
	}
	op.log.Info("Starting restore attempt", "time_left", record.Deadline.Sub(now).Round(time.Second).String())
}

// forgetAttempts removes the destination's record after the gates refused
// the restore. A refusal is not an attempt, so the skip request that reopens
// the restore starts it over with a full timeout.
func (op *restoreOperation) forgetAttempts() {
	op.controller.restoreAttemptRecords.Delete(restoreContainerKey(op.pod.UID, op.destination))
}

// retryLimit is the Pod's nvidia.com/restore-retry-limit, or the agent's
// restore.defaultRetryLimit when the Pod sets none.
func (op *restoreOperation) retryLimit() (int, error) {
	limit, found, err := podcontract.RestoreRetryLimitFromAnnotations(op.pod.Annotations)
	if err != nil || found {
		return limit, err
	}
	return op.controller.config.Restore.ResolveRetryLimit(), nil
}
