// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
)

func TestColdStartableReadsChangedAndCleanupOnly(t *testing.T) {
	cleanupFailed := errors.New("abort PageBroker restore: unavailable")
	cases := []struct {
		name         string
		changed      bool
		cleanup      error
		nonRetryable bool
		want         bool
	}{
		{name: "untouched", want: true},
		{name: "untouched and non-retryable", nonRetryable: true, want: true},
		{name: "changed", changed: true},
		{name: "changed and non-retryable", changed: true, nonRetryable: true},
		{name: "cleanup failed", cleanup: cleanupFailed},
		{name: "cleanup failed and non-retryable", cleanup: cleanupFailed, nonRetryable: true},
		{name: "changed and cleanup failed", changed: true, cleanup: cleanupFailed},
		{name: "changed, cleanup failed and non-retryable", changed: true, cleanup: cleanupFailed, nonRetryable: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failure := &executor.RestoreFailure{
				Step:             executor.StepPrepareRestore,
				Cause:            errors.New("restore failed"),
				NonRetryable:     tc.nonRetryable,
				ContainerChanged: tc.changed,
				Cleanup:          tc.cleanup,
			}
			assert.Equal(t, tc.want, coldStartable(failure))
		})
	}
}

func TestColdStartableNilFailure(t *testing.T) {
	assert.False(t, coldStartable(nil))
}

// A restore that ends is read from the error the controller holds, which may be
// wrapped on the way, as retriesExhausted does.
func TestColdStartableReadsTheErrorTheControllerHolds(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "a plain error, as from a replaced restore function",
			err:  errors.New("restore failed"),
			want: true,
		},
		{
			name: "a step error without a RestoreFailure",
			err:  &executor.StepError{Step: executor.StepResolveArtifact, Err: errors.New("no artifact")},
			want: true,
		},
		{
			name: "an untouched RestoreFailure",
			err:  &executor.RestoreFailure{Step: executor.StepValidateManifest, Cause: errors.New("mismatch"), NonRetryable: true},
			want: true,
		},
		{
			name: "an untouched RestoreFailure that retries wrapped",
			err: fmt.Errorf("restore used all 3 attempts: %w",
				&executor.RestoreFailure{Step: executor.StepPrepareRestore, Cause: errors.New("store unreachable")}),
			want: true,
		},
		{
			name: "a changed RestoreFailure that retries wrapped",
			err: fmt.Errorf("restore used all 3 attempts: %w",
				&executor.RestoreFailure{Step: executor.StepRestoreCRIU, Cause: errors.New("criu failed"), ContainerChanged: true}),
		},
		{
			name: "a failure with a failed cleanup",
			err: &executor.RestoreFailure{
				Step: executor.StepPrepareRestore, Cause: errors.New("restore failed"), Cleanup: errors.New("abort failed"), NonRetryable: true,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, coldStartable(restoreFailureOf(tc.err)))
		})
	}
}

// A container that stopped during the attempt has no proxy to cold start. The
// recovery code marks it as changed, so the gate refuses it.
func TestColdStartableRefusesAStoppedContainer(t *testing.T) {
	failure := stoppedDuringAttempt(untouched(errors.New("restore failed")))
	assert.False(t, coldStartable(failure))
}
