// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/api/podcontract"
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

func TestColdStartTargetNeedsARunningRestoreProxy(t *testing.T) {
	cases := []struct {
		name         string
		runtime      *fakeRuntime
		checkErr     error
		wantPID      int
		wantChecked  bool
		wantErrAbout string
	}{
		{
			name:        "the container runs and PID 1 is the proxy",
			runtime:     &fakeRuntime{resolveContainerPID: 4242},
			wantPID:     4242,
			wantChecked: true,
		},
		{
			name:         "PID 1 is not the proxy",
			runtime:      &fakeRuntime{resolveContainerPID: 4242},
			checkErr:     errors.New("the container's PID 1 is \"sleep infinity\""),
			wantChecked:  true,
			wantErrAbout: "sleep infinity",
		},
		{
			// A fakeRuntime with no PID fails ResolveContainer, as the real
			// runtime does for a container with no running task.
			name:         "the container does not run",
			runtime:      &fakeRuntime{},
			wantErrAbout: "find the PID 1 of container c1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var checkedPID int
			checked := false
			original := checkRestoreProxyFn
			checkRestoreProxyFn = func(pid int) error {
				checked, checkedPID = true, pid
				return tc.checkErr
			}
			t.Cleanup(func() { checkRestoreProxyFn = original })

			w := makeTestController(t, nil)
			w.runtime = tc.runtime
			op := &restoreOperation{controller: w, containerID: "c1"}

			pid, err := op.coldStartTarget(context.Background())

			assert.Equal(t, tc.wantChecked, checked, "it checks PID 1 only for a container that runs")
			if tc.wantErrAbout != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErrAbout)
				assert.Zero(t, pid, "it returns no PID with an error")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantPID, pid)
			assert.Equal(t, tc.wantPID, checkedPID, "it checks the PID it returns")
			assert.Equal(t, []string{"c1"}, tc.runtime.resolvedContainerIDs)
		})
	}
}

func TestWriteColdStartWritesAnEmptyFileToTheProxy(t *testing.T) {
	var gotPID int
	var gotName string
	var gotContents []byte
	calls := 0
	w := makeTestController(t, nil)
	w.writeControlSentinelFn = func(pid int, name string, contents []byte) error {
		calls++
		gotPID, gotName, gotContents = pid, name, contents
		return nil
	}
	w.writePodControlSentinelFn = func(string, string, string, []byte) error {
		t.Error("a cold start must not write through the node's Pod directory")
		return nil
	}

	require.NoError(t, w.writeColdStart(4242))

	assert.Equal(t, 1, calls)
	assert.Equal(t, 4242, gotPID)
	assert.Equal(t, podcontract.ColdStartFile, gotName)
	assert.Empty(t, gotContents)
}

func TestWriteColdStartReturnsTheWriteError(t *testing.T) {
	writeErr := errors.New("write control file: no space left on device")
	w := makeTestController(t, nil)
	w.writeControlSentinelFn = func(int, string, []byte) error { return writeErr }
	w.writePodControlSentinelFn = func(string, string, string, []byte) error {
		t.Error("a cold start must not fall back to the node's Pod directory")
		return nil
	}

	assert.ErrorIs(t, w.writeColdStart(4242), writeErr)
}
