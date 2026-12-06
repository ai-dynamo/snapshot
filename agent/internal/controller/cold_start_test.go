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

func TestColdStartableAgreesWithWhatTheFailureChanged(t *testing.T) {
	cleanupFailed := errors.New("abort PageBroker restore: unavailable")
	for _, changed := range []bool{false, true} {
		for _, cleanup := range []error{nil, cleanupFailed} {
			for _, nonRetryable := range []bool{false, true} {
				failure := &executor.RestoreFailure{ContainerChanged: changed, Cleanup: cleanup, NonRetryable: nonRetryable}
				name := fmt.Sprintf("changed=%t cleanup=%t nonRetryable=%t", changed, cleanup != nil, nonRetryable)
				t.Run(name, func(t *testing.T) {
					changes := failure.Changes()
					assert.Equal(t, coldStartable(failure), changes == "", "Changes() = %q", changes)
				})
			}
		}
	}
}

// replaceRestoreProxyCheck replaces the PID 1 check for one test. The returned
// pointer counts the calls.
func replaceRestoreProxyCheck(t *testing.T, check func(int) error) *int {
	t.Helper()
	calls := 0
	original := checkRestoreProxyFn
	checkRestoreProxyFn = func(pid int) error {
		calls++
		return check(pid)
	}
	t.Cleanup(func() { checkRestoreProxyFn = original })
	return &calls
}

func TestNewColdStartState(t *testing.T) {
	changed := &executor.RestoreFailure{Step: executor.StepMountBundle, ContainerChanged: true, Cause: errors.New("restore failed")}
	cleanupFailed := &executor.RestoreFailure{Step: executor.StepPrepareRestore, Cause: errors.New("prepare failed"), Cleanup: errors.New("abort: unavailable")}
	untouched := &executor.RestoreFailure{Step: executor.StepReadManifest, Cause: errors.New("checkpoint is damaged"), NonRetryable: true}
	cases := []struct {
		name          string
		policy        podcontract.RestoreFailurePolicy
		restoreErr    error
		runtime       *fakeRuntime
		proxyErr      error
		wantFailure   *executor.RestoreFailure // the state keeps this very failure
		wantPID       int
		wantWhyNot    string // empty when the cold start is possible
		wantProxyCall bool
	}{
		{
			name:       "policy fail: nothing else is looked at",
			policy:     podcontract.RestoreFailurePolicyFail,
			restoreErr: untouched,
			runtime:    &fakeRuntime{resolveContainerPID: 4242},
			wantWhyNot: "the Pod did not ask for a cold start",
		},
		{
			name:          "cold-start, untouched container, proxy is PID 1: possible",
			policy:        podcontract.RestoreFailurePolicyColdStart,
			restoreErr:    untouched,
			runtime:       &fakeRuntime{resolveContainerPID: 4242},
			wantFailure:   untouched,
			wantPID:       4242,
			wantProxyCall: true,
		},
		{
			name:          "cold-start, wrapped failure: possible",
			policy:        podcontract.RestoreFailurePolicyColdStart,
			restoreErr:    fmt.Errorf("restore used all 3 attempts: %w", untouched),
			runtime:       &fakeRuntime{resolveContainerPID: 4242},
			wantFailure:   untouched,
			wantPID:       4242,
			wantProxyCall: true,
		},
		{
			name:          "cold-start, error that is not a RestoreFailure: counts as untouched",
			policy:        podcontract.RestoreFailurePolicyColdStart,
			restoreErr:    errors.New("restore function failed"),
			runtime:       &fakeRuntime{resolveContainerPID: 4242},
			wantPID:       4242,
			wantProxyCall: true,
		},
		{
			name:        "cold-start, changed container: the proxy is not looked for",
			policy:      podcontract.RestoreFailurePolicyColdStart,
			restoreErr:  changed,
			runtime:     &fakeRuntime{resolveContainerPID: 4242},
			wantFailure: changed,
			wantWhyNot:  "the restore changed the container while mounting agent bundle into placeholder",
		},
		{
			name:        "cold-start, cleanup failed: the proxy is not looked for",
			policy:      podcontract.RestoreFailurePolicyColdStart,
			restoreErr:  cleanupFailed,
			runtime:     &fakeRuntime{resolveContainerPID: 4242},
			wantFailure: cleanupFailed,
			wantWhyNot:  "the restore left something it could not undo while preparing PageBroker restore: abort: unavailable",
		},
		{
			name:          "cold-start, PID 1 is not the proxy",
			policy:        podcontract.RestoreFailurePolicyColdStart,
			restoreErr:    untouched,
			runtime:       &fakeRuntime{resolveContainerPID: 4242},
			proxyErr:      errors.New("the container's PID 1 is \"sleep infinity\""),
			wantFailure:   untouched,
			wantWhyNot:    "the restore proxy is not available: the container's PID 1 is \"sleep infinity\"",
			wantProxyCall: true,
		},
		{
			name:        "cold-start, the container does not run",
			policy:      podcontract.RestoreFailurePolicyColdStart,
			restoreErr:  untouched,
			runtime:     &fakeRuntime{},
			wantFailure: untouched,
			wantWhyNot:  "the restore proxy is not available: find the PID 1 of container c1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proxyCalls := replaceRestoreProxyCheck(t, func(int) error { return tc.proxyErr })
			w := makeTestController(t, nil)
			w.runtime = tc.runtime
			op := &restoreOperation{controller: w, containerID: "c1"}

			got := op.newColdStartState(context.Background(), tc.policy, tc.restoreErr)

			assert.Equal(t, tc.policy == podcontract.RestoreFailurePolicyColdStart, got.optedIn)
			if tc.wantFailure != nil {
				assert.Same(t, tc.wantFailure, got.failure, "the state keeps the failure and does not copy it")
			}
			assert.Equal(t, tc.wantPID, got.proxyPID)
			assert.Equal(t, tc.wantWhyNot == "", got.possible())
			if tc.wantWhyNot == "" {
				assert.Empty(t, got.whyNot())
			} else {
				assert.Contains(t, got.whyNot(), tc.wantWhyNot)
			}
			assert.Equal(t, tc.wantProxyCall, *proxyCalls > 0, "the proxy check runs only for a container that passed the gate")
		})
	}

	t.Run("policy fail leaves the state empty", func(t *testing.T) {
		w := makeTestController(t, nil)
		w.runtime = &fakeRuntime{resolveContainerPID: 4242}
		op := &restoreOperation{controller: w, containerID: "c1"}

		got := op.newColdStartState(context.Background(), podcontract.RestoreFailurePolicyFail, untouched)

		assert.Equal(t, coldStartState{optedIn: false}, got)
	})
}

func TestColdStartStateNeedsEveryPart(t *testing.T) {
	untouched := &executor.RestoreFailure{Step: executor.StepReadManifest}
	full := coldStartState{optedIn: true, failure: untouched, proxyPID: 4242}
	require.True(t, full.possible())
	require.Empty(t, full.whyNot())

	cases := []struct {
		name       string
		change     func(coldStartState) coldStartState
		wantWhyNot string
	}{
		{"the Pod did not ask", func(p coldStartState) coldStartState { p.optedIn = false; return p }, "the Pod did not ask for a cold start"},
		{"no failure", func(p coldStartState) coldStartState { p.failure = nil; return p }, "the restore failure is not known"},
		{
			"the container changed",
			func(p coldStartState) coldStartState {
				p.failure = &executor.RestoreFailure{ContainerChanged: true}
				return p
			},
			"the restore changed the container",
		},
		{"the proxy is missing", func(p coldStartState) coldStartState { p.proxyErr = errors.New("gone"); return p }, "the restore proxy is not available: gone"},
		{"the proxy was not looked for", func(p coldStartState) coldStartState { p.proxyPID = 0; return p }, "the restore proxy was not looked for"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := tc.change(full)
			assert.False(t, state.possible())
			assert.Equal(t, tc.wantWhyNot, state.whyNot())
		})
	}
}

func TestNewPodColdStartState(t *testing.T) {
	untouched := &executor.RestoreFailure{Step: executor.StepReadManifest}
	possible := coldStartState{optedIn: true, failure: untouched, proxyPID: 100}
	changed := coldStartState{
		optedIn: true,
		failure: &executor.RestoreFailure{Step: executor.StepMountBundle, ContainerChanged: true},
	}
	const changedText = "the restore changed the container while mounting agent bundle into placeholder"
	noProxy := coldStartState{optedIn: true, failure: untouched, proxyErr: errors.New("no proxy")}
	const noProxyText = "the restore proxy is not available: no proxy"
	notOptedIn := coldStartState{optedIn: false}
	const partialText = "some destination containers restored, and a Pod does not cold start only the others"

	result := func(destination string, state restoreResultState) restoreResult {
		return restoreResult{destination: destination, state: state}
	}
	cases := []struct {
		name         string
		results      []restoreResult
		states       map[string]coldStartState
		wantOptedIn  bool
		wantPartial  bool
		wantBlocked  []string // destinations, in order
		wantPossible bool
		wantWhyNot   string
	}{
		{
			name:    "every container restored: nothing to decide",
			results: []restoreResult{result("main", restoreResultSucceeded)},
		},
		{
			name:    "a container is still pending: nothing to decide yet",
			results: []restoreResult{result("main", restoreResultFailed), result("side", restoreResultPending)},
			states:  map[string]coldStartState{"main": possible},
		},
		{
			name:        "the Pod did not ask for a cold start: silent",
			results:     []restoreResult{result("main", restoreResultFailed)},
			states:      map[string]coldStartState{"main": notOptedIn},
			wantBlocked: []string{"main"},
		},
		{
			name:        "no state for any container: counts as not asked, silent",
			results:     []restoreResult{result("main", restoreResultFailed)},
			wantBlocked: []string{"main"},
		},
		{
			name:         "one container failed and can cold start",
			results:      []restoreResult{result("main", restoreResultFailed)},
			states:       map[string]coldStartState{"main": possible},
			wantOptedIn:  true,
			wantPossible: true,
		},
		{
			name:         "one container was refused as incompatible and can cold start",
			results:      []restoreResult{result("main", restoreResultIncompatible)},
			states:       map[string]coldStartState{"main": possible},
			wantOptedIn:  true,
			wantPossible: true,
		},
		{
			name:         "two containers did not restore and both can cold start",
			results:      []restoreResult{result("main", restoreResultFailed), result("side", restoreResultIncompatible)},
			states:       map[string]coldStartState{"main": possible, "side": possible},
			wantOptedIn:  true,
			wantPossible: true,
		},
		{
			name:        "one container cannot: its reason has no container name",
			results:     []restoreResult{result("main", restoreResultFailed)},
			states:      map[string]coldStartState{"main": changed},
			wantOptedIn: true,
			wantBlocked: []string{"main"},
			wantWhyNot:  changedText,
		},
		{
			name:        "two containers, one cannot: only that one is named",
			results:     []restoreResult{result("main", restoreResultFailed), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"main": possible, "side": changed},
			wantOptedIn: true,
			wantBlocked: []string{"side"},
			wantWhyNot:  "side: " + changedText,
		},
		{
			name:        "two containers, both cannot: both are named, in order",
			results:     []restoreResult{result("main", restoreResultFailed), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"main": noProxy, "side": changed},
			wantOptedIn: true,
			wantBlocked: []string{"main", "side"},
			wantWhyNot:  "main: " + noProxyText + "; side: " + changedText,
		},
		{
			name:        "one restored, one failed and can cold start: a partial success is not cold started",
			results:     []restoreResult{result("main", restoreResultSucceeded), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"side": possible},
			wantOptedIn: true,
			wantPartial: true,
			wantWhyNot:  partialText,
		},
		{
			name:        "one restored, one failed and cannot: the partial success comes first",
			results:     []restoreResult{result("main", restoreResultSucceeded), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"side": changed},
			wantOptedIn: true,
			wantPartial: true,
			wantBlocked: []string{"side"},
			wantWhyNot:  partialText + "; side: " + changedText,
		},
		{
			name:        "a container with no state cannot cold start",
			results:     []restoreResult{result("main", restoreResultFailed), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"main": possible},
			wantOptedIn: true,
			wantBlocked: []string{"side"},
			wantWhyNot:  "side: the restore failure is not known",
		},
		{
			name:        "one container asked and the other did not: the other is named",
			results:     []restoreResult{result("main", restoreResultFailed), result("side", restoreResultFailed)},
			states:      map[string]coldStartState{"main": possible, "side": notOptedIn},
			wantOptedIn: true,
			wantBlocked: []string{"side"},
			wantWhyNot:  "side: the Pod did not ask for a cold start",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := newPodColdStartState(tc.results, tc.states)

			assert.Equal(t, tc.wantOptedIn, got.optedIn)
			assert.Equal(t, tc.wantPartial, got.partial)
			var blocked []string
			for _, b := range got.blocked {
				blocked = append(blocked, b.destination)
			}
			assert.Equal(t, tc.wantBlocked, blocked)
			assert.Equal(t, tc.wantPossible, got.possible())
			assert.Equal(t, tc.wantWhyNot, got.whyNot())
		})
	}
}
