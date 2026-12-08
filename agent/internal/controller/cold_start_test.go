// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/compat"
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
		name              string
		policy            podcontract.RestoreFailurePolicy
		restoreErr        error
		runtime           *fakeRuntime
		proxyErr          error
		wantFailure       *executor.RestoreFailure // the state keeps this very failure
		wantPID           int
		wantBlockedReason string // empty when the cold start is possible
		wantProxyCall     bool
	}{
		{
			name:              "policy fail: nothing else is looked at",
			policy:            podcontract.RestoreFailurePolicyFail,
			restoreErr:        untouched,
			runtime:           &fakeRuntime{resolveContainerPID: 4242},
			wantBlockedReason: "the Pod did not ask for a cold start",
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
			name:              "cold-start, changed container: the proxy is not looked for",
			policy:            podcontract.RestoreFailurePolicyColdStart,
			restoreErr:        changed,
			runtime:           &fakeRuntime{resolveContainerPID: 4242},
			wantFailure:       changed,
			wantBlockedReason: "the restore changed the container while mounting agent bundle into placeholder",
		},
		{
			name:              "cold-start, cleanup failed: the proxy is not looked for",
			policy:            podcontract.RestoreFailurePolicyColdStart,
			restoreErr:        cleanupFailed,
			runtime:           &fakeRuntime{resolveContainerPID: 4242},
			wantFailure:       cleanupFailed,
			wantBlockedReason: "the restore left something it could not undo: abort: unavailable",
		},
		{
			name:              "cold-start, PID 1 is not the proxy",
			policy:            podcontract.RestoreFailurePolicyColdStart,
			restoreErr:        untouched,
			runtime:           &fakeRuntime{resolveContainerPID: 4242},
			proxyErr:          errors.New("the container's PID 1 is \"sleep infinity\""),
			wantFailure:       untouched,
			wantBlockedReason: "the restore proxy is not available: the container's PID 1 is \"sleep infinity\"",
			wantProxyCall:     true,
		},
		{
			name:              "cold-start, the container does not run",
			policy:            podcontract.RestoreFailurePolicyColdStart,
			restoreErr:        untouched,
			runtime:           &fakeRuntime{},
			wantFailure:       untouched,
			wantBlockedReason: "the restore proxy is not available: find the PID 1 of container c1",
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
			assert.Equal(t, tc.wantBlockedReason == "", got.canColdStart())
			if tc.wantBlockedReason == "" {
				assert.Empty(t, got.blockedReason())
			} else {
				assert.Contains(t, got.blockedReason(), tc.wantBlockedReason)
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
	require.True(t, full.canColdStart())
	require.Empty(t, full.blockedReason())

	cases := []struct {
		name              string
		change            func(coldStartState) coldStartState
		wantBlockedReason string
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
			assert.False(t, state.canColdStart())
			assert.Equal(t, tc.wantBlockedReason, state.blockedReason())
		})
	}
}

func TestTallyListsOnlyFailedAndRefusedDestinationsHeldToColdStart(t *testing.T) {
	results := []restoreResult{
		{destination: "a", state: restoreResultFailed, reason: "boom", coldStartPID: 11},
		{destination: "b", state: restoreResultIncompatible, reason: "gpu-count", coldStartPID: 12},
		{destination: "c", state: restoreResultFailed, reason: "boom"},
		// A destination that restored, or has no result yet, is never held.
		{destination: "d", state: restoreResultSucceeded, coldStartPID: 13},
		{destination: "e", state: restoreResultPending, coldStartPID: 14},
	}

	tally := tallyRestoreResults(results)

	assert.Equal(t, []string{"a", "b"}, tally.coldStarted)
	assert.Equal(t, []string{"a", "c"}, tally.failed, "a held destination is still a failed one")
	assert.Equal(t, []string{"b"}, tally.incompatible)
}

func TestVerdictEndsWithTheFallbackSentenceWhenADestinationColdStarts(t *testing.T) {
	cases := []struct {
		name        string
		results     []restoreResult
		wantReason  string
		wantMessage string
	}{
		{
			name:       "one destination, failed",
			results:    []restoreResult{{destination: "main", state: restoreResultFailed, reason: "boom", coldStartPID: 1}},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for all 1 destination container(s) from PodSnapshot snap: main: boom. " +
				"Falling back to the container command.",
		},
		{
			name:       "one destination, refused",
			results:    []restoreResult{{destination: "main", state: restoreResultIncompatible, reason: "gpu-count", coldStartPID: 1}},
			wantReason: podcontract.RestoreReasonIncompatible,
			wantMessage: "Refused restore; this node cannot run the checkpoint: gpu-count. " +
				"Falling back to the container command.",
		},
		{
			name: "one restored and one cold starts",
			results: []restoreResult{
				{destination: "a", state: restoreResultSucceeded},
				{destination: "b", state: restoreResultFailed, reason: "boom", coldStartPID: 2},
			},
			wantReason: podcontract.RestoreReasonPartiallySucceeded,
			wantMessage: "Restored 1 of 2 destination containers from PodSnapshot snap; not restored: b: boom. " +
				"Falling back to the container command for b.",
		},
		{
			name: "one cold starts and one cannot",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "changed", coldStartPID: 0},
				{destination: "b", state: restoreResultFailed, reason: "boom", coldStartPID: 2},
			},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for all 2 destination container(s) from PodSnapshot snap: a: changed; b: boom. " +
				"Falling back to the container command for b.",
		},
		{
			name: "two cold start",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "x", coldStartPID: 1},
				{destination: "b", state: restoreResultIncompatible, reason: "y", coldStartPID: 2},
			},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for 1 destination container(s) and refused 1 incompatible destination(s) " +
				"from PodSnapshot snap: a: x. Falling back to the container command for a, b.",
		},
		{
			// The pass is not over, so the Pod has no terminal message to end.
			name: "a destination is still pending",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "x", coldStartPID: 1},
				{destination: "b", state: restoreResultPending},
			},
			wantReason:  podcontract.RestoreReasonInProgress,
			wantMessage: "Restore from PodSnapshot snap remains in progress: 0 succeeded, 1 failed, 1 pending (b)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict := tallyRestoreResults(tc.results).verdict("snap")
			assert.Equal(t, tc.wantReason, verdict.reason)
			assert.Equal(t, tc.wantMessage, verdict.message)
		})
	}
}

func TestWithFallbackSentenceDoesNotRepeatAFinalPeriod(t *testing.T) {
	assert.Equal(t, "It failed. Falling back to the container command.",
		withFallbackSentence("It failed.", []string{"main"}, 1))
	assert.Equal(t, "It failed. Falling back to the container command for b.",
		withFallbackSentence("It failed", []string{"b"}, 2))
}

func coldStartTestPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "restore-pod", Namespace: "ns", UID: "uid-1"}}
}

// eventMessages returns the messages of the Pod's events by reason.
func eventMessages(t *testing.T, w *NodeController) map[string][]string {
	t.Helper()
	events, err := w.clientset.CoreV1().Events("ns").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	byReason := map[string][]string{}
	for _, event := range events.Items {
		byReason[event.Reason] = append(byReason[event.Reason], event.Message)
	}
	return byReason
}

func TestRequestColdStartWritesAnEmptyFileOnceToTheCheckedProxy(t *testing.T) {
	pod := coldStartTestPod()
	w := makeTestController(t, pod)
	var gotPID int
	var gotName string
	var gotContents []byte
	calls := 0
	w.writeControlSentinelFn = func(pid int, name string, contents []byte) error {
		calls++
		gotPID, gotName, gotContents = pid, name, contents
		return nil
	}
	w.writePodControlSentinelFn = func(string, string, string, []byte) error {
		t.Error("a cold start must not write through the node's Pod directory")
		return nil
	}

	require.NoError(t, w.requestColdStart(context.Background(), pod, "main", 4242, "the checkpoint is missing"))

	assert.Equal(t, 1, calls)
	assert.Equal(t, 4242, gotPID)
	assert.Equal(t, podcontract.ColdStartFile, gotName)
	assert.Empty(t, gotContents)
	events := eventMessages(t, w)
	assert.Equal(t, []string{
		"Restore of container main failed: the checkpoint is missing. Starting the container's own command in place.",
	}, events[coldStartRequestedReason])
	assert.Empty(t, events[coldStartNotPossibleReason])
}

func TestRequestColdStartReportsAFailedWriteAndDoesNotRetry(t *testing.T) {
	pod := coldStartTestPod()
	w := makeTestController(t, pod)
	writeErr := errors.New("no space left on device")
	calls := 0
	w.writeControlSentinelFn = func(int, string, []byte) error {
		calls++
		return writeErr
	}
	w.writePodControlSentinelFn = func(string, string, string, []byte) error {
		t.Error("a cold start must not fall back to the node's Pod directory")
		return nil
	}

	err := w.requestColdStart(context.Background(), pod, "main", 4242, "the checkpoint is missing")

	require.ErrorIs(t, err, writeErr)
	assert.Equal(t, 1, calls, "the agent writes once, as it does for the other control files")
	events := eventMessages(t, w)
	assert.Empty(t, events[coldStartRequestedReason])
	assert.Equal(t, []string{
		"Cold start of container main is not possible: write the cold-start request: no space left on device",
	}, events[coldStartNotPossibleReason])
}

func TestReportColdStartBlockedSaysWhyOnlyForAPodThatAsked(t *testing.T) {
	untouched := &executor.RestoreFailure{Step: executor.StepReadManifest}
	cases := []struct {
		name  string
		state coldStartState
		want  []string
	}{
		{
			name:  "asked, and the restore changed the container",
			state: coldStartState{optedIn: true, failure: &executor.RestoreFailure{Step: executor.StepMountBundle, ContainerChanged: true}},
			want: []string{
				"Cold start of container main is not possible: the restore changed the container while mounting agent bundle into placeholder",
			},
		},
		{
			name:  "asked, and the proxy is not there",
			state: coldStartState{optedIn: true, failure: untouched, proxyErr: errors.New("no proxy")},
			want:  []string{"Cold start of container main is not possible: the restore proxy is not available: no proxy"},
		},
		{name: "asked, and it can", state: coldStartState{optedIn: true, failure: untouched, proxyPID: 100}},
		{name: "did not ask", state: coldStartState{optedIn: false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := coldStartTestPod()
			w := makeTestController(t, pod)

			w.reportColdStartBlocked(context.Background(), pod, "main", tc.state)

			assert.Equal(t, tc.want, eventMessages(t, w)[coldStartNotPossibleReason])
		})
	}
}

func TestWithFallbackFailedSentence(t *testing.T) {
	assert.Equal(t,
		"It failed. Fallback could not be prepared: no space left.",
		withFallbackFailedSentence("It failed", []coldStartFailure{{destination: "main", cause: "no space left."}}, 1))
	assert.Equal(t,
		"It failed. Fallback could not be prepared for a: x; b: y.",
		withFallbackFailedSentence("It failed.", []coldStartFailure{{destination: "a", cause: "x"}, {destination: "b", cause: "y"}}, 2))
}

// heldColdStartHarness records what the pass does to the destinations held to
// cold start: the triggers it writes, with the condition the Pod had when it
// wrote each one, and the destinations it releases.
type heldColdStartHarness struct {
	*gatedRestore
	writes     []string
	conditions []string
	released   []string
	failPIDs   map[int]error
}

func newHeldColdStartHarness(t *testing.T) *heldColdStartHarness {
	t.Helper()
	h := &heldColdStartHarness{gatedRestore: newGatedRestore(t), failPIDs: map[int]error{}}
	h.controller.writeControlSentinelFn = func(pid int, name string, _ []byte) error {
		h.writes = append(h.writes, fmt.Sprintf("%d %s", pid, name))
		h.conditions = append(h.conditions, string(lastPodStatusApply(t, h.controller).GetPatch()))
		return h.failPIDs[pid]
	}
	return h
}

// held is a destination that failed and is held to cold start.
func (h *heldColdStartHarness) held(destination string, pid int) restoreResult {
	return restoreResult{
		destination:      destination,
		state:            restoreResultFailed,
		reason:           "boom",
		coldStartPID:     pid,
		coldStartRelease: func(context.Context) { h.released = append(h.released, destination) },
	}
}

func (h *heldColdStartHarness) record(results ...restoreResult) bool {
	return h.controller.recordRestoreResults(context.Background(), h.pod, h.artifact, results)
}

func (h *heldColdStartHarness) stored(destination string) restoreResult {
	value, ok := h.controller.finishedRestoreDestinations.Load(restoreContainerKey(h.pod.UID, destination))
	if !ok {
		return restoreResult{}
	}
	return value.(restoreResult)
}

func TestPassPublishesTheConditionBeforeItWritesTheTrigger(t *testing.T) {
	h := newHeldColdStartHarness(t)

	requeue := h.record(h.held("main", 77))

	assert.False(t, requeue)
	assert.Equal(t, []string{"77 " + podcontract.ColdStartFile}, h.writes, "one trigger, to the PID that was checked")
	require.Len(t, h.conditions, 1)
	assert.Contains(t, h.conditions[0], "Falling back to the container command.",
		"the Pod already had the fallback sentence when the trigger was written")
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason, "the reason is the one the counts give")
	assert.Contains(t, condition.Message, "main: boom. Falling back to the container command.")
	assert.Empty(t, h.released, "a cold start releases nothing")
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
	assert.True(t, h.stored("main").coldStartRequested)
}

func TestPassDoesNotWriteATriggerAgainInALaterPass(t *testing.T) {
	h := newHeldColdStartHarness(t)
	require.False(t, h.record(h.held("main", 77)))

	// A later pass gets the result that the first pass stored.
	require.False(t, h.record(h.stored("main")))

	assert.Equal(t, []string{"77 " + podcontract.ColdStartFile}, h.writes)
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
	assert.Contains(t, h.condition(t).Message, "Falling back to the container command.")
}

func TestPassEndsADestinationAsBeforeWhenItsTriggerCannotBeWritten(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.failPIDs[77] = errors.New("no space left on device")

	requeue := h.record(h.held("main", 77))

	assert.False(t, requeue)
	assert.Equal(t, []string{"main"}, h.released)
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Equal(t, fmt.Sprintf("Restore failed for all 1 destination container(s) from PodSnapshot %s: main: boom. "+
		"Fallback could not be prepared: write the cold-start request: no space left on device.", h.artifact.SnapshotName),
		condition.Message, "the condition must not promise a cold start that does not happen")
	assert.Empty(t, h.events(t, coldStartRequestedReason))
	assert.Len(t, h.events(t, coldStartNotPossibleReason), 1)
	assert.Zero(t, h.stored("main").coldStartPID)
	assert.NotEmpty(t, h.stored("main").coldStartFailure)
}

func TestPassKeepsTheColdStartOfOneDestinationWhenAnotherTriggerFails(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.failPIDs[2] = errors.New("gone")

	requeue := h.record(h.held("a", 1), h.held("b", 2))

	assert.False(t, requeue)
	assert.Equal(t, []string{"1 " + podcontract.ColdStartFile, "2 " + podcontract.ColdStartFile}, h.writes)
	assert.Equal(t, []string{"b"}, h.released, "only the destination whose trigger failed is released")
	message := h.condition(t).Message
	assert.Contains(t, message, "Falling back to the container command for a.")
	assert.Contains(t, message, "Fallback could not be prepared for b: write the cold-start request: gone.")
}

func TestPassKeepsThePartiallySucceededReasonWhenADestinationColdStarts(t *testing.T) {
	h := newHeldColdStartHarness(t)

	requeue := h.record(restoreResult{destination: "a", state: restoreResultSucceeded}, h.held("b", 2))

	assert.False(t, requeue)
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonPartiallySucceeded, condition.Reason)
	assert.Contains(t, condition.Message, "not restored: b: boom. Falling back to the container command for b.")
	assert.Equal(t, []string{"2 " + podcontract.ColdStartFile}, h.writes)
}

func TestPassEndsEveryHeldDestinationAsBeforeWhenItCannotRecordTheCondition(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.clientset(t).PrependReactor("patch", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})

	requeue := h.record(h.held("a", 1), h.held("b", 2))

	assert.True(t, requeue, "the pass tries again, because it could not publish")
	assert.Empty(t, h.writes, "without the record, the agent writes no trigger")
	assert.ElementsMatch(t, []string{"a", "b"}, h.released)
	assert.Contains(t, h.stored("a").coldStartFailure, "record the restore status: ")
	assert.NotEmpty(t, h.events(t, restoreStatusUpdateFailedReason))
}

func TestPassWaitsForAPendingDestinationBeforeItStartsAColdStart(t *testing.T) {
	h := newHeldColdStartHarness(t)

	requeue := h.record(h.held("a", 1), restoreResult{destination: "b", state: restoreResultPending})

	assert.True(t, requeue)
	assert.Empty(t, h.writes)
	assert.Empty(t, h.released)
	assert.Equal(t, podcontract.RestoreReasonInProgress, h.condition(t).Reason)
	assert.NotContains(t, h.condition(t).Message, "Falling back")
}

// holdHarness runs one destination through the restore worker with a policy
// and records what the agent does to the container: the control files it
// writes and the kills it sends.
type holdHarness struct {
	*gatedRestore
	writes []string
	kills  []int
}

func newHoldHarness(t *testing.T, policy string, annotations map[string]string, mismatches ...compat.Mismatch) *holdHarness {
	t.Helper()
	h := &holdHarness{gatedRestore: newGatedRestore(t, mismatches...)}
	if policy != "" {
		h.pod.Annotations[podcontract.RestoreFailurePolicyAnnotation] = policy
	}
	for key, value := range annotations {
		h.pod.Annotations[key] = value
	}
	h.controller.runtime = &fakeRuntime{resolveContainerPID: 4242}
	h.controller.writeControlSentinelFn = func(pid int, name string, _ []byte) error {
		h.writes = append(h.writes, fmt.Sprintf("%d %s", pid, name))
		return nil
	}
	h.controller.sendSignalFn = func(_ logr.Logger, pid int, _ syscall.Signal, _ string) error {
		h.kills = append(h.kills, pid)
		return nil
	}
	replaceRestoreProxyCheck(t, func(int) error { return nil })
	return h
}

func (h *holdHarness) failWith(err error) {
	h.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, err
	}
}

func (h *holdHarness) message(t *testing.T) string { return h.condition(t).Message }

func TestARestoreThatFailsColdStartsWhenThePodAsked(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.failWith(untouched(errors.New("artifact is missing")))

	requeue := h.runRestore(t)

	assert.False(t, requeue)
	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes, "the agent asks for a cold start and nothing else")
	assert.Empty(t, h.kills, "a cold start must not kill the container")
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Contains(t, condition.Message, "artifact is missing")
	assert.Contains(t, condition.Message, "Falling back to the container command.")
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
}

func TestARestoreThatFailsEndsAsBeforeWhenThePodDidNotAsk(t *testing.T) {
	for name, policy := range map[string]string{"no annotation": "", "fail": "fail", "unknown value": "cold_start"} {
		t.Run(name, func(t *testing.T) {
			h := newHoldHarness(t, policy, nil)
			h.failWith(untouched(errors.New("artifact is missing")))

			h.runRestore(t)

			assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes)
			assert.Equal(t, []int{4242}, h.kills)
			assert.NotContains(t, h.message(t), "Falling back")
			assert.Empty(t, h.events(t, coldStartRequestedReason))
			assert.Empty(t, h.events(t, coldStartNotPossibleReason), "a Pod that did not ask gets no event")
		})
	}
}

func TestARestoreThatChangedTheContainerEndsAsBeforeAndSaysWhy(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.failWith(changedByCRIU)

	h.runRestore(t)

	assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes)
	assert.Equal(t, []int{4242}, h.kills)
	assert.NotContains(t, h.message(t), "Falling back")
	events := h.events(t, coldStartNotPossibleReason)
	require.Len(t, events, 1)
	assert.Contains(t, events[0].Message, "the restore changed the container while restoring with CRIU")
}

func TestARestoreWithNoRestoreProxyEndsAsBeforeAndSaysWhy(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.failWith(untouched(errors.New("artifact is missing")))
	replaceRestoreProxyCheck(t, func(int) error { return errors.New("the container's PID 1 is \"sleep\"") })

	h.runRestore(t)

	assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes)
	assert.Equal(t, []int{4242}, h.kills)
	events := h.events(t, coldStartNotPossibleReason)
	require.Len(t, events, 1)
	assert.Contains(t, events[0].Message, "the restore proxy is not available")
}

func TestARestoreThatCannotRetryColdStartsToo(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart),
		map[string]string{podcontract.RestoreRetryLimitAnnotation: "2"})
	h.controller.config.Restore.TimeoutSeconds = 600
	h.failWith(&executor.RestoreFailure{Step: executor.StepReadManifest, Cause: errors.New("manifest is damaged"), NonRetryable: true})

	h.runRestore(t)

	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes)
	assert.Empty(t, h.kills)
	assert.Contains(t, h.message(t), "Falling back to the container command.")
}

func TestARefusedRestoreColdStartsWhenThePodAsked(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.controller.restoreFn = refuseWith(compat.Mismatch{Check: "gpu-count", Source: "1", Target: "0"})

	h.runRestore(t)

	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes)
	assert.Empty(t, h.kills)
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason, "the reason stays the refusal")
	assert.Contains(t, condition.Message, "Falling back to the container command.")
}

func TestARefusedRestoreEndsAsBeforeWhenThePodDidNotAsk(t *testing.T) {
	h := newHoldHarness(t, "", nil)
	h.controller.restoreFn = refuseWith(compat.Mismatch{Check: "gpu-count", Source: "1", Target: "0"})

	h.runRestore(t)

	assert.Empty(t, h.writes, "today a refused destination keeps its placeholder, and nothing is written")
	assert.Empty(t, h.kills)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, h.condition(t).Reason)
	assert.NotContains(t, h.message(t), "Falling back")
}

func TestAColdStartThatCannotBeWrittenEndsAsBefore(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.failWith(untouched(errors.New("artifact is missing")))
	h.controller.writeControlSentinelFn = func(pid int, name string, _ []byte) error {
		h.writes = append(h.writes, fmt.Sprintf("%d %s", pid, name))
		if name == podcontract.ColdStartFile {
			return errors.New("no space left on device")
		}
		return nil
	}

	h.runRestore(t)

	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile, "4242 " + podcontract.RestoreFailedFile}, h.writes,
		"after the cold start fails, the agent writes restore-failed and kills, as it does without the feature")
	assert.Equal(t, []int{4242}, h.kills)
	assert.Contains(t, h.message(t), "Fallback could not be prepared: write the cold-start request: no space left on device.")
	assert.NotContains(t, h.message(t), "Falling back")
}

var gpuCountMismatch = compat.Mismatch{Check: "gpu-count", Source: "1", Target: "0"}

func TestAPodThePreflightCheckRefusedColdStartsWhenItAsked(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil, gpuCountMismatch)

	h.reconcile(t)

	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes)
	assert.Empty(t, h.kills)
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason, "the reason stays the refusal")
	assert.Contains(t, condition.Message, "gpu-count")
	assert.Contains(t, condition.Message, "Falling back to the container command.")
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
	assert.Len(t, h.comparison.calls, 1, "the compatibility check ran once, at the preflight gate")
}

func TestAPodThePreflightCheckRefusedEndsAsBeforeWhenItDidNotAsk(t *testing.T) {
	h := newHoldHarness(t, "", nil, gpuCountMismatch)

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, h.condition(t).Reason)
	assert.NotContains(t, h.message(t), "Falling back")
	assert.Empty(t, h.events(t, coldStartRequestedReason))
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestAPodThePreflightCheckRefusedEndsAsBeforeWhenNoProxyRuns(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil, gpuCountMismatch)
	replaceRestoreProxyCheck(t, func(int) error { return errors.New("the container's PID 1 is \"sleep\"") })

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, h.condition(t).Reason)
	assert.NotContains(t, h.message(t), "Falling back")
	events := h.events(t, coldStartNotPossibleReason)
	require.Len(t, events, 1)
	assert.Contains(t, events[0].Message, "the restore proxy is not available")
}

const restartedFallbackMessage = "Restore of container main failed: artifact is missing. Falling back to the container command."

// restartedAfterTheCondition is a Pod the agent restarted under, after it
// published the condition that chose a cold start and before the proxy started
// the command.
func restartedAfterTheCondition(t *testing.T, message string) *holdHarness {
	t.Helper()
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.pod.Finalizers = []string{restorePodFinalizer}
	h.pod.Status.Conditions = append(h.pod.Status.Conditions, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  podcontract.RestoreReasonFailed,
		Message: message,
	})
	return h
}

func TestARestartKeepsAColdStartThatWasRequested(t *testing.T) {
	h := restartedAfterTheCondition(t, restartedFallbackMessage)
	h.controller.controlSentinelExistsFn = func(_ int, name string) (bool, error) {
		return name == podcontract.ColdStartFile, nil
	}

	h.reconcile(t)

	assert.Empty(t, h.writes, "the proxy takes the trigger that is there; the agent writes nothing")
	assert.Empty(t, h.kills)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestARestartLeavesACommandThatAlreadyRuns(t *testing.T) {
	h := restartedAfterTheCondition(t, restartedFallbackMessage)
	replaceRestoreProxyCheck(t, func(int) error { return errors.New("the container's PID 1 is \"sleep\"") })

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills, "the agent must never kill a command that runs")
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestARestartEndsAColdStartThatWasNeverRequested(t *testing.T) {
	h := restartedAfterTheCondition(t, restartedFallbackMessage)

	h.reconcile(t)

	assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes, "the agent ends the restore as it does without the feature")
	assert.Equal(t, []int{4242}, h.kills)
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason, "the reason stays")
	assert.Equal(t,
		"Restore of container main failed: artifact is missing. "+
			"Fallback could not be prepared: the agent restarted before the cold start was requested.",
		condition.Message)
	assert.Len(t, h.events(t, coldStartNotPossibleReason), 1)
}

func TestARestartDoesNotLookAtAPodThatChoseNoColdStart(t *testing.T) {
	h := restartedAfterTheCondition(t, "Restore of container main failed: artifact is missing")
	h.controller.controlSentinelExistsFn = func(int, string) (bool, error) {
		t.Error("the agent looked at a container of a Pod that chose no cold start")
		return false, nil
	}

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestARestartCannotTellWhetherTheTriggerExistsAndLeavesTheContainer(t *testing.T) {
	h := restartedAfterTheCondition(t, restartedFallbackMessage)
	h.controller.controlSentinelExistsFn = func(int, string) (bool, error) { return false, errors.New("permission denied") }

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestRecoveredMessage(t *testing.T) {
	const failure = "Restore of 2 of 3 containers failed: a: x; b: y."
	for name, tc := range map[string]struct {
		message  string
		total    int
		kept     []string
		released []coldStartFailure
		want     string
	}{
		"one destination released": {
			message:  "Restore of container main failed: boom. Falling back to the container command.",
			total:    1,
			released: []coldStartFailure{{cause: "late"}},
			want:     "Restore of container main failed: boom. Fallback could not be prepared: late.",
		},
		"one of two released": {
			total:    3,
			message:  failure + " Falling back to the container command for a, b.",
			kept:     []string{"a"},
			released: []coldStartFailure{{destination: "b", cause: "late"}},
			want:     failure + " Falling back to the container command for a. Fallback could not be prepared for b: late.",
		},
		"all released": {
			total:    3,
			message:  failure + " Falling back to the container command for a, b.",
			released: []coldStartFailure{{destination: "a", cause: "late"}, {destination: "b", cause: "late"}},
			want:     failure + " Fallback could not be prepared for a: late; b: late.",
		},
		"text after the sentence stays": {
			total:    3,
			message:  failure + " Falling back to the container command for a, b. Fallback could not be prepared for c: early.",
			kept:     []string{"a", "b"},
			released: []coldStartFailure{{destination: "d", cause: "late"}},
			want: failure + " Falling back to the container command for a, b. " +
				"Fallback could not be prepared for c: early. Fallback could not be prepared for d: late.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			mark, found := findFallbackSentence(tc.message)
			require.True(t, found)

			assert.Equal(t, tc.want, recoveredMessage(tc.message, mark, tc.kept, tc.released, tc.total))
		})
	}
}

func TestFindFallbackSentence(t *testing.T) {
	mark, found := findFallbackSentence("x. Falling back to the container command for a-1, b.")
	require.True(t, found)
	assert.Equal(t, []string{"a-1", "b"}, mark.destinations)

	mark, found = findFallbackSentence("x. Falling back to the container command.")
	require.True(t, found)
	assert.Empty(t, mark.destinations)

	_, found = findFallbackSentence("x. Fallback could not be prepared: late.")
	assert.False(t, found)
}
