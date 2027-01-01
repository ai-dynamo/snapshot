// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/coldstartstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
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
			var checkedSpec *specs.Spec
			checked := false
			original := waitForRestoreProxyFn
			waitForRestoreProxyFn = func(_ context.Context, pid int, spec *specs.Spec) error {
				checked, checkedPID, checkedSpec = true, pid, spec
				return tc.checkErr
			}
			t.Cleanup(func() { waitForRestoreProxyFn = original })

			wantSpec := &specs.Spec{Process: &specs.Process{Args: []string{podcontract.RestoreProxyPath}}}
			if tc.runtime.resolveContainerPID > 0 {
				pid := tc.runtime.resolveContainerPID
				tc.runtime.resolveContainerFn = func(_ context.Context, id string) (int, *specs.Spec, error) {
					tc.runtime.resolvedContainerIDs = append(tc.runtime.resolvedContainerIDs, id)
					return pid, wantSpec, nil
				}
			}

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
			assert.Same(t, wantSpec, checkedSpec, "it passes the container OCI spec to the proxy wait")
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

// replaceRestoreProxyCheck replaces the PID 1 checks for one test. The returned
// pointer counts the calls.
func replaceRestoreProxyCheck(t *testing.T, check func(int) error) *int {
	t.Helper()
	calls := 0
	originalCheck := checkRestoreProxyFn
	originalWait := waitForRestoreProxyFn
	checkRestoreProxyFn = func(pid int) error {
		calls++
		return check(pid)
	}
	waitForRestoreProxyFn = func(_ context.Context, pid int, _ *specs.Spec) error {
		calls++
		return check(pid)
	}
	t.Cleanup(func() {
		checkRestoreProxyFn = originalCheck
		waitForRestoreProxyFn = originalWait
	})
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

// A pending destination is not a result yet, so a pass that is not over does
// not list it as held. The verdict table below covers the messages.
func TestTallyDoesNotListARestoredOrPendingDestinationAsHeld(t *testing.T) {
	tally := tallyRestoreResults([]restoreResult{
		{destination: "a", state: restoreResultFailed, reason: "boom", coldStart: coldStartTask{pid: 11}},
		{destination: "b", state: restoreResultSucceeded, coldStart: coldStartTask{pid: 13}},
		{destination: "c", state: restoreResultPending, coldStart: coldStartTask{pid: 14}},
	})

	assert.Equal(t, []string{"a"}, tally.coldStarted)
	assert.Equal(t, []string{"a"}, tally.failed, "a held destination is still a failed one")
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
			results:    []restoreResult{{destination: "main", state: restoreResultFailed, reason: "boom", coldStart: coldStartTask{pid: 1}}},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for all 1 destination container(s) from PodSnapshot snap: main: boom. " +
				"Falling back to the container command.",
		},
		{
			name:       "one destination, refused",
			results:    []restoreResult{{destination: "main", state: restoreResultIncompatible, reason: "gpu-count", coldStart: coldStartTask{pid: 1}}},
			wantReason: podcontract.RestoreReasonIncompatible,
			wantMessage: "Refused restore; this node cannot run the checkpoint: gpu-count. " +
				"Falling back to the container command.",
		},
		{
			name: "one restored and one cold starts",
			results: []restoreResult{
				{destination: "a", state: restoreResultSucceeded},
				{destination: "b", state: restoreResultFailed, reason: "boom", coldStart: coldStartTask{pid: 2}},
			},
			wantReason: podcontract.RestoreReasonPartiallySucceeded,
			wantMessage: "Restored 1 of 2 destination containers from PodSnapshot snap; not restored: b: boom. " +
				"Falling back to the container command for b.",
		},
		{
			name: "one cold starts and one cannot",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "changed", coldStart: coldStartTask{pid: 0}},
				{destination: "b", state: restoreResultFailed, reason: "boom", coldStart: coldStartTask{pid: 2}},
			},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for all 2 destination container(s) from PodSnapshot snap: a: changed; b: boom. " +
				"Falling back to the container command for b.",
		},
		{
			name: "two cold start",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "x", coldStart: coldStartTask{pid: 1}},
				{destination: "b", state: restoreResultIncompatible, reason: "y", coldStart: coldStartTask{pid: 2}},
			},
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for 1 destination container(s) and refused 1 incompatible destination(s) " +
				"from PodSnapshot snap: a: x. Falling back to the container command for a, b.",
		},
		{
			name: "a destination that restored is never held",
			results: []restoreResult{
				{destination: "a", state: restoreResultSucceeded, coldStart: coldStartTask{pid: 3}},
				{destination: "b", state: restoreResultFailed, reason: "boom"},
			},
			wantReason:  podcontract.RestoreReasonPartiallySucceeded,
			wantMessage: "Restored 1 of 2 destination containers from PodSnapshot snap; not restored: b: boom",
		},
		{
			// The pass is not over: no terminal message.
			name: "a destination is still pending",
			results: []restoreResult{
				{destination: "a", state: restoreResultFailed, reason: "x", coldStart: coldStartTask{pid: 1}},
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

func TestWithFallbackFailedSentence(t *testing.T) {
	assert.Equal(t,
		"It failed. Fallback could not be prepared: no space left.",
		withFallbackFailedSentence("It failed", []coldStartFailure{{destination: "main", cause: "no space left."}}, 1))
	assert.Equal(t,
		"It failed. Fallback could not be prepared for a: x; b: y.",
		withFallbackFailedSentence("It failed.", []coldStartFailure{{destination: "a", cause: "x"}, {destination: "b", cause: "y"}}, 2))
}

func coldStartTestPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "restore-pod", Namespace: "ns", UID: "uid-1"}}
}

// requestColdStartTestController returns a Pod and a controller whose write of
// the cold-start file is write.
func requestColdStartTestController(t *testing.T, write func(pid int, name string, contents []byte) error) (*corev1.Pod, *NodeController) {
	t.Helper()
	pod := coldStartTestPod()
	w := makeTestController(t, pod)
	w.writeRestoreSentinelFn = write
	return pod, w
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
	var gotPID int
	var gotName string
	var gotContents []byte
	calls := 0
	pod, w := requestColdStartTestController(t, func(pid int, name string, contents []byte) error {
		calls++
		gotPID, gotName, gotContents = pid, name, contents
		return nil
	})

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
	writeErr := errors.New("no space left on device")
	calls := 0
	pod, w := requestColdStartTestController(t, func(int, string, []byte) error {
		calls++
		return writeErr
	})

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

// heldColdStartHarness records the triggers the pass writes, whether the Pod had a
// condition write at each trigger, and the destinations it ends the old way. A destination is ended
// the old way when its container is killed.
type heldColdStartHarness struct {
	*gatedRestore
	writes []string
	// conditionBeforeTrigger is, for each trigger, whether the agent had already
	// written the condition.
	conditionBeforeTrigger []bool
	released               []string
	failPIDs               map[int]error
	// destinations maps the PID of a held container to its destination.
	destinations map[int]string
}

// statusApplyCount counts the writes of the Pod status.
func statusApplyCount(w *NodeController) int {
	count := 0
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if patch, ok := action.(clientgotesting.PatchAction); ok && patch.GetSubresource() == "status" {
			count++
		}
	}
	return count
}

func newHeldColdStartHarness(t *testing.T) *heldColdStartHarness {
	t.Helper()
	h := &heldColdStartHarness{gatedRestore: newGatedRestore(t), failPIDs: map[int]error{}, destinations: map[int]string{}}
	h.controller.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		if name != podcontract.ColdStartFile {
			// The restore-failed marker of a destination that is ended the old way.
			return nil
		}
		h.writes = append(h.writes, fmt.Sprintf("%d %s", pid, name))
		h.conditionBeforeTrigger = append(h.conditionBeforeTrigger, hasPodStatusApply(h.controller))
		return h.failPIDs[pid]
	}
	h.controller.sendSignalFn = func(_ logr.Logger, pid int, _ syscall.Signal, _ string) error {
		h.released = append(h.released, h.destinations[pid])
		return nil
	}
	h.controller.runtime.(*fakeRuntime).resolveContainerPID = 1
	h.controller.runtime.(*fakeRuntime).resolveContainerPIDs = map[string]int{}
	return h
}

// held is a destination that failed and is held to cold start. Its container is
// the one the pass ends the old way if the cold start cannot start.
func (h *heldColdStartHarness) held(destination string, pid int) restoreResult {
	containerID := "container-" + destination
	h.controller.runtime.(*fakeRuntime).resolveContainerPIDs[containerID] = pid
	h.destinations[pid] = destination
	return restoreResult{
		destination: destination,
		state:       restoreResultFailed,
		reason:      "boom",
		coldStart:   coldStartTask{pid: pid, containerID: containerID, restoreErr: errors.New("boom")},
	}
}

func (h *heldColdStartHarness) record(results ...restoreResult) bool {
	h.controller.startPassColdStarts(context.Background(), h.pod, results)
	return h.controller.recordRestoreResults(context.Background(), h.pod, h.artifact, results)
}

func (h *heldColdStartHarness) stored(destination string) restoreResult {
	value, ok := h.controller.finishedRestoreDestinations.Load(restoreContainerKey(h.pod.UID, destination))
	if !ok {
		return restoreResult{}
	}
	return value.(restoreResult)
}

func TestPassWritesTheConditionOnceAfterTheTrigger(t *testing.T) {
	h := newHeldColdStartHarness(t)

	requeue := h.record(h.held("main", 77))

	assert.False(t, requeue)
	assert.Equal(t, []string{"77 " + podcontract.ColdStartFile}, h.writes, "one trigger, to the PID that was checked")
	assert.Equal(t, []bool{false}, h.conditionBeforeTrigger,
		"the record guards the Pod before the trigger, so the condition waits for the final result")
	condition := h.condition(t)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason, "the reason is the one the counts give")
	assert.Contains(t, condition.Message, "main: boom. Falling back to the container command.")
	assert.Equal(t, 1, statusApplyCount(h.controller), "the condition is written once")
	assert.Empty(t, h.released, "a cold start releases nothing")
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
	assert.Len(t, h.events(t, podcontract.RestoreReasonFailed), 1)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
	assert.True(t, h.stored("main").coldStart.requested)
}

func TestPassWritesNoTriggerWhenThePodWasReplaced(t *testing.T) {
	h := newHeldColdStartHarness(t)
	// The record is fenced to the UID of the Pod, so a Pod that replaced this one
	// rejects it.
	h.clientset(t).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, h.pod.Name, nil)
	})

	h.record(h.held("main", 77))

	assert.Empty(t, h.writes, "a lost fence writes no trigger")
	assert.Equal(t, []string{"main"}, h.released)
}

// patchOrder lists the writes to the Pod that matter for a cold start, in the
// order the agent made them.
func (h *heldColdStartHarness) patchOrder(t *testing.T) []string {
	t.Helper()
	var order []string
	for _, action := range h.clientset(t).Actions() {
		patch, ok := action.(clientgotesting.PatchAction)
		switch {
		case !ok:
		case patch.GetSubresource() == "status":
			order = append(order, "condition")
		case strings.Contains(string(patch.GetPatch()), coldstartstatus.Annotation):
			order = append(order, "record")
		}
	}
	return order
}

func TestPassRecordsTheHeldDestinationsBeforeTheConditionAndTheTriggers(t *testing.T) {
	h := newHeldColdStartHarness(t)
	refused := h.held("b", 78)
	refused.state = restoreResultIncompatible
	refused.coldStart.refused = true

	h.record(h.held("a", 77), refused)

	order := h.patchOrder(t)
	require.NotEmpty(t, order)
	assert.Equal(t, "record", order[0], "the record exists before the condition and the triggers")
	assert.Contains(t, order, "condition")
	status, err := h.controller.coldStartStatus.Load(h.pod)
	require.NoError(t, err)
	assert.Equal(t, types.ColdStartStatus{
		"a": {State: types.ColdStartHeld, ContainerID: "container-a", PodUID: h.pod.UID},
		"b": {State: types.ColdStartHeld, ContainerID: "container-b", Refused: true, PodUID: h.pod.UID},
	}, status)
}

func TestPassEndsTheHeldDestinationsWhenTheRecordCannotBeWritten(t *testing.T) {
	h := newHeldColdStartHarness(t)
	// Only the cold-start record fails. The Pod's restore record and its condition
	// are written as usual, so the condition tells why the cold start cannot start.
	h.clientset(t).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch, ok := action.(clientgotesting.PatchAction)
		if !ok || patch.GetSubresource() != "" || !strings.Contains(string(patch.GetPatch()), coldstartstatus.Annotation) {
			return false, nil, nil
		}
		return true, nil, errors.New("the API server is down")
	})

	h.record(h.held("main", 77))

	assert.Empty(t, h.writes, "no trigger without a record")
	assert.Equal(t, []string{"main"}, h.released)
	assert.Contains(t, h.condition(t).Message, "Fallback could not be prepared: record the cold start: the API server is down.")
}

func TestPassMarksAReleasedDestinationAsEnded(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.failPIDs[2] = errors.New("gone")

	h.record(h.held("a", 1), h.held("b", 2))

	status, err := h.controller.coldStartStatus.Load(h.pod)
	require.NoError(t, err)
	assert.Equal(t, types.ColdStartHeld, status["a"].State)
	assert.Equal(t, types.ColdStartEnded, status["b"].State, "b ended the old way, so it is not a cold start")
}

func TestPassKeepsADestinationHeldWhenItsCleanupFails(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.failPIDs[1] = errors.New("gone")
	h.controller.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		return errors.New("operation not permitted")
	}

	h.record(h.held("a", 1))

	status, err := h.controller.coldStartStatus.Load(h.pod)
	require.NoError(t, err)
	assert.Equal(t, types.ColdStartHeld, status["a"].State, "the proxy may still wait, so the record must not say ended")
	assert.Contains(t, h.condition(t).Message, "Fallback could not be prepared", "the user still sees that the fallback failed")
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
	assert.Len(t, h.events(t, podcontract.RestoreReasonFailed), 1, "one event for the verdict that was recorded last")
	assert.Zero(t, h.stored("main").coldStart.pid)
	assert.NotEmpty(t, h.stored("main").coldStart.failure)
}

func TestPassEndsNothingForARefusedDestinationWhenItsTriggerCannotBeWritten(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.failPIDs[77] = errors.New("no space left on device")
	refused := h.held("main", 77)
	refused.state = restoreResultIncompatible
	// A refused destination never started a restore, so it has no container to end.
	refused.coldStart.refused = true

	h.record(refused)

	assert.Empty(t, h.released, "the container keeps running, as it does for a refusal today")
	assert.Contains(t, h.condition(t).Message,
		"Fallback could not be prepared: write the cold-start request: no space left on device.")
	assert.Zero(t, h.stored("main").coldStart.pid)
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

func TestPassKeepsTheTriggersWhenItCannotWriteTheCondition(t *testing.T) {
	h := newHeldColdStartHarness(t)
	h.clientset(t).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		return true, nil, errors.New("apiserver down")
	})

	requeue := h.record(h.held("a", 1), h.held("b", 2))

	assert.True(t, requeue, "the pass tries again, because it could not write the condition")
	assert.Equal(t, []string{"1 " + podcontract.ColdStartFile, "2 " + podcontract.ColdStartFile}, h.writes)
	assert.Empty(t, h.released, "the commands may already run, so the agent ends nothing")
	_, held := h.controller.restoreCompletions.Load(h.pod.UID)
	assert.True(t, held, "the agent keeps the verdict in memory and writes it again")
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

// holdHarness runs one destination through the restore worker and records the
// control files written and the kills sent.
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
	h.controller.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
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

func TestARestoreThatFailsColdStartsOnlyWhenItCan(t *testing.T) {
	coldStart := string(podcontract.RestoreFailurePolicyColdStart)
	missing := untouched(errors.New("artifact is missing"))
	noProxy := errors.New("the container's PID 1 is \"sleep\"")

	tests := []struct {
		name        string
		policy      string
		annotations map[string]string
		failure     error
		proxyErr    error
		// wantColdStart is true when the agent asks for a cold start. Otherwise the
		// restore ends as before the feature.
		wantColdStart bool
		// wantNotPossible is a part of the event that says why the Pod could not
		// cold start. It is empty when the Pod gets no such event.
		wantNotPossible string
	}{
		{name: "the Pod asked", policy: coldStart, failure: missing, wantColdStart: true},
		{name: "the failure cannot be retried", policy: coldStart,
			annotations:   map[string]string{podcontract.RestoreRetryLimitAnnotation: "2"},
			failure:       &executor.RestoreFailure{Step: executor.StepReadManifest, Cause: errors.New("manifest is damaged"), NonRetryable: true},
			wantColdStart: true},
		{name: "no annotation", failure: missing},
		{name: "the policy is fail", policy: "fail", failure: missing},
		{name: "the policy is unknown", policy: "cold_start", failure: missing},
		{name: "the restore changed the container", policy: coldStart, failure: changedByCRIU,
			wantNotPossible: "the restore changed the container while restoring with CRIU"},
		{name: "the container has no restore proxy", policy: coldStart, failure: missing, proxyErr: noProxy,
			wantNotPossible: "the restore proxy is not available"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHoldHarness(t, tt.policy, tt.annotations)
			if tt.annotations != nil {
				// A retry limit needs a restore timeout.
				h.controller.config.Restore.TimeoutSeconds = 600
			}
			h.failWith(tt.failure)
			if tt.proxyErr != nil {
				replaceRestoreProxyCheck(t, func(int) error { return tt.proxyErr })
			}

			h.runRestore(t)

			if tt.wantColdStart {
				assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes, "the agent asks for a cold start and nothing else")
				assert.Empty(t, h.kills, "a cold start must not kill the container")
				assert.Contains(t, h.message(t), "Falling back to the container command.")
				assert.Len(t, h.events(t, coldStartRequestedReason), 1)
			} else {
				assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes)
				assert.Equal(t, []int{4242}, h.kills)
				assert.NotContains(t, h.message(t), "Falling back")
				assert.Empty(t, h.events(t, coldStartRequestedReason))
			}
			assert.Equal(t, podcontract.RestoreReasonFailed, h.condition(t).Reason)
			events := h.events(t, coldStartNotPossibleReason)
			if tt.wantNotPossible == "" {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, 1)
			assert.Contains(t, events[0].Message, tt.wantNotPossible)
		})
	}
}

func TestARefusedPodColdStartsOnlyWhenItCan(t *testing.T) {
	coldStart := string(podcontract.RestoreFailurePolicyColdStart)
	noProxy := errors.New("the container's PID 1 is \"sleep\"")

	tests := []struct {
		name   string
		policy string
		// atPreflight is true when the compatibility check refuses the Pod before
		// the restore starts. Otherwise the restore itself refuses it.
		atPreflight     bool
		proxyErr        error
		wantColdStart   bool
		wantNotPossible string
	}{
		{name: "the restore refused and the Pod asked", policy: coldStart, wantColdStart: true},
		{name: "the restore refused and the Pod did not ask"},
		{name: "the preflight refused and the Pod asked", policy: coldStart, atPreflight: true, wantColdStart: true},
		{name: "the preflight refused and the Pod did not ask", atPreflight: true},
		{name: "the preflight refused and no restore proxy runs", policy: coldStart, atPreflight: true, proxyErr: noProxy,
			wantNotPossible: "the restore proxy is not available"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var h *holdHarness
			if tt.atPreflight {
				h = newHoldHarness(t, tt.policy, nil, gpuCountMismatch)
			} else {
				h = newHoldHarness(t, tt.policy, nil)
				h.controller.restoreFn = refuseWith(gpuCountMismatch)
			}
			if tt.proxyErr != nil {
				replaceRestoreProxyCheck(t, func(int) error { return tt.proxyErr })
			}

			if tt.atPreflight {
				h.reconcile(t)
			} else {
				h.runRestore(t)
			}

			// A refused destination keeps its placeholder, so nothing kills it.
			assert.Empty(t, h.kills)
			condition := h.condition(t)
			assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason, "the reason stays the refusal")
			if tt.wantColdStart {
				assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes)
				assert.Contains(t, condition.Message, "Falling back to the container command.")
				assert.Len(t, h.events(t, coldStartRequestedReason), 1)
			} else {
				assert.Empty(t, h.writes, "a refused destination keeps its placeholder, and nothing is written")
				assert.NotContains(t, condition.Message, "Falling back")
				assert.Empty(t, h.events(t, coldStartRequestedReason))
			}
			events := h.events(t, coldStartNotPossibleReason)
			if tt.wantNotPossible == "" {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, 1)
			assert.Contains(t, events[0].Message, tt.wantNotPossible)
		})
	}
}

func TestAColdStartThatCannotBeWrittenEndsAsBefore(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.failWith(untouched(errors.New("artifact is missing")))
	h.controller.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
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

const restartedFallbackMessage = "Restore of container main failed: artifact is missing. Falling back to the container command."

// restartedAfterTheRecord is a Pod whose agent restarted after it wrote the
// result of the restore, and before it knew that the proxy ran the command. It has no
// cold start status until a test gives it one.
func restartedAfterTheRecord(t *testing.T) *holdHarness {
	t.Helper()
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.pod.Finalizers = []string{restorePodFinalizer}
	h.pod.Status.Conditions = append(h.pod.Status.Conditions, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  podcontract.RestoreReasonFailed,
		Message: restartedFallbackMessage,
	})
	return h
}

// heldEntry is the cold start of the destination "main", as the agent recorded it.
func (h *holdHarness) heldEntry() types.ColdStartEntry {
	return types.ColdStartEntry{State: types.ColdStartHeld, ContainerID: testContainerID, PodUID: h.pod.UID}
}

// recorded gives the Pod the cold start status that the old agent wrote.
func (h *holdHarness) recorded(t *testing.T, entry types.ColdStartEntry) {
	t.Helper()
	data, err := json.Marshal(types.ColdStartStatus{"main": entry})
	require.NoError(t, err)
	h.pod.Annotations[coldstartstatus.Annotation] = string(data)
}

// coldStartState is what the agent knows now about the cold start of "main".
func (h *holdHarness) coldStartState(t *testing.T) types.ColdStartState {
	t.Helper()
	status, err := h.controller.coldStartStatus.Load(h.pod)
	require.NoError(t, err)
	return status["main"].State
}

func TestARestartKeepsAColdStartThatWasRequested(t *testing.T) {
	h := restartedAfterTheRecord(t)
	h.recorded(t, h.heldEntry())
	h.controller.restoreSentinelExistsFn = func(_ int, name string) (bool, error) {
		return name == podcontract.ColdStartFile, nil
	}

	h.reconcile(t)

	assert.Empty(t, h.writes, "the proxy takes the trigger that is there; the agent writes nothing")
	assert.Empty(t, h.kills)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
	assert.Equal(t, types.ColdStartStarted, h.coldStartState(t))
}

func TestARestartLeavesACommandThatAlreadyRuns(t *testing.T) {
	h := restartedAfterTheRecord(t)
	h.recorded(t, h.heldEntry())
	replaceRestoreProxyCheck(t, func(int) error { return errors.New("the container's PID 1 is \"sleep\"") })

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills, "the agent must never kill a command that runs")
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
	assert.Equal(t, types.ColdStartStarted, h.coldStartState(t))
}

func TestARestartEndsAColdStartThatWasNeverRequested(t *testing.T) {
	h := restartedAfterTheRecord(t)
	h.recorded(t, h.heldEntry())

	h.reconcile(t)

	assert.Equal(t, []string{"4242 " + podcontract.RestoreFailedFile}, h.writes, "the agent ends the restore as it does without the feature")
	assert.Equal(t, []int{4242}, h.kills)
	assert.False(t, hasPodStatusApply(h.controller), "the condition keeps what the agent published; an event tells what happened since")
	events := h.events(t, coldStartNotPossibleReason)
	require.Len(t, events, 1)
	assert.Contains(t, events[0].Message, agentRestartedBeforeColdStart)
	assert.Equal(t, types.ColdStartEnded, h.coldStartState(t))
}

func TestARestartKeepsTheProxyOfARefusedDestinationRunning(t *testing.T) {
	h := restartedAfterTheRecord(t)
	entry := h.heldEntry()
	entry.Refused = true
	h.recorded(t, entry)

	h.reconcile(t)

	assert.Empty(t, h.writes, "a refused destination keeps its placeholder, as it does without the feature")
	assert.Empty(t, h.kills)
	assert.Len(t, h.events(t, coldStartNotPossibleReason), 1)
	assert.Equal(t, types.ColdStartEnded, h.coldStartState(t), "the cold start did not happen")
}

func TestARestartLeavesAContainerThatIsNotTheOneThatWasHeld(t *testing.T) {
	h := restartedAfterTheRecord(t)
	entry := h.heldEntry()
	entry.ContainerID = "old-container"
	h.recorded(t, entry)
	// Kubelet started the container again. The old one does not run.
	h.controller.runtime.(*fakeRuntime).exit("old-container")

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills, "the new container has a proxy of its own, and the record is not about it")
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
	assert.Equal(t, types.ColdStartStarted, h.coldStartState(t))
}

func TestARestartDoesNotLookAtAPodThatHeldNoColdStart(t *testing.T) {
	h := restartedAfterTheRecord(t)
	h.controller.restoreSentinelExistsFn = func(int, string) (bool, error) {
		t.Error("the agent looked at a container of a Pod that held no cold start")
		return false, nil
	}

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills)
	assert.Empty(t, h.events(t, coldStartNotPossibleReason))
}

func TestARestartKeepsCheckingWhenItCannotTellWhatHappened(t *testing.T) {
	tests := map[string]func(*holdHarness){
		"the trigger cannot be read": func(h *holdHarness) {
			h.controller.restoreSentinelExistsFn = func(int, string) (bool, error) { return false, errors.New("permission denied") }
		},
		"the runtime does not answer": func(h *holdHarness) {
			h.controller.runtime.(*fakeRuntime).runningErr = errors.New("runtime timeout")
		},
		"the container cannot be resolved": func(h *holdHarness) {
			h.controller.runtime.(*fakeRuntime).resolveContainerFn = func(context.Context, string) (int, *specs.Spec, error) {
				return 0, nil, errors.New("runtime timeout")
			}
		},
		"the container cannot be ended": func(h *holdHarness) {
			h.controller.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error { return errors.New("operation not permitted") }
		},
	}
	for name, setup := range tests {
		t.Run(name, func(t *testing.T) {
			h := restartedAfterTheRecord(t)
			h.recorded(t, h.heldEntry())
			setup(h)

			h.reconcile(t)

			assert.Empty(t, h.events(t, coldStartNotPossibleReason), "nothing is known yet")
			assert.Equal(t, types.ColdStartHeld, h.coldStartState(t), "the agent checks again")
		})
	}
}

func TestPodColdStartedReadsTheStatusOfThePod(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "pod-uid", Annotations: map[string]string{}}}
	set := func(value string) *corev1.Pod {
		copied := pod.DeepCopy()
		if value != "" {
			copied.Annotations[coldstartstatus.Annotation] = value
		}
		return copied
	}
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "no status"},
		{name: "held", value: `{"a":{"state":"held","containerID":"c","podUID":"pod-uid"}}`, want: true},
		{name: "started", value: `{"a":{"state":"started","containerID":"c","podUID":"pod-uid"}}`, want: true},
		{name: "every destination ended", value: `{"a":{"state":"ended","containerID":"c","podUID":"pod-uid"}}`},
		{name: "one destination did not end",
			value: `{"a":{"state":"ended","containerID":"c","podUID":"pod-uid"},"b":{"state":"started","containerID":"d","podUID":"pod-uid"}}`,
			want:  true},
		{name: "a status copied from another Pod", value: `{"a":{"state":"held","containerID":"c","podUID":"other-uid"}}`},
		{name: "a status that cannot be read", value: `not json`, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, podColdStarted(set(tt.value)))
		})
	}
}

// restartedBeforeTheResult is a Pod whose agent restarted after it recorded a
// cold start, and before it wrote the result of the restore. The Pod has no
// terminal condition. A restore into its container must never run.
func restartedBeforeTheResult(t *testing.T) *holdHarness {
	t.Helper()
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.pod.Finalizers = []string{restorePodFinalizer}
	h.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		t.Error("the agent restored into a container that cold starts")
		return executor.RestoreResult{}, errors.New("must not run")
	}
	return h
}

func TestARestartBeforeTheResultDoesNotRestoreAgainAndWritesTheVerdict(t *testing.T) {
	h := restartedBeforeTheResult(t)
	h.recorded(t, h.heldEntry())
	h.controller.restoreSentinelExistsFn = func(_ int, name string) (bool, error) {
		return name == podcontract.ColdStartFile, nil
	}

	h.reconcile(t)

	assert.Empty(t, h.writes)
	assert.Empty(t, h.kills)
	condition := h.condition(t)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Equal(t, "The agent restarted before it wrote the restore result. Falling back to the container command for main.",
		condition.Message)
	assert.Equal(t, types.ColdStartStarted, h.coldStartState(t))
}

func TestARestartBeforeTheResultDoesNotNameADestinationThatEnded(t *testing.T) {
	h := restartedBeforeTheResult(t)
	h.recorded(t, h.heldEntry())

	h.reconcile(t)

	assert.Equal(t, []int{4242}, h.kills, "no trigger was written, so the destination ends as it does without the feature")
	assert.Equal(t, "The agent restarted before it wrote the restore result.", h.condition(t).Message)
	assert.Equal(t, types.ColdStartEnded, h.coldStartState(t))
}

func TestARestartBeforeTheResultUsesTheReasonOfARefusal(t *testing.T) {
	h := restartedBeforeTheResult(t)
	entry := h.heldEntry()
	entry.Refused = true
	h.recorded(t, entry)
	h.controller.restoreSentinelExistsFn = func(_ int, name string) (bool, error) {
		return name == podcontract.ColdStartFile, nil
	}

	h.reconcile(t)

	assert.Equal(t, podcontract.RestoreReasonIncompatible, h.condition(t).Reason)
}

func TestARestartBeforeTheResultSaysWhenItCannotReadTheRecord(t *testing.T) {
	h := restartedBeforeTheResult(t)
	h.pod.Annotations[coldstartstatus.Annotation] = "not json"

	h.reconcile(t)

	assert.Contains(t, h.condition(t).Message, "cannot read the cold start record")
	assert.Empty(t, h.kills, "the agent does not touch a container that it cannot tell about")
}

// skipRequestHarness is a refused Pod that asks to skip the compatibility check.
// A restore that runs counts in restoreCalls, so a test sees whether the request
// reopened the Pod.
func skipRequestHarness(t *testing.T, reason string, skip bool, coldStart *types.ColdStartState) (*holdHarness, *int) {
	t.Helper()
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	h.pod.Finalizers = []string{restorePodFinalizer}
	if skip {
		h.pod.Annotations[podcontract.SkipCompatCheckAnnotation] = "true"
	}
	if coldStart != nil {
		entry := h.heldEntry()
		entry.State = *coldStart
		h.recorded(t, entry)
	}
	h.pod.Status.Conditions = []corev1.PodCondition{{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  reason,
		Message: "Refused restore; this node cannot run the checkpoint: memory-limit: source 2Gi, target 1Gi",
	}}
	restoreCalls := 0
	h.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, errors.New("test restore stopped")
	}
	h.seedPod(t)
	return h, &restoreCalls
}

func TestSkipRequestReopensOnlyAPodThatDidNotColdStart(t *testing.T) {
	state := func(s types.ColdStartState) *types.ColdStartState { return &s }
	cases := []struct {
		name      string
		reason    string
		skip      bool
		coldStart *types.ColdStartState
		want      int
	}{
		{name: "refused and asked to skip", reason: podcontract.RestoreReasonIncompatible, skip: true, want: 1},
		{name: "refused and did not ask", reason: podcontract.RestoreReasonIncompatible},
		{name: "refused and cold start held", reason: podcontract.RestoreReasonIncompatible, skip: true, coldStart: state(types.ColdStartHeld)},
		{name: "refused and cold start started", reason: podcontract.RestoreReasonIncompatible, skip: true, coldStart: state(types.ColdStartStarted)},
		{name: "refused and cold start ended", reason: podcontract.RestoreReasonIncompatible, skip: true, coldStart: state(types.ColdStartEnded), want: 1},
		{name: "failed and asked to skip", reason: podcontract.RestoreReasonFailed, skip: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, restoreCalls := skipRequestHarness(t, tc.reason, tc.skip, tc.coldStart)
			// The proxy has its trigger, so the check after a restart does not end the container.
			h.controller.restoreSentinelExistsFn = func(_ int, name string) (bool, error) {
				return name == podcontract.ColdStartFile, nil
			}

			coldStarted := tc.coldStart != nil && *tc.coldStart != types.ColdStartEnded
			h.reconcile(t)
			if coldStarted {
				// A resync reaches the queue item again.
				h.reconcile(t)
				assert.Empty(t, h.kills, "a cold-started Pod keeps its container")
			}
			assert.Equal(t, tc.want, *restoreCalls)
		})
	}
}

func TestSkipRequestOnAPodWhoseColdStatusCannotBeReadDoesNotRestore(t *testing.T) {
	h, restoreCalls := skipRequestHarness(t, podcontract.RestoreReasonIncompatible, true, nil)
	h.pod.Annotations[coldstartstatus.Annotation] = "not json"
	h.seedPod(t)

	h.reconcile(t)
	h.reconcile(t)

	assert.Zero(t, *restoreCalls, "the agent does not restore into a container that it cannot tell about")
	assert.Empty(t, h.kills, "the agent does not touch a container that it cannot tell about")
}

// coldStartedThenStarted is a Pod whose container "cold-started" runs its own
// command after a cold start, and whose destination now runs running. Kubelet
// started the destination again when running is another container. A Pod
// refused by mismatches cold started after the refusal.
func coldStartedThenStarted(t *testing.T, running string, mismatches ...compat.Mismatch) *holdHarness {
	t.Helper()
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil, mismatches...)
	h.pod.Finalizers = []string{restorePodFinalizer}
	h.pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=cold-started"
	entry := h.heldEntry()
	entry.State = types.ColdStartStarted
	entry.ContainerID = "cold-started"
	entry.Refused = len(mismatches) != 0
	h.recorded(t, entry)
	h.pod.Status.ContainerStatuses[0].ContainerID = "containerd://" + running
	if running != entry.ContainerID {
		h.pod.Status.ContainerStatuses[0].RestartCount = 1
	}
	reason := podcontract.RestoreReasonFailed
	if entry.Refused {
		reason = podcontract.RestoreReasonIncompatible
	}
	setPodCondition(&h.pod.Status, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  reason,
		Message: restartedFallbackMessage,
	})
	h.seedPod(t)
	return h
}

// reconcileLive runs the queue item again on the Pod as the API server has it.
func (h *holdHarness) reconcileLive(t *testing.T) {
	t.Helper()
	h.pod = livePod(t, h.controller, h.pod)
	h.reconcile(t)
}

// restoresInto makes each restore fail before it touches the container, and
// returns the containers the agent restored into.
func (h *holdHarness) restoresInto() *[]string {
	var containers []string
	h.controller.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, request executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		containers = append(containers, request.ContainerID)
		return executor.RestoreResult{}, untouched(errors.New("artifact is missing"))
	}
	return &containers
}

func TestAColdStartedPodRestoresAContainerThatStartsAgain(t *testing.T) {
	tests := map[string]struct {
		running   string
		wantAgain bool
	}{
		"the container started again":          {running: testContainerID, wantAgain: true},
		"the container still runs its command": {running: "cold-started"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := coldStartedThenStarted(t, tt.running)
			restoredInto := h.restoresInto()

			h.reconcile(t)
			h.reconcileLive(t)

			if !tt.wantAgain {
				assert.Empty(t, *restoredInto, "the agent must not restore into a container that runs its own command")
				assert.Empty(t, h.events(t, restoreRepeatedReason))
				assert.Empty(t, h.writes)
				assert.Empty(t, h.kills)
				return
			}
			assert.Len(t, h.events(t, restoreRepeatedReason), 1)
			assert.Equal(t, []string{testContainerID}, *restoredInto, "the new container gets a new restore")
			assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes, "the new restore failed, so the new container cold starts")
			assert.Empty(t, h.kills)
			assert.Len(t, h.events(t, coldStartRequestedReason), 1)
			live := livePod(t, h.controller, h.pod)
			assert.Equal(t, "main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
			status, err := coldstartstatus.Parse(live)
			require.NoError(t, err)
			assert.Equal(t, types.ColdStartStatus{"main": h.heldEntry()}, status, "the record holds the new container")
			condition := restoredPodCondition(live)
			assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
			assert.Contains(t, condition.Message, "Falling back to the container command.")
		})
	}
}

func TestARefusedColdStartedPodColdStartsAContainerThatStartsAgain(t *testing.T) {
	h := coldStartedThenStarted(t, testContainerID, gpuCountMismatch)
	restoredInto := h.restoresInto()

	h.reconcile(t)
	h.reconcileLive(t)

	assert.Len(t, h.events(t, restoreRepeatedReason), 1)
	assert.Empty(t, *restoredInto, "the node still refuses the restore")
	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes)
	assert.Empty(t, h.kills, "a refused destination keeps its placeholder")
	live := livePod(t, h.controller, h.pod)
	assert.Equal(t, "main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	status, err := coldstartstatus.Parse(live)
	require.NoError(t, err)
	entry := h.heldEntry()
	entry.Refused = true
	assert.Equal(t, types.ColdStartStatus{"main": entry}, status)
	condition := restoredPodCondition(live)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason)
	assert.Contains(t, condition.Message, "Falling back to the container command.")
}

func TestARefusedPodRecordsOnlyAContainerThatColdStarts(t *testing.T) {
	tests := map[string]struct {
		policy     string
		wantRecord string
	}{
		"the Pod asked for a cold start": {policy: string(podcontract.RestoreFailurePolicyColdStart), wantRecord: "main=" + testContainerID},
		"the Pod did not ask":            {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHoldHarness(t, tt.policy, nil, gpuCountMismatch)

			h.reconcile(t)

			live := livePod(t, h.controller, h.pod)
			recorded, found := live.Annotations[podcontract.RestoreContainerIDsAnnotation]
			require.True(t, found)
			assert.Equal(t, tt.wantRecord, recorded, "only a container that cold started is restored again when it starts again")
		})
	}
}

// twoColdStartedDestinations gives the Pod a second destination, "engine",
// whose container "engine-cold" still runs its own command after a cold start.
// Its first destination, "main", cold started in "main-cold" and runs
// testContainerID now. The plan restores both again.
func twoColdStartedDestinations(t *testing.T, h *holdHarness, refused bool) *restorePlan {
	t.Helper()
	h.pod.Finalizers = []string{restorePodFinalizer}
	h.pod.Spec.Containers = append(h.pod.Spec.Containers, corev1.Container{Name: "engine"})
	h.pod.Status.ContainerStatuses = append(h.pod.Status.ContainerStatuses, runningContainerStatus("engine", "engine-cold"))
	h.pod.Status.ContainerStatuses[0].RestartCount = 1
	h.pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "engine=engine-cold,main=main-cold"
	data, err := json.Marshal(types.ColdStartStatus{
		"engine": {State: types.ColdStartStarted, ContainerID: "engine-cold", Refused: refused, PodUID: h.pod.UID},
		"main":   {State: types.ColdStartStarted, ContainerID: "main-cold", Refused: refused, PodUID: h.pod.UID},
	})
	require.NoError(t, err)
	h.pod.Annotations[coldstartstatus.Annotation] = string(data)
	setRestoredCondition(h.pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
	h.seedPod(t)
	return &restorePlan{artifact: h.artifact, mappings: []podcontract.ContainerMapping{
		{Source: gatedRestoreContainer, Destination: "engine"},
		{Source: gatedRestoreContainer, Destination: "main"},
	}}
}

// assertSiblingLeftAlone checks that "engine" still runs its command after the
// pass, and that "main" cold starts again in its new container.
func (h *holdHarness) assertSiblingLeftAlone(t *testing.T, wantReason string, refused bool) {
	t.Helper()
	assert.Equal(t, []string{"4242 " + podcontract.ColdStartFile}, h.writes, "only main is asked to cold start")
	assert.Empty(t, h.kills)
	assert.Len(t, h.events(t, coldStartRequestedReason), 1)
	live := livePod(t, h.controller, h.pod)
	assert.Equal(t, "engine=engine-cold,main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	status, err := coldstartstatus.Parse(live)
	require.NoError(t, err)
	main := h.heldEntry()
	main.Refused = refused
	assert.Equal(t, types.ColdStartStatus{
		"engine": {State: types.ColdStartStarted, ContainerID: "engine-cold", Refused: refused, PodUID: h.pod.UID},
		"main":   main,
	}, status)
	condition := restoredPodCondition(live)
	assert.Equal(t, wantReason, condition.Reason)
	assert.Contains(t, condition.Message, "Falling back to the container command for engine, main.")
}

func TestARestoreAgainLeavesASiblingThatColdStarted(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	plan := twoColdStartedDestinations(t, h, false)
	restoredInto := h.restoresInto()

	h.controller.restorePodContainers(context.Background(), h.pod, plan, "inference/restore-worker")

	assert.Equal(t, []string{testContainerID}, *restoredInto, "engine runs its own command, so only main is restored again")
	h.assertSiblingLeftAlone(t, podcontract.RestoreReasonFailed, false)
	assert.Contains(t, restoredPodCondition(livePod(t, h.controller, h.pod)).Message, "engine: "+coldStartedEarlierReason)
}

func TestARefusedRestoreAgainLeavesASiblingThatColdStarted(t *testing.T) {
	h := newHoldHarness(t, string(podcontract.RestoreFailurePolicyColdStart), nil)
	plan := twoColdStartedDestinations(t, h, true)
	refusal := &preflightRefusalError{
		incompatible: compat.NewIncompatibleError(compat.GateInspect, []compat.Mismatch{gpuCountMismatch}),
		plan:         plan,
	}

	requeue, handled := h.controller.coldStartAfterRefusal(context.Background(), h.pod, refusal)

	assert.True(t, handled)
	assert.False(t, requeue)
	h.assertSiblingLeftAlone(t, podcontract.RestoreReasonIncompatible, true)
}

func TestColdStartKeepsPodOutUntilADestinationStartsAgain(t *testing.T) {
	tests := map[string]struct {
		change func(*corev1.Pod)
		// inMemory is the record this process keeps for the Pod, if any.
		inMemory map[string]string
		want     bool
	}{
		"the container runs its command": {
			change: func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].ContainerID = "containerd://cold-started" },
			want:   true,
		},
		"the container started again": {},
		"the restore of the new container is in progress": {
			change: func(pod *corev1.Pod) {
				setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			},
		},
		"the agent recorded the new container": {inMemory: map[string]string{"main": testContainerID}, want: true},
		"the restore recorded no container yet": {
			change: func(pod *corev1.Pod) { delete(pod.Annotations, podcontract.RestoreContainerIDsAnnotation) },
			want:   true,
		},
		"the cold start record cannot be read": {
			change: func(pod *corev1.Pod) { pod.Annotations[coldstartstatus.Annotation] = "not json" },
			want:   true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := coldStartedThenStarted(t, testContainerID)
			if tt.change != nil {
				tt.change(h.pod)
			}
			if tt.inMemory != nil {
				h.controller.keepRestoreRecord(h.pod, tt.inMemory)
			}

			assert.Equal(t, tt.want, h.controller.coldStartKeepsPodOut(h.pod))
		})
	}
}
