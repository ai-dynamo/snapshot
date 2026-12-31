// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/cuda"
	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// A retry loop runs attempts directly, so an attempt must report its failure
// rather than record it. Writing Failed is what makes a first attempt the last
// one; keeping that out of the attempt is what lets a caller recover. The
// absence of a client here is part of the assertion: an attempt that reached
// for status would have nothing to write with.
func TestAttemptCheckpointReportsFailureWithoutRecordingIt(t *testing.T) {
	want := errors.New("dump failed")
	w := &NodeController{
		config: &types.AgentConfig{},
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			return nil, want
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	if !errors.Is(err, want) {
		t.Errorf("attemptCheckpoint() = %v, want %v", err, want)
	}
}

func TestAttemptCheckpointPassesTheResolvedTarget(t *testing.T) {
	var got CheckpointParams
	w := &NodeController{
		config: &types.AgentConfig{},
		checkpointFn: func(_ context.Context, p CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			got = p
			return nil, nil
		},
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "store-a"},
		},
	}

	if _, err := w.attemptCheckpoint(context.Background(), content, &corev1.Pod{},
		"main", "cid", 42, true, "uid", "/artifacts/uid", 0, nil, nil); err != nil {
		t.Fatalf("attemptCheckpoint() = %v", err)
	}

	if got.ContainerName != "main" || got.ContainerID != "cid" || got.ContainerPID != 42 {
		t.Errorf("container not passed through: %+v", got)
	}
	if got.ContentUID != "uid" || got.HostPath != "/artifacts/uid" {
		t.Errorf("destination not passed through: %+v", got)
	}
	if got.StoreID != "store-a" {
		t.Errorf("store not passed through: %+v", got)
	}
	if !got.CuInterposeRequested {
		t.Error("cuInterposeRequested not passed through")
	}
	if got.StartedAt.IsZero() {
		t.Error("StartedAt not set")
	}
}

func TestAttemptCheckpointSendsTheOriginRecordOfABoundContent(t *testing.T) {
	var got CheckpointParams
	w := &NodeController{
		config: &types.AgentConfig{},
		storage: storeAccess{
			clusterIDFn: func(context.Context) (string, error) {
				return "cluster-1", nil
			}, resolveStorage: testStoreResolver(nil, nil),
		},
		checkpointFn: func(_ context.Context, p CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			got = p
			return nil, nil
		},
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(time.Date(2026, 12, 6, 9, 30, 0, 0, time.UTC))},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "team-a", Name: "snapshot-1"},
			Storage:        &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "store-a"},
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), content, &corev1.Pod{},
		"main", "cid", 42, false, "uid", "/artifacts/uid", 0, nil, nil)

	require.NoError(t, err)
	want, err := snapshotstore.BuildOrigin("cluster-1", content.CreationTimestamp.Time, "team-a", "snapshot-1")
	require.NoError(t, err)
	assert.Equal(t, want, got.Origin)
}

func TestAttemptCheckpointFailsWhenTheClusterIDCannotBeRead(t *testing.T) {
	called := false
	w := &NodeController{
		config: &types.AgentConfig{},
		storage: storeAccess{
			clusterIDFn: func(context.Context) (string, error) {
				return "", &snapshotstore.UnavailableError{Message: "the cluster ID cannot be read"}
			}, resolveStorage: testStoreResolver(nil, nil),
		},
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			called = true
			return nil, nil
		},
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "store-a"},
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), content, &corev1.Pod{},
		"main", "cid", 42, false, "uid", "/artifacts/uid", 0, nil, nil)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.False(t, called, "no data is written to a directory that cannot be marked")
}

func TestAttemptCheckpointSendsNoOriginForAContentWithNoStore(t *testing.T) {
	var got CheckpointParams
	w := &NodeController{
		config: &types.AgentConfig{},
		storage: storeAccess{
			clusterIDFn: func(context.Context) (string, error) {
				t.Fatal("the cluster ID is not needed without a store")
				return "", nil
			}, resolveStorage: testStoreResolver(nil, nil),
		},
		checkpointFn: func(_ context.Context, p CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			got = p
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 42, false, "uid", "/artifacts/uid", 0, nil, nil)

	require.NoError(t, err)
	assert.Empty(t, got.Origin)
}

func TestAttemptCheckpointPassesThePostRestoreFile(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lifecycle *snapshotv1alpha1.SnapshotLifecycle
		want      string
	}{
		{name: "no lifecycle"},
		{
			name: "file action",
			lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
				PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{File: &snapshotv1alpha1.ControlFileAction{Path: "/run/app/resume"}},
			}},
			want: "/run/app/resume",
		},
		{
			name: "HTTP action",
			lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
				PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{HTTPPost: &snapshotv1alpha1.HTTPPostAction{}},
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got CheckpointParams
			w := &NodeController{
				config: &types.AgentConfig{},
				checkpointFn: func(_ context.Context, p CheckpointParams) (*pagebroker.PublishedArtifact, error) {
					got = p
					return nil, nil
				},
			}
			content := &snapshotv1alpha1.PodSnapshotContent{Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				Containers: []snapshotv1alpha1.ContainerSnapshotConfig{
					{Name: "sidecar", Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
						PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{File: &snapshotv1alpha1.ControlFileAction{Path: "/other"}},
					}}},
					{Name: "main", Lifecycle: tc.lifecycle},
				},
			}}

			if _, err := w.attemptCheckpoint(context.Background(), content, &corev1.Pod{},
				"main", "cid", 42, false, "uid", "/artifacts/uid", 0, nil, nil); err != nil {
				t.Fatalf("attemptCheckpoint() = %v", err)
			}
			if got.PostRestoreFile != tc.want {
				t.Errorf("PostRestoreFile = %q, want %q", got.PostRestoreFile, tc.want)
			}
		})
	}
}

// A retry loop applies one budget around its attempts. An attempt that started
// a deadline of its own would reset that budget on every try, so retries could
// outlast it however many times they ran.
func TestAttemptCheckpointInheritsTheCallersBudget(t *testing.T) {
	var dumpDeadline time.Time
	var dumpHasDeadline bool
	w := &NodeController{
		// Far shorter than the caller's budget, so an attempt imposing its own
		// deadline is visible rather than masked by the earlier parent deadline.
		config: &types.AgentConfig{Checkpoint: types.CheckpointSpec{TimeoutSeconds: ptr.To(1)}},
		checkpointFn: func(ctx context.Context, _ CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			dumpDeadline, dumpHasDeadline = ctx.Deadline()
			return nil, nil
		},
	}
	budget, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	want, _ := budget.Deadline()

	if _, err := w.attemptCheckpoint(budget, &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/a", 0, nil, nil); err != nil {
		t.Fatalf("attemptCheckpoint() = %v", err)
	}

	if !dumpHasDeadline {
		t.Fatal("the dump ran without the caller's budget")
	}
	if !dumpDeadline.Equal(want) {
		t.Errorf("dump deadline = %v, want the caller's %v", dumpDeadline, want)
	}
}

func TestRunCheckpointRecordsEitherOutcome(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dumpErr   error
		wantReady bool
	}{
		{"a failed dump becomes terminal", errors.New("dump failed"), false},
		{"a completed dump becomes ready", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			w := makeNodeController(t, &fakeCheckpointer{err: tc.dumpErr}, content)

			err := w.runCheckpoint(context.Background(), content, makeSourcePod(),
				"main", "cid", 42, false, string(content.UID), t.TempDir())

			require.NoError(t, err, "a recorded outcome leaves the queue nothing to retry")
			got := getContent(t, w, content.Name)
			require.Equal(t, tc.wantReady, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
			require.Equal(t, !tc.wantReady, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
			if !tc.wantReady {
				assert.Equal(t, "CheckpointFailed",
					meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
			}
		})
	}
}

// The other half of the contract: an outcome that was not recorded must reach
// the queue as an error, or the failure is lost entirely.
func TestRunCheckpointReturnsAnUnrecordedFailure(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	funcs := interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("apiserver unavailable")
		},
	}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{err: errors.New("dump failed")}, funcs, content)

	err := w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", 42, false, string(content.UID), t.TempDir())

	require.ErrorContains(t, err, "apiserver unavailable")
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
}

// A budget that runs out during the dump comes back as the attempt's error. The
// attempt records nothing for it — this controller has no client, so an attempt
// reaching for status would have nothing to write with.
func TestAttemptCheckpointReportsAnExhaustedBudget(t *testing.T) {
	w := &NodeController{
		config: &types.AgentConfig{},
		checkpointFn: func(ctx context.Context, _ CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	budget, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := w.attemptCheckpoint(budget, &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/a", 0, nil, nil)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("attemptCheckpoint() = %v, want %v", err, context.DeadlineExceeded)
	}
}

// A fresh attempt suspends the workload again, so the loop only takes one when
// the failure could clear and the budget allows it.
func TestRunCheckpointRetriesUntilTheBudgetRuns(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	for _, tc := range []struct {
		name         string
		limit        int
		err          error
		failures     int
		wantAttempts int
		wantReason   string
	}{
		{name: "a transient failure succeeds on a fresh attempt", limit: 2, err: retryable, failures: 1, wantAttempts: 2},
		{name: "retries run out", limit: 1, err: retryable, failures: 9, wantAttempts: 2, wantReason: reasonRetriesExhausted},
		{name: "a settled failure is not retried", limit: 5, err: errors.New("criu exploded"), failures: 9, wantAttempts: 1, wantReason: reasonCheckpointFailed},
		{name: "no budget means one attempt", limit: 0, err: retryable, failures: 9, wantAttempts: 1, wantReason: reasonCheckpointFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			w := makeNodeController(t, &fakeCheckpointer{}, content)
			w.config.Checkpoint.DefaultRetryLimit = ptr.To(tc.limit)
			attempts := 0
			w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				attempts++
				if attempts <= tc.failures {
					return nil, tc.err
				}
				return nil, nil
			}

			// A retry only follows a source the recovery could put back, so the
			// live test process stands in for one.
			require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
				"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

			assert.Equal(t, tc.wantAttempts, attempts, "number of attempts")
			got := getContent(t, w, content.Name)
			if tc.wantReason == "" {
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got), "a capture that succeeded on retry must be Ready")
				return
			}
			require.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
			assert.Equal(t, tc.wantReason,
				meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
		})
	}
}

// Repeats of the dump come out of the same budget as fresh attempts, so a
// caller asking for two retries gets two however they were spent.
func TestRunCheckpointCountsDumpRepeatsAgainstTheBudget(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)
	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		// The attempt reports it already spent both retries repeating its dump.
		return nil, executor.SuspendedSourceFailure(
			pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting"),
			executor.SuspendedSource{DumpRetriesUsed: 2})
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", 42, false, string(content.UID), t.TempDir()))

	assert.Equal(t, 1, attempts, "a budget spent on dump repeats leaves nothing for a fresh attempt")
	assert.Equal(t, reasonRetriesExhausted,
		meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions,
			snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
}

// A source that could not be put back has nothing left to capture, so a retry
// against it is guaranteed to fail on "no running task found" — burning a
// retry and burying the cause that actually ended the checkpoint.
func TestRunCheckpointDoesNotRetryAnUnrecoverableSource(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	for _, tc := range []struct {
		name          string
		customStorage bool
		wantAttempts  int
	}{
		// CustomStorage sent the GPU memory to PageBroker, whose execution is torn
		// down by the time the dump fails, so the workload cannot be revived.
		{name: "an unrevivable source ends the checkpoint", customStorage: true, wantAttempts: 1},
		{name: "a revivable source is retried", wantAttempts: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			w := makeNodeController(t, &fakeCheckpointer{}, content)
			w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)
			attempts := 0
			w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				attempts++
				if attempts > 1 {
					return nil, nil
				}
				return nil, executor.SuspendedSourceFailure(retryable,
					executor.SuspendedSource{CustomStorageUsed: tc.customStorage})
			}

			// A revival only succeeds against a process that is really there and
			// really released, so the live test process stands in for the source.
			require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
				"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

			assert.Equal(t, tc.wantAttempts, attempts, "number of attempts")
			if tc.wantAttempts == 1 {
				assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), reasonSourcePodTerminated),
					"the owner must be told the source was ended")
			}
		})
	}
}

// A capture that failed before the suspend left the source running, and recovery
// ends a source it cannot revive — so reaching recovery at all would kill a
// workload this capture never took.
func TestRunCheckpointLeavesASourceItNeverSuspendedAlone(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(0)
	signalled := 0
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		signalled++
		return nil
	}
	// Refused before the workload was ever suspended, so the error carries no
	// suspended source.
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		return nil, pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.Zero(t, signalled, "a source that was never suspended must not be signalled")
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), reasonSourcePodTerminated))
	assert.Len(t, eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointFailed), 1,
		"the failure that ended the capture still reaches the source Pod's owner")
}

// The owner of a source with a liveness probe is warned once, before the dump
// stops the workload, however many attempts the checkpoint takes. The
// checkpoint is taken either way.
func TestRunCheckpointWarnsAboutALivenessProbe(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	for _, tc := range []struct {
		name  string
		probe *corev1.Probe
		want  int
	}{
		{name: "the target container has a liveness probe", probe: &corev1.Probe{PeriodSeconds: 10, FailureThreshold: 3}, want: 1},
		{name: "the target container has none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			pod := makeSourcePod()
			pod.Spec.Containers = []corev1.Container{{Name: "main", LivenessProbe: tc.probe}, {Name: "sidecar", LivenessProbe: tc.probe}}
			w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
			w.config.Checkpoint.DefaultRetryLimit = ptr.To(1)
			events := w.clientset.(*fake.Clientset)
			warnedBeforeDump, dumps := 0, 0
			w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				dumps++
				if dumps > 1 {
					return nil, nil
				}
				warnedBeforeDump = len(eventsForReason(events, reasonLivenessProbeDuringCheckpoint))
				return nil, executor.SuspendedSourceFailure(
					pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting"), executor.SuspendedSource{})
			}

			// A retry only follows a source the recovery could put back, so the
			// live test process stands in for one.
			require.NoError(t, w.runCheckpoint(context.Background(), content, pod,
				"main", "abc123", os.Getpid(), false, string(content.UID), t.TempDir()))

			require.Equal(t, 2, dumps)
			assert.Equal(t, tc.want, warnedBeforeDump)
			warnings := eventsForReason(events, reasonLivenessProbeDuringCheckpoint)
			require.Len(t, warnings, tc.want)
			if tc.want > 0 {
				assert.Equal(t, corev1.EventTypeWarning, warnings[0].Type)
				assert.Contains(t, warnings[0].Message, "about 20s")
			}
			assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(getContent(t, w, content.Name)))
		})
	}
}

// The shift overflows int64 far enough out, and a zero or negative delay would
// let fresh attempts run back to back with no backoff.
func TestAttemptRetryDelayStaysWithinTheBackoff(t *testing.T) {
	for _, attempt := range []int{1, 2, 5, 34, 65, 1000} {
		delay := attemptRetryDelay(attempt)
		assert.Positive(t, delay, "attempt %d", attempt)
		assert.LessOrEqual(t, delay, attemptRetryDelayCeiling, "attempt %d", attempt)
	}
}

// Repeats and fresh attempts come out of one budget, so each attempt may only
// repeat what is left of it. Handing every attempt the full limit again let a
// capture report "3 of 2 retries used" on a node.
func TestRunCheckpointSharesOneBudgetAcrossAttempts(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	var offered []int
	w.checkpointFn = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		offered = append(offered, params.DumpRetriesRemaining)
		// Each attempt spends one of the budget repeating its dump.
		return nil, executor.SuspendedSourceFailure(retryable,
			executor.SuspendedSource{DumpRetriesUsed: 1})
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	// Attempt one may repeat twice; it spends one, and the retry that follows
	// spends another, so attempt two is offered nothing.
	assert.Equal(t, []int{2, 0}, offered, "each attempt is offered only what is left")
	assert.Equal(t, reasonRetriesExhausted,
		meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions,
			snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
}

// A cuInterpose preparation that asked no process to begin a checkpoint left the
// source as Snapshot found it, so the capture fails and the source runs on. One that
// may have begun removed mappings that nothing restores, so the source is ended. The
// errors have the shape that the executor returns for each.
func TestRunCheckpointEndsACuInterposeSourceOnlyIfPreparationMayHaveBegun(t *testing.T) {
	prepare := func(cause error) error {
		return &executor.StepError{Step: executor.StepCheckpointGPU, Err: fmt.Errorf("prepare cuinterpose: %w", cause)}
	}
	for _, tc := range []struct {
		name      string
		err       error
		wantEnded bool
	}{
		{
			name: "preparation asked no process to begin a checkpoint",
			err:  prepare(fmt.Errorf("cuinterpose coordinator: exit status 3: %w", cuda.ErrSourceUnchanged)),
		},
		{
			name: "preparation may have begun",
			err: executor.SuspendedSourceFailure(prepare(errors.New("cuinterpose coordinator: exit status 1")),
				executor.SuspendedSource{GPUPIDs: []int{os.Getpid()}, CuInterposePrepared: true}),
			wantEnded: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			w := makeNodeController(t, &fakeCheckpointer{}, content)
			w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)
			signalled := 0
			w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
				signalled++
				return nil
			}
			attempts := 0
			w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				attempts++
				return nil, fmt.Errorf("checkpoint: %w", tc.err)
			}

			require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
				"main", "cid", os.Getpid(), true, string(content.UID), t.TempDir()))

			assert.Equal(t, 1, attempts)
			ended := sawEventReason(w.clientset.(*fake.Clientset), reasonSourcePodTerminated)
			assert.Equal(t, tc.wantEnded, ended, "whether the owner is told the source was ended")
			if tc.wantEnded {
				assert.Equal(t, 1, signalled)
			} else {
				assert.Zero(t, signalled, "a source that preparation left unchanged must not be signalled")
			}
			got := getContent(t, w, content.Name)
			require.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
			assert.Equal(t, reasonCheckpointFailed,
				meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
		})
	}
}

// The attempt that ends the capture fails like any other, and its cause is the
// one to act on. Reporting only the attempts a retry follows left that last one
// out of the events entirely.
func TestRunCheckpointReportsTheFailureThatEndedIt(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(1)

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		return nil, executor.SuspendedSourceFailure(retryable, executor.SuspendedSource{})
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.Len(t, eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointAttemptFailed), 1,
		"only the attempt a retry followed reports as an attempt")
	events := eventsForReason(w.clientset.(*fake.Clientset), reasonRetriesExhausted)
	require.Len(t, events, 1, "the attempt that ended the capture reports under the terminal reason")
	assert.Contains(t, events[0].Message, "after 1 of 1 retries")
	assert.Contains(t, events[0].Message, "broker restarting", "the cause to act on, not just the count")
}

// The deadline can pass while the agent waits to retry. That attempt never
// runs, so nothing spends or announces it. Time ran out, so that is what the
// capture reports.
func TestRunCheckpointDoesNotSpendARetryTheDeadlineCancels(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	// Outlasts the deadline below, so the deadline always lands inside the wait.
	attemptRetryInitialDelay = time.Minute

	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(3)
	w.config.Checkpoint.TimeoutSeconds = ptr.To(1)

	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		// Budget remains after the repeat, so a fresh attempt is waited for.
		return nil, executor.SuspendedSourceFailure(
			pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting"),
			executor.SuspendedSource{DumpRetriesUsed: 1})
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.Equal(t, 1, attempts, "the deadline passed before the waited-for attempt began")
	assert.Empty(t, eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointAttemptFailed),
		"no attempt followed the wait, so none was announced")

	events := eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointTimeout)
	require.Len(t, events, 1, "time ran out, so the checkpoint ends as a timeout")
	assert.Contains(t, events[0].Message, "deadline passed before retry 2 of 3 could start",
		"the retry it was waiting on, counting the repeat the dump already spent")
	assert.Contains(t, events[0].Message, "broker restarting", "the last cause, not just the timeout")
	assert.Empty(t, eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointFailed),
		"the last attempt's own reason would point at the wrong cause")
}

// The work order can end while the loop waits for the next attempt. The attempt
// that followed would dump and stop a source for a request that is gone.
func TestRunCheckpointDoesNotStartAnAttemptForAWorkOrderThatEndedDuringTheWait(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(3)
	waited := false
	waitForRetryOriginal := waitForRetry
	t.Cleanup(func() { waitForRetry = waitForRetryOriginal })
	// The work order is deleted while the loop waits for the next attempt, after the loop checked
	// it for the first time.
	waitForRetry = func(context.Context, time.Duration) {
		waited = true
		assert.NoError(t, w.contentIndexer.Delete(content))
	}
	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		return nil, pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.True(t, waited, "the loop waited for a retry")
	assert.Equal(t, 1, attempts, "no attempt dumps a source for a work order that is gone")
}

// A settled failure ended the checkpoint on its own terms. Reporting that the
// retries ran out would bury the thing an operator has to act on.
func TestTerminalReasonKeepsASettledReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure captureFailure
		want    string
	}{
		{"retries running out reads as exhaustion",
			captureFailure{reason: reasonStagingUnavailable, retryable: true}, reasonRetriesExhausted},
		{"a timeout keeps its own reason",
			captureFailure{reason: reasonCheckpointTimeout}, reasonCheckpointTimeout},
		{"an image too large keeps its own reason",
			captureFailure{reason: reasonImageTooLarge}, reasonImageTooLarge},
		{"a full store keeps its own reason",
			captureFailure{reason: reasonStoreExhausted}, reasonStoreExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, terminalReason(tc.failure, 2, 2))
		})
	}
}

// A repeated dump spends the same budget as a fresh attempt, so an owner sees
// it as it happens — including when the repeats use the budget up and no fresh
// attempt follows them.
func TestRunCheckpointReportsEveryRepeatAndAttempt(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(3)

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	attempts := 0
	w.checkpointFn = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		if attempts > 1 {
			return nil, nil
		}
		// The first attempt repeats its dump twice before giving up on them.
		require.NotNil(t, params.OnDumpRepeat, "the repeat must have somewhere to report")
		params.OnDumpRepeat(1, retryable)
		params.OnDumpRepeat(2, retryable)
		return nil, executor.SuspendedSourceFailure(retryable, executor.SuspendedSource{DumpRetriesUsed: 2})
	}

	// A fresh attempt only follows a source the recovery could put back, so the
	// live test process stands in for one.
	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	events := eventsForReason(w.clientset.(*fake.Clientset), reasonCheckpointAttemptFailed)
	require.Len(t, events, 3, "two repeats and the fresh attempt that followed them")
	assert.Contains(t, events[0].Message, "1 of 3 retries used")
	assert.Contains(t, events[1].Message, "2 of 3 retries used")
	assert.Contains(t, events[2].Message, "3 of 3 retries used")
}

// The request's limit rides on the work order, so the agent acts on what was
// asked for without reading the request — and an explicit 0 is a request for no
// retry, not the absence of one.
func TestRunCheckpointHonoursTheRequestedLimit(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")
	for _, tc := range []struct {
		name         string
		clusterLimit int
		requested    *int32
		wantAttempts int
	}{
		{name: "the request's limit wins over the cluster default", clusterLimit: 0, requested: ptr.To(int32(1)), wantAttempts: 2},
		{name: "an explicit zero refuses the cluster default", clusterLimit: 5, requested: ptr.To(int32(0)), wantAttempts: 1},
		{name: "a silent request takes the cluster default", clusterLimit: 1, wantAttempts: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			content.Spec.CheckpointRetryLimit = tc.requested
			w := makeNodeController(t, &fakeCheckpointer{}, content)
			w.config.Checkpoint.DefaultRetryLimit = ptr.To(tc.clusterLimit)
			attempts := 0
			w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				attempts++
				if attempts > 1 {
					return nil, nil
				}
				return nil, executor.SuspendedSourceFailure(retryable, executor.SuspendedSource{})
			}

			require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
				"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

			assert.Equal(t, tc.wantAttempts, attempts, "number of attempts")
		})
	}
}

// The dump kills the source, so a commit that failed after it has nothing left
// to capture; another attempt would bury the cause under "no running task".
func TestRunCheckpointDoesNotRetryAfterTheCommitFailed(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)
	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		return nil, &executor.StepError{
			Step: executor.StepCommitCheckpoint,
			Err:  pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting"),
		}
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", 4242, false, string(content.UID), t.TempDir()))

	assert.Equal(t, 1, attempts, "a commit failure leaves no source for a second attempt")
}

// An attempt whose abort failed may still hold its transaction. Retrying would
// prepare the same destination against it, which SNEP-394 forbids: a re-stage
// must confirm release first.
func TestClassifyAttemptDoesNotRetryAFailedAbort(t *testing.T) {
	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")

	clean := settleAttempt(classifyCaptureFailure(retryable), retryable)
	require.True(t, clean.failure.retryable, "a retryable failure with a clean abort is retried")

	joined := errors.Join(retryable,
		executor.CleanupFailure(errors.New("abort: transaction not released")))
	withFailedAbort := settleAttempt(classifyCaptureFailure(joined), joined)
	assert.False(t, withFailedAbort.failure.retryable,
		"an unconfirmed release must not be re-staged over")
	assert.Equal(t, clean.failure.reason, withFailedAbort.failure.reason,
		"the cleanup failure must not become the reported cause")
}

// Recovery only hears about the attempt that suspended a workload. A source an
// earlier attempt revived would otherwise be left running, holding its GPUs,
// when a later attempt failed before suspending anything — the stuck Pod that
// terminating on the first failure avoids.
func TestRunCheckpointEndsASourceRevivedForARetryThatDidNotCome(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(1)
	retryable := pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting")

	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		if attempts == 1 {
			// Suspended the workload, so recovery revives it for the retry.
			return nil, executor.SuspendedSourceFailure(retryable, executor.SuspendedSource{})
		}
		// Refused before anything was suspended, with the budget now spent.
		return nil, retryable
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	require.Equal(t, 2, attempts)
	cs := w.clientset.(*fake.Clientset)
	assert.True(t, sawEventReason(cs, reasonSourcePodResumed), "the first failure revived the source")
	assert.True(t, sawEventReason(cs, reasonSourcePodTerminated),
		"the revived source must not be left running once no attempt is coming")
}

// The refinement that names a storage shortage must not undo the veto a failed
// abort put on retrying. Both arrive on one joined error, and the refinement
// mints a fresh captureFailure, so the veto is easy to lose.
func TestRunCheckpointDoesNotRetryAFullStagingDumpWhoseAbortFailed(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	staging := t.TempDir()
	content := makeWorkOrder("content-a", "node-a", "a")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)
	w.config.PageBroker.StagingPath = staging
	w.staging.path = staging
	w.staging.capacity = func(string) (int64, error) { return 8 << 30, nil }
	w.staging.minimumSize = func(string, []int) (int64, error) { return 1 << 30, nil }

	attempts := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		attempts++
		// Staging filled mid-dump, and the abort that followed also failed.
		full := &executor.DumpSpaceError{Dir: staging,
			Err: errors.Join(errors.New("CRIU dump failed"), unix.ENOSPC)}
		return nil, executor.SuspendedSourceFailure(
			errors.Join(full, executor.CleanupFailure(errors.New("abort: transaction not released"))),
			executor.SuspendedSource{})
	}

	require.NoError(t, w.runCheckpoint(context.Background(), content, makeSourcePod(),
		"main", "cid", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.Equal(t, 1, attempts,
		"an unconfirmed release must not be re-staged over, however the volume filled")
}

// The refinement names the shortage and settleAttempt decides the retry, in
// that order. A refined StagingUnavailable is retryable on its own, but a
// failed abort still blocks the re-stage SNEP-394 forbids.
func TestSettleAttemptOutranksARefinedFailure(t *testing.T) {
	cause := errors.Join(errors.New("CRIU dump failed"), unix.ENOSPC)
	refined := captureFailure{reason: reasonStagingUnavailable, retryable: true}

	clean := settleAttempt(refined, cause)
	assert.True(t, clean.failure.retryable, "contention on its own is worth retrying")
	assert.Equal(t, reasonStagingUnavailable, clean.failure.reason)

	joined := errors.Join(cause, executor.CleanupFailure(errors.New("abort: not released")))
	settled := settleAttempt(refined, joined)
	assert.False(t, settled.failure.retryable, "a failed abort outranks the refinement")
	assert.Equal(t, reasonStagingUnavailable, settled.failure.reason,
		"the shortage is still named for the operator")
}

func TestCheckpointRequestCarriesStoreAndStagingCheck(t *testing.T) {
	t.Log("Build a request with the resolved store, origin record, and staging check")
	backend := &pagebroker.StorageBackend{}
	capacityErr := errors.New("staging cannot hold the image")
	pod := makeSourcePod()
	pod.Spec.HostNetwork = true
	req := checkpointRequest("node-a", nil, CheckpointParams{
		Pod: pod, ContainerName: "main", StoreID: testStoreID,
		Storage: backend, Origin: []byte("origin"),
		CheckStagingCapacity: func() error { return capacityErr },
	})

	assert.Equal(t, string(pod.UID), req.PodUID)
	assert.True(t, req.HostNetwork)
	assert.Equal(t, testStoreID, req.StoreID)
	assert.Same(t, backend, req.Storage)
	assert.Equal(t, []byte("origin"), req.Origin)
	require.NotNil(t, req.CheckStagingCapacity)
	assert.ErrorIs(t, req.CheckStagingCapacity(), capacityErr)
}
