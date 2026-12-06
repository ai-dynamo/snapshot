// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func TestStartedAgain(t *testing.T) {
	const engine0, engine1 = 100, 200
	complete := []string{podcontract.RestoreCompleteFile}
	for name, tc := range map[string]struct {
		results   map[int][]string
		legacy    map[int][]string
		checkErrs map[int]error
		pids      map[string]int
		pod       func(*corev1.Pod)
		want      []string
	}{
		"every destination has a result": {
			results: map[int][]string{engine0: complete, engine1: complete},
		},
		"a destination without a result": {
			results: map[int][]string{engine1: complete},
			want:    []string{"engine-0"},
		},
		"every destination without a result": {
			want: []string{"engine-0", "engine-1"},
		},
		"a failed destination": {
			results: map[int][]string{engine0: {podcontract.RestoreFailedFile}, engine1: complete},
		},
		"a cold-started destination": {
			results: map[int][]string{engine0: {podcontract.ColdStartFile}, engine1: complete},
		},
		"a result an older agent left on the control volume": {
			results: map[int][]string{engine1: complete},
			legacy:  map[int][]string{engine0: complete},
		},
		"a destination that does not run": {
			results: map[int][]string{engine1: complete},
			pod: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
			},
		},
		"a destination whose process is gone": {
			results: map[int][]string{engine1: complete},
			pids:    map[string]int{"engine-1-id": engine1},
		},
		"a destination that cannot be checked": {
			results:   map[int][]string{engine1: complete},
			checkErrs: map[int]error{engine0: errors.New("not a regular file")},
		},
		"a deleting Pod": {
			pod: func(pod *corev1.Pod) { pod.DeletionTimestamp = &metav1.Time{} },
		},
		"a Pod that ended": {
			pod: func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed },
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := multiRestorePod()
			w := makeTestController(t, pod)
			if tc.pod != nil {
				tc.pod(pod)
			}
			pids := tc.pids
			if pids == nil {
				pids = map[string]int{"engine-0-id": engine0, "engine-1-id": engine1}
			}
			w.runtime = &fakeRuntime{containerPIDs: pids}
			f := installRestoreResultsFake(w, tc.results)
			if tc.legacy != nil {
				f.legacyResults = tc.legacy
			}
			for pid, err := range tc.checkErrs {
				f.checkErrs[pid] = err
			}

			var got []string
			for _, destination := range w.startedAgain(context.Background(), pod) {
				got = append(got, destination.name)
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSetRestoreInProgress(t *testing.T) {
	tests := []struct {
		name string
		// live changes the API server's copy of a Pod whose restore ended and
		// whose main container runs "second", a container with no result.
		live         func(*corev1.Pod)
		wantRepeated bool
		wantHandled  bool
	}{
		{
			name:         "a container started again",
			wantRepeated: true,
		},
		{
			name: "an earlier run set it back in progress",
			live: func(pod *corev1.Pod) {
				setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			},
		},
		{
			name: "the API server shows the restored container",
			live: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", "first")}
			},
			wantHandled: true,
		},
		{
			name: "the Pod is deleting",
			live: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &metav1.Time{}
				pod.Finalizers = []string{"test/keep"}
			},
			wantHandled: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cached := endedRestorePod("second")
			live := cached.DeepCopy()
			if test.live != nil {
				test.live(live)
			}
			w := makeTestController(t, live, restoreSnapshot())
			w.runtime = &fakeRuntime{containerPIDs: map[string]int{"first": 100, "second": 200}}
			installRestoreResultsFake(w, map[int][]string{100: {podcontract.RestoreCompleteFile}})
			w.markRestoreHandled(cached)

			require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

			assert.Equal(t, test.wantRepeated, hasPodStatusApply(w))
			assert.Equal(t, test.wantRepeated, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Equal(t, test.wantHandled, w.restoreHandled(cached))
		})
	}
}

func TestSetRestoreInProgressNamesTheContainersThatStartedAgain(t *testing.T) {
	cached := endedRestorePod("second")
	w := makeTestController(t, cached, restoreSnapshot())
	w.runtime = &fakeRuntime{resolveContainerPID: 200}

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonInProgress+`"`)
	assert.Contains(t, payload, "container(s) main started after the restore ended")
	event := eventForReason(w.clientset.(*fake.Clientset), restoreRepeatedReason)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeNormal, event.Type)
	assert.Contains(t, event.Message, "main")
}

func TestSetRestoreInProgressLogsEachContainerWithItsID(t *testing.T) {
	cached := endedRestorePod("second")
	w := makeTestController(t, cached, restoreSnapshot())
	w.runtime = &fakeRuntime{resolveContainerPID: 200}
	var lines []string
	w.log = funcr.New(func(_, args string) {
		if strings.Contains(args, `"msg"="Restoring again"`) {
			lines = append(lines, args)
		}
	}, funcr.Options{})

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	require.Len(t, lines, 1)
	assert.Contains(t, lines[0], `"container"="main"`)
	assert.Contains(t, lines[0], `"container_id"="second"`)
}

func TestSetRestoreInProgressKeepsTheMarkWhenTheWriteFails(t *testing.T) {
	cached := endedRestorePod("second")
	w := makeTestController(t, cached, restoreSnapshot())
	w.runtime = &fakeRuntime{resolveContainerPID: 200}
	w.markRestoreHandled(cached)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if action.(clientgotesting.PatchAction).GetSubresource() == "status" {
			return true, nil, errors.New("status update failed")
		}
		return false, nil, nil
	})

	require.Error(t, w.setRestoreInProgress(context.Background(), cached))

	assert.True(t, w.restoreHandled(cached))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
}

// After the restore is set back in progress, a destination with no result is
// restored, and a sibling with restore-complete keeps its process and gets its
// post-restore action again.
func TestRestoreAgainRestoresOnlyTheContainersWithoutAResult(t *testing.T) {
	pod := multiRestorePod()
	setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{containerPIDs: map[string]int{"engine-0-id": 100, "engine-1-id": 200}}
	f := installRestoreResultsFake(w, map[int][]string{200: {podcontract.RestoreCompleteFile}})
	var mu sync.Mutex
	var restored []string
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		mu.Lock()
		defer mu.Unlock()
		restored = append(restored, req.ContainerID)
		return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
	}
	action := &recordingPostRestore{}
	plan := &restorePlan{
		artifact: &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"},
		mappings: []podcontract.ContainerMapping{
			{Source: "main", Destination: "engine-0"},
			{Source: "main", Destination: "engine-1"},
		},
		postRestore:       action,
		postRestorePeriod: time.Second,
	}

	requeue := w.restorePodContainers(context.Background(), pod, plan, "inference/restore-worker")

	assert.False(t, requeue)
	assert.Equal(t, []string{"engine-0-id"}, restored)
	assert.ElementsMatch(t, []string{"engine-0", "engine-1"}, action.notified())
	assert.Equal(t, map[int][]string{100: {podcontract.RestoreCompleteFile}}, f.written)
	assert.Empty(t, f.killed)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"`+podcontract.RestoreReasonSucceeded+`"`)
}

func TestRestoreAgainWhenTheContainerStartsAgain(t *testing.T) {
	w, pod, restore := succeedingRestore(t)
	w.runtime = &fakeRuntime{containerPIDs: map[string]int{testContainerID: 100, "second": 200}}
	f := installRestoreResultsFake(w, nil)
	processQueuedRestorePod(t, w, pod)
	require.Equal(t, 1, restore.calls)

	processQueuedRestorePod(t, w, livePod(t, w, pod))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason), "the restored container has its result")

	live := startContainerAgain(t, w, pod, "second")
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 1, restore.calls, "setting the restore back in progress must not restore")
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, w.restoreHandled(live))

	live = livePod(t, w, pod)
	require.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(live).Reason)
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 2, restore.calls)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(livePod(t, w, pod)).Reason)
	assert.Equal(t, map[int][]string{100: {podcontract.RestoreCompleteFile}, 200: {podcontract.RestoreCompleteFile}}, f.written)
}

// The container is replaced while it is restored. The restore fails with no
// result to leave, and once it has ended, the new container is restored.
func TestRestoreAgainForAContainerCreatedDuringTheRestore(t *testing.T) {
	w, pod, restore := succeedingRestore(t)
	w.runtime = &fakeRuntime{containerPIDs: map[string]int{"second": 200}}
	f := installRestoreResultsFake(w, nil)
	restore.during = func() {
		startContainerAgain(t, w, pod, "second")
	}
	restore.err = errors.New("the container is gone")
	processQueuedRestorePod(t, w, pod)
	require.Equal(t, podcontract.RestoreReasonFailed, restoredPodCondition(livePod(t, w, pod)).Reason)
	assert.Empty(t, f.written, "the replaced container is gone, so nothing is written")

	restore.during, restore.err = nil, nil
	processQueuedRestorePod(t, w, livePod(t, w, pod))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	processQueuedRestorePod(t, w, livePod(t, w, pod))

	assert.Equal(t, 2, restore.calls)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(livePod(t, w, pod)).Reason)
	assert.Equal(t, map[int][]string{200: {podcontract.RestoreCompleteFile}}, f.written)
}

// A restore that preflight ends leaves restore-failed in the container, so
// the next run does not take the container for one that started again.
func TestEndedPreflightIsNotRestoredAgain(t *testing.T) {
	for name, newRestore := range map[string]func(t *testing.T) (*NodeController, *corev1.Pod){
		"refused": func(t *testing.T) (*NodeController, *corev1.Pod) {
			r := newGatedRestore(t, compat.Mismatch{Check: "memory-limit", Source: "32Gi", Target: "1Gi"})
			return r.controller, r.pod
		},
		"failed": func(t *testing.T) (*NodeController, *corev1.Pod) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			snapshot, content := readySnapshotObjects()
			content.Spec.PodSnapshotRef.UID = "stale"
			return makeTestController(t, pod, snapshot, content), pod
		},
	} {
		t.Run(name, func(t *testing.T) {
			w, pod := newRestore(t)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			f := installRestoreResultsFake(w, nil)

			processQueuedRestorePod(t, w, pod)
			require.Equal(t, map[int][]string{4242: {podcontract.RestoreFailedFile}}, f.written)
			processQueuedRestorePod(t, w, livePod(t, w, pod))

			assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Equal(t, map[int][]string{4242: {podcontract.RestoreFailedFile}}, f.written)
		})
	}
}

func TestEndedRestoreAfterAnAgentRestart(t *testing.T) {
	for name, tc := range map[string]struct {
		results      map[int][]string
		wantRepeated bool
	}{
		"the container started again": {wantRepeated: true},
		"the container was restored":  {results: map[int][]string{200: {podcontract.RestoreCompleteFile}}},
	} {
		t.Run(name, func(t *testing.T) {
			pod := endedRestorePod("second")
			w := makeTestController(t, pod, restoreSnapshot())
			w.runtime = &fakeRuntime{resolveContainerPID: 200}
			installRestoreResultsFake(w, tc.results)

			processQueuedRestorePod(t, w, pod)

			clientset := w.clientset.(*fake.Clientset)
			assert.Equal(t, tc.wantRepeated, sawEventReason(clientset, restoreRepeatedReason))
			assert.Equal(t, !tc.wantRepeated, sawEventReason(clientset, restoreAlreadyCompletedReason))
		})
	}
}

// countingRestore stands in for executor.Restore. It runs during when it is
// set, then fails with err, or returns the PID of the container it restores.
type countingRestore struct {
	calls  int
	during func()
	err    error
}

func (c *countingRestore) restore(ctx context.Context, rt snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
	c.calls++
	if c.during != nil {
		c.during()
	}
	if c.err != nil {
		return executor.RestoreResult{}, c.err
	}
	pid, _, err := rt.ResolveContainer(ctx, req.ContainerID)
	if err != nil {
		return executor.RestoreResult{}, err
	}
	return executor.RestoreResult{PlaceholderHostPID: pid, RestoredPID: 1}, nil
}

// succeedingRestore returns a controller that can restore its Pod's main
// container, since its snapshot is ready and its artifact is there, and the
// countingRestore it restores with.
func succeedingRestore(t *testing.T) (*NodeController, *corev1.Pod, *countingRestore) {
	t.Helper()
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	restore := &countingRestore{}
	w.restoreFn = restore.restore
	return w, pod, restore
}

// restoreSnapshot is the PodSnapshot that restorePod restores from. Without a
// container map, it names the destination.
func restoreSnapshot() *snapshotv1alpha1.PodSnapshot {
	snapshot, _ := readySnapshotObjects()
	return snapshot
}

// recordingPostRestore is a post-restore action that always succeeds, and
// records the containers it was run in.
type recordingPostRestore struct {
	mu         sync.Mutex
	containers []string
}

func (r *recordingPostRestore) Check(*corev1.Pod, string) error { return nil }

func (r *recordingPostRestore) Notify(_ context.Context, target lifecyclehooks.PostRestoreTarget) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.containers = append(r.containers, target.Container)
	return nil
}

func (r *recordingPostRestore) notified() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.containers...)
}

// endedRestorePod returns a Pod whose restore succeeded and whose main
// container runs as containerID.
func endedRestorePod(containerID string) *corev1.Pod {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", containerID)}
	setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
	return pod
}

func setRestoredCondition(pod *corev1.Pod, status corev1.ConditionStatus, reason string) {
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type:   corev1.PodConditionType(podcontract.RestoredCondition),
		Status: status,
		Reason: reason,
	})
}

func runningContainerStatus(name, containerID string) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:        name,
		ContainerID: "containerd://" + containerID,
		State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}
}

// startContainerAgain makes the API server show pod's main container
// running as containerID, as kubelet does when the container starts again.
func startContainerAgain(t *testing.T, w *NodeController, pod *corev1.Pod, containerID string) *corev1.Pod {
	t.Helper()
	live := livePod(t, w, pod)
	live.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", containerID)}
	live, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
	return live
}

func livePod(t *testing.T, w *NodeController, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return live
}
