// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func TestRestartedDestinations(t *testing.T) {
	tests := []struct {
		name        string
		inMemory    map[string]string
		annotations map[string]string
		running     map[string]string
		want        []string
		wantRecord  map[string]string
	}{
		{
			name:       "runs the recorded container",
			inMemory:   map[string]string{"engine-0": "first"},
			running:    map[string]string{"engine-0": "first"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "runs another container",
			inMemory:   map[string]string{"engine-0": "first"},
			running:    map[string]string{"engine-0": "second"},
			want:       []string{"engine-0"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "runs no container",
			inMemory:   map[string]string{"engine-0": "first"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "lists only the restarted destinations, sorted",
			inMemory:   map[string]string{"engine-0": "first", "engine-1": "first", "engine-2": "first"},
			running:    map[string]string{"engine-0": "second", "engine-1": "first", "engine-2": "second"},
			want:       []string{"engine-0", "engine-2"},
			wantRecord: map[string]string{"engine-0": "first", "engine-1": "first", "engine-2": "first"},
		},
		{
			name:        "memory wins over a cached annotation",
			inMemory:    map[string]string{"engine-0": "second"},
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "engine-0=first"},
			running:     map[string]string{"engine-0": "second"},
			wantRecord:  map[string]string{"engine-0": "second"},
		},
		{
			name:        "reads the annotation after an agent restart",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "engine-0=first"},
			running:     map[string]string{"engine-0": "second"},
			want:        []string{"engine-0"},
			wantRecord:  map[string]string{"engine-0": "first"},
		},
		{
			name:        "an early end records no destination",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: ""},
			running:     map[string]string{"engine-0": "second"},
			wantRecord:  map[string]string{},
		},
		{
			name:    "restored by an older agent",
			running: map[string]string{"engine-0": "second"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			for key, value := range test.annotations {
				pod.Annotations[key] = value
			}
			pod.Status.ContainerStatuses = nil
			for name, containerID := range test.running {
				pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, runningContainerStatus(name, containerID))
			}
			w := makeTestController(t, pod)
			if test.inMemory != nil {
				w.keepRestoreRecord(pod, test.inMemory)
			}

			assert.Equal(t, test.want, w.restartedDestinations(pod))
			record, kept := w.restoreRecord(pod)
			assert.Equal(t, test.wantRecord != nil, kept)
			assert.Equal(t, test.wantRecord, record)
		})
	}
}

func TestContainerRestarted(t *testing.T) {
	inProgress := func(pod *corev1.Pod) *corev1.Pod {
		setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
		return pod
	}
	tests := []struct {
		name        string
		pod         *corev1.Pod
		inMemory    map[string]string
		want        bool
		wantHandled bool
	}{
		{
			name:        "an ended restore whose container restarted",
			pod:         endedRestorePod("main=first", "second"),
			want:        true,
			wantHandled: true,
		},
		{
			name:        "a handled restore that the cache still shows in progress",
			pod:         inProgress(endedRestorePod("main=first", "second")),
			inMemory:    map[string]string{"main": "first"},
			want:        true,
			wantHandled: true,
		},
		{
			name:        "an ended restore whose container still runs",
			pod:         endedRestorePod("main=first", "first"),
			wantHandled: true,
		},
		{
			name: "a restore in progress with the previous record on the Pod",
			pod:  inProgress(endedRestorePod("main=first", "second")),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := makeTestController(t, test.pod)
			if test.inMemory != nil {
				w.keepRestoreRecord(test.pod, test.inMemory)
			}

			assert.Equal(t, test.want, w.containerRestarted(test.pod))
			assert.Equal(t, test.wantHandled, w.restoreHandled(test.pod))
		})
	}
}

func TestSetRestoreInProgress(t *testing.T) {
	tests := []struct {
		name string
		// live changes the API server's copy of a Pod whose restore ended in
		// container "first" and whose container "second" runs now.
		live          func(*corev1.Pod)
		wantRepeated  bool
		wantRecordSet bool
	}{
		{
			name:         "a destination restarted",
			wantRepeated: true,
		},
		{
			name: "an earlier run set it back in progress",
			live: func(pod *corev1.Pod) {
				setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			},
		},
		{
			name: "the cache showed a container the API server does not",
			live: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", "first")}
			},
			wantRecordSet: true,
		},
		{
			name: "the Pod is deleting",
			live: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &metav1.Time{}
				pod.Finalizers = []string{"test/keep"}
			},
			wantRecordSet: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cached := endedRestorePod("main=first", "second")
			live := cached.DeepCopy()
			if test.live != nil {
				test.live(live)
			}
			w := makeTestController(t, live)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			w.keepRestoreRecord(cached, map[string]string{"main": "first"})

			require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

			assert.Equal(t, test.wantRepeated, hasPodStatusApply(w))
			assert.Equal(t, test.wantRepeated, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Equal(t, test.wantRecordSet, w.restoreHandled(cached))
		})
	}
}

func TestSetRestoreInProgressNamesTheRestartedDestinations(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonInProgress+`"`)
	assert.Contains(t, payload, "container(s) main started after the restore ended")
	event := eventForReason(w.clientset.(*fake.Clientset), restoreRepeatedReason)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeNormal, event.Type)
	assert.Contains(t, event.Message, "main")
}

func TestSetRestoreInProgressLogsTheRecordedAndRunningContainers(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	var lines []string
	w.log = funcr.New(func(_, args string) {
		if strings.Contains(args, `"msg"="Restoring again"`) {
			lines = append(lines, args)
		}
	}, funcr.Options{})

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	require.Len(t, lines, 1)
	assert.Contains(t, lines[0], `"container"="main"`)
	assert.Contains(t, lines[0], `"recorded_container_id"="first"`)
	assert.Contains(t, lines[0], `"running_container_id"="second"`)
}

func TestSetRestoreInProgressKeepsTheRecordWhenTheWriteFails(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.keepRestoreRecord(cached, map[string]string{"main": "first"})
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

func TestSetRestoreInProgressIsFencedOnThePodItRead(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	cached.ResourceVersion = "10"
	w := makeTestController(t, cached)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.keepRestoreRecord(cached, map[string]string{"main": "first"})
	var sent corev1.Pod
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		if err := json.Unmarshal(patch.GetPatch(), &sent); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(patch.GetResource().GroupResource(), cached.Name, errors.New("Pod changed"))
	})

	require.Error(t, w.setRestoreInProgress(context.Background(), cached))

	assert.Equal(t, cached.UID, sent.UID)
	assert.Equal(t, "10", sent.ResourceVersion)
	assert.True(t, w.restoreHandled(cached))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
}

func TestContainerReplaced(t *testing.T) {
	tests := []struct {
		name   string
		cached func(*corev1.Pod) *corev1.Pod
		want   bool
	}{
		{
			name:   "runs the restored container",
			cached: func(pod *corev1.Pod) *corev1.Pod { return pod },
		},
		{
			name: "runs another container",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				return pod
			},
			want: true,
		},
		{
			name: "runs no container",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
				return pod
			},
		},
		{
			name: "another Pod has the name",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.UID = "other-uid"
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				return pod
			},
		},
		{
			name:   "gone from the cache",
			cached: func(*corev1.Pod) *corev1.Pod { return nil },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, nil)
			indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			if cached := test.cached(pod.DeepCopy()); cached != nil {
				require.NoError(t, indexer.Add(cached))
			}
			w.restorePodLister = corev1listers.NewPodLister(indexer)
			op := w.newRestoreOperation(pod, &restorePlan{artifact: &restoreArtifact{}}, "main", testContainerID, time.Now())

			assert.Equal(t, test.want, op.containerReplaced())
		})
	}
}

// containerFiles stands in for the filesystems of the destination containers,
// a temp dir per container ID that holds dirs. It runs the file actions'
// scripts with the local /bin/sh, with the path moved under the container's
// dir, and reports a non-zero exit the way cri-client does. The no-op that
// finds the shell always succeeds.
type containerFiles struct {
	t     *testing.T
	dirs  []string
	mu    sync.Mutex
	roots map[string]string
	// err fails each script, as a runtime that cannot exec does.
	err error
	// checked lists the container each script ran in.
	checked []string
}

func newContainerFiles(t *testing.T, dirs ...string) *containerFiles {
	return &containerFiles{t: t, dirs: dirs, roots: map[string]string{}}
}

func (f *containerFiles) root(containerID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.roots[containerID] == "" {
		f.roots[containerID] = f.t.TempDir()
		for _, dir := range f.dirs {
			require.NoError(f.t, os.MkdirAll(filepath.Join(f.roots[containerID], dir), 0o755))
		}
	}
	return f.roots[containerID]
}

// put creates a file at path in the container.
func (f *containerFiles) put(containerID, path string) {
	full := filepath.Join(f.root(containerID), path)
	require.NoError(f.t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(f.t, os.WriteFile(full, nil, 0o644))
}

func (f *containerFiles) ExecSync(ctx context.Context, containerID string, cmd []string, _ time.Duration) ([]byte, []byte, error) {
	if cmd[len(cmd)-1] == "exit 0" {
		return nil, nil, nil
	}
	root := f.root(containerID)
	f.mu.Lock()
	f.checked = append(f.checked, containerID)
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	args := append(append([]string{}, cmd[1:len(cmd)-1]...), filepath.Join(root, cmd[len(cmd)-1]))
	var stderr bytes.Buffer
	c := exec.CommandContext(ctx, cmd[0], args...)
	c.Stderr = &stderr
	err = c.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return nil, stderr.Bytes(), exitStatus(exit.ExitCode())
	}
	return nil, stderr.Bytes(), err
}

func TestNotRestoredAgain(t *testing.T) {
	files := newContainerFiles(t, "/released")
	files.put("second", "/released/ready")
	tests := []struct {
		name              string
		action            *snapshotv1alpha1.PostRestoreAction
		recorded, running string
		want, wantChecked bool
	}{
		{name: "a new container that has the file", action: filePostRestoreSpec("/released/ready"), recorded: "first", running: "containerd://second", want: true, wantChecked: true},
		{name: "a new container without the file", action: filePostRestoreSpec("/released/ready"), recorded: "first", running: "third", wantChecked: true},
		{name: "no postRestore action", recorded: "first", running: "second"},
		{name: "an HTTP action", action: httpPostRestoreSpec(), recorded: "first", running: "second"},
		{name: "the container the restore ran in", action: filePostRestoreSpec("/released/ready"), recorded: "second", running: "containerd://second"},
		{name: "a destination the restore did not reach", action: filePostRestoreSpec("/released/ready"), running: "second"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := makeTestController(t, restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}))
			w.hookExec = files
			files.checked = nil

			reason, skip, err := w.notRestoredAgain(context.Background(), test.action, test.recorded, test.running)

			require.NoError(t, err)
			assert.Equal(t, test.want, skip)
			assert.Equal(t, test.wantChecked, len(files.checked) > 0)
			if test.want {
				assert.Contains(t, reason, "already has the postRestore file /released/ready")
			}
		})
	}
}

func TestNotRestoredAgainReportsAFileItCannotCheck(t *testing.T) {
	w := makeTestController(t, restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}))
	files := newContainerFiles(t)
	files.err = errors.New("the runtime is unavailable")
	w.hookExec = files

	_, skip, err := w.notRestoredAgain(context.Background(), filePostRestoreSpec("/released/ready"), "first", "second")

	require.ErrorContains(t, err, "the runtime is unavailable")
	assert.Contains(t, err.Error(), "/released/ready")
	assert.False(t, skip)
}

// restartedWithFile returns a controller for a Pod whose restore succeeded in
// container "<name>-first" of each of containers, which now run
// "<name>-second". The snapshot's postRestore action creates /released/ready,
// which the new containers of withFile already have, as a file on a volume
// does after a successful restore. The returned slice lists the sentinels the
// agent writes.
func restartedWithFile(t *testing.T, containers, withFile []string) (*NodeController, *corev1.Pod, *[]string, *containerFiles) {
	t.Helper()
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	shaped := pod.Spec.Containers[0]
	pod.Spec.Containers = nil
	pod.Status.ContainerStatuses = nil
	files := newContainerFiles(t, "/released")
	record := map[string]string{}
	for _, name := range containers {
		container := *shaped.DeepCopy()
		container.Name = name
		pod.Spec.Containers = append(pod.Spec.Containers, container)
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, runningContainerStatus(name, name+"-second"))
		record[name] = name + "-first"
		if slices.Contains(withFile, name) {
			files.put(name+"-second", "/released/ready")
		}
	}
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = podcontract.FormatRestoreContainerIDs(record)
	setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
	snapshot, content := readySnapshotObjects()
	content.Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
		Name: "main", Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: filePostRestoreSpec("/released/ready")},
	}}
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.hookExec = files
	w.keepRestoreRecord(pod, record)
	var sentinels []string
	w.writeRestoreSentinelFn = func(_ int, name string, _ []byte) error {
		sentinels = append(sentinels, name)
		return nil
	}
	return w, pod, &sentinels, files
}

func TestSetRestoreInProgressEndsAContainerThatAlreadyHasThePostRestoreFile(t *testing.T) {
	w, pod, ended, _ := restartedWithFile(t, []string{"main"}, []string{"main"})

	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))

	assert.Equal(t, []string{podcontract.RestoreFailedFile}, *ended)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonFailed+`"`)
	assert.Contains(t, payload, "already has the postRestore file /released/ready")
	event := eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeWarning, event.Type)
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	record, kept := w.restoreRecord(pod)
	assert.True(t, kept, "the record keeps the restored container, so each later container is checked too")
	assert.Equal(t, map[string]string{"main": "main-first"}, record)
}

func TestSetRestoreInProgressLeavesAnEndedContainerAndAStatedConditionAlone(t *testing.T) {
	w, pod, ended, _ := restartedWithFile(t, []string{"main"}, []string{"main"})
	reason, _, err := w.notRestoredAgain(context.Background(), filePostRestoreSpec("/released/ready"), "main-first", "main-second")
	require.NoError(t, err)
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonFailed, Message: "Restore failed for all 1 destination container(s) from PodSnapshot snapshot-a: main: " + reason,
	})
	require.NoError(t, w.clientset.(*fake.Clientset).Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace))
	w.restoreSentinelExistsFn = func(_ int, name string) (bool, error) { return name == podcontract.RestoreFailedFile, nil }

	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))

	assert.Empty(t, *ended)
	assert.False(t, hasPodStatusApply(w))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
}

func TestSetRestoreInProgressRestoresAgainASiblingWithoutThePostRestoreFile(t *testing.T) {
	w, pod, ended, _ := restartedWithFile(t, []string{"engine-0", "engine-1"}, []string{"engine-0"})
	for _, name := range []string{"engine-0", "engine-1"} {
		w.finishedRestoreDestinations.Store(restoreContainerKey(pod.UID, name),
			restoreResult{destination: name, state: restoreResultSucceeded, containerID: name + "-first"})
	}

	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))

	assert.Equal(t, []string{podcontract.RestoreFailedFile}, *ended)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonInProgress+`"`)
	assert.Contains(t, payload, "container(s) engine-1 started after the restore ended")
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, w.restoreHandled(pod))
	for _, name := range []string{"engine-0", "engine-1"} {
		_, kept := w.finishedRestoreDestinations.Load(restoreContainerKey(pod.UID, name))
		assert.False(t, kept, "the next pass reports %s from its new container", name)
	}
}

// A write whose response is lost may still set the restore in progress, and
// the pass that follows must not report the ended restore's result.
func TestSetRestoreInProgressForgetsTheEndedResultBeforeItWrites(t *testing.T) {
	w, pod, _, _ := restartedWithFile(t, []string{"main"}, nil)
	key := restoreContainerKey(pod.UID, "main")
	w.finishedRestoreDestinations.Store(key, restoreResult{destination: "main", state: restoreResultSucceeded, containerID: "main-first"})
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("connection reset")
	})

	require.Error(t, w.setRestoreInProgress(context.Background(), pod))

	_, kept := w.finishedRestoreDestinations.Load(key)
	assert.False(t, kept)
}

func TestSetRestoreInProgressForgetsTheResultOfASiblingThatKeptItsContainer(t *testing.T) {
	w, pod, _, _ := restartedWithFile(t, []string{"engine-0", "engine-1"}, nil)
	pod.Status.ContainerStatuses[0] = runningContainerStatus("engine-0", "engine-0-first")
	require.NoError(t, w.clientset.(*fake.Clientset).Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace))
	key := restoreContainerKey(pod.UID, "engine-0")
	w.finishedRestoreDestinations.Store(key, restoreResult{destination: "engine-0", state: restoreResultSucceeded, containerID: "engine-0-first"})

	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))

	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), "container(s) engine-1 started after the restore ended")
	_, kept := w.finishedRestoreDestinations.Load(key)
	assert.False(t, kept, "the next pass repeats the postRestore action of engine-0")
}

func TestSetRestoreInProgressRestoresAgainAContainerWhoseFileCannotBeChecked(t *testing.T) {
	w, pod, ended, files := restartedWithFile(t, []string{"main"}, []string{"main"})
	files.err = errors.New("the runtime is unavailable")

	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))

	assert.Empty(t, *ended, "the restore pass checks the file again")
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"`+podcontract.RestoreReasonInProgress+`"`)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
}

func TestControllerEndsEachNewContainerThatHasThePostRestoreFileUntilTheWorkloadDeletesIt(t *testing.T) {
	w, pod, sentinels, files := restartedWithFile(t, []string{"main"}, []string{"main"})
	_, content := readySnapshotObjects()
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	restores := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restores++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}

	processQueuedRestorePod(t, w, pod)

	assert.Equal(t, []string{podcontract.RestoreFailedFile}, *sentinels)
	live := livePod(t, w, pod)
	condition := restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Contains(t, condition.Message, "already has the postRestore file /released/ready")

	files.put("main-third", "/released/ready")
	live = restartContainer(t, w, live, "main-third")
	processQueuedRestorePod(t, w, live)

	assert.Zero(t, restores)
	assert.Equal(t, []string{podcontract.RestoreFailedFile, podcontract.RestoreFailedFile}, *sentinels)
	assert.Equal(t, "main=main-first", livePod(t, w, pod).Annotations[podcontract.RestoreContainerIDsAnnotation])

	live = restartContainer(t, w, livePod(t, w, pod), "main-fourth")
	processQueuedRestorePod(t, w, live)
	processQueuedRestorePod(t, w, livePod(t, w, pod))

	assert.Equal(t, 1, restores)
	live = livePod(t, w, pod)
	condition = restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
	assert.Equal(t, "main=main-fourth", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
}

func TestARestorePassDoesNotRestoreAgainAContainerThatHasThePostRestoreFile(t *testing.T) {
	w, pod, ended, _ := restartedWithFile(t, []string{"main"}, []string{"main"})
	restores := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restores++
		return executor.RestoreResult{}, nil
	}
	plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}, postRestoreAction: filePostRestoreSpec("/released/ready")}

	result := w.restoreDestination(context.Background(), pod, plan, "main", "inference/restore-worker", true)

	assert.Zero(t, restores)
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, *ended)
	assert.Equal(t, restoreResultFailed, result.state)
	assert.Contains(t, result.reason, "already has the postRestore file /released/ready")
	assert.Equal(t, "main-first", result.containerID, "the record keeps the restored container")
}

func TestARestorePassEndsAContainerWhoseFileCannotBeChecked(t *testing.T) {
	w, pod, ended, files := restartedWithFile(t, []string{"main"}, []string{"main"})
	files.err = errors.New("the runtime is unavailable")
	restores := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restores++
		return executor.RestoreResult{}, nil
	}
	plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}, postRestoreAction: filePostRestoreSpec("/released/ready")}

	result := w.restoreDestination(context.Background(), pod, plan, "main", "inference/restore-worker", true)

	assert.Zero(t, restores)
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, *ended)
	assert.Equal(t, restoreResultFailed, result.state)
	assert.Contains(t, result.reason, "cannot check for its postRestore file /released/ready")
}

func TestEarlierRestoreResult(t *testing.T) {
	results := &containerResults{}
	results.seed(4242, podcontract.RestoreCompleteFile, "pid=1\n")
	ended := []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile}
	tests := []struct {
		name, recorded, running string
		results                 []string
		want                    bool
	}{
		{name: "a new container that has a result", recorded: "first", running: "containerd://second", results: ended, want: true},
		{name: "a result the check does not count", recorded: "first", running: "second", results: []string{podcontract.RestoreFailedFile}},
		{name: "the container the restore ran in", recorded: "second", running: "containerd://second", results: ended},
		{name: "a destination the restore did not reach", running: "second", results: ended},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := makeTestController(t, restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}))
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			w.restoreSentinelExistsFn = results.exists

			reason, skip, err := w.earlierRestoreResult(context.Background(), test.recorded, test.running, test.results...)

			require.NoError(t, err)
			assert.Equal(t, test.want, skip)
			if test.want {
				assert.Contains(t, reason, "already has an earlier restore result in "+podcontract.RestoreSentinelDirPath)
			}
		})
	}
}

// restartedWithResult is restartedWithFile without the postRestore file. The
// new containers of withResult already have restore-complete, as a volume at
// /tmp keeps it from the restored container. The new container of the i-th of
// containers resolves to host PID 100+i.
func restartedWithResult(t *testing.T, containers, withResult []string) (*NodeController, *corev1.Pod, *containerResults) {
	t.Helper()
	w, pod, _, _ := restartedWithFile(t, containers, nil)
	results := &containerResults{}
	pids := map[string]int{}
	for i, name := range containers {
		pids[name+"-second"] = 100 + i
		if slices.Contains(withResult, name) {
			results.seed(100+i, podcontract.RestoreCompleteFile, "pid=1\n")
		}
	}
	w.runtime = &fakeRuntime{resolveContainerPID: 4242, resolveContainerPIDs: pids}
	w.writeRestoreSentinelFn = results.write
	w.restoreSentinelExistsFn = results.exists
	return w, pod, results
}

func TestControllerDoesNotRestoreAgainAContainerThatHasAnEarlierRestoreResult(t *testing.T) {
	for name, withoutProxy := range map[string]bool{"with the restore proxy": false, "without the restore proxy": true} {
		t.Run(name, func(t *testing.T) {
			w, pod, results := restartedWithResult(t, []string{"main"}, []string{"main"})
			w.withoutProxy = withoutProxy
			restores := 0
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				restores++
				return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
			}

			processQueuedRestorePod(t, w, pod)
			processQueuedRestorePod(t, w, livePod(t, w, pod))

			assert.Zero(t, restores)
			assert.Equal(t, []string{"100/" + podcontract.RestoreFailedFile}, results.written)
			live := livePod(t, w, pod)
			condition := restoredPodCondition(live)
			require.NotNil(t, condition)
			assert.Equal(t, corev1.ConditionFalse, condition.Status)
			assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
			assert.Contains(t, condition.Message, "main: not restored again: its new container already has an earlier restore result in "+podcontract.RestoreSentinelDirPath)
			assert.Equal(t, "main=main-first", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
			assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Len(t, eventsForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed), 1)
		})
	}
}

func TestSetRestoreInProgressWaitsWhenItCannotCheckForAnEarlierResult(t *testing.T) {
	w, pod, results := restartedWithResult(t, []string{"main"}, nil)
	w.restoreSentinelExistsFn = func(int, string) (bool, error) { return false, errors.New("the container exited") }

	require.ErrorContains(t, w.setRestoreInProgress(context.Background(), pod), "the container exited")

	assert.Empty(t, results.written)
	assert.False(t, hasPodStatusApply(w))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
}

func TestSetRestoreInProgressWaitsUntilEachContainerNotRestoredAgainHasRestoreFailed(t *testing.T) {
	w, pod, _ := restartedWithResult(t, []string{"engine-0", "engine-1"}, []string{"engine-0"})
	w.writeRestoreSentinelFn = func(int, string, []byte) error { return errors.New("the container's filesystem is unavailable") }

	require.ErrorContains(t, w.setRestoreInProgress(context.Background(), pod), "the container's filesystem is unavailable")

	assert.False(t, hasPodStatusApply(w), "the restore pass of engine-1 would take the earlier restore-complete of engine-0 as its own")
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
}

func TestARestorePassDoesNotTakeTheEarlierResultOfASiblingNotRestoredAgain(t *testing.T) {
	w, pod, results := restartedWithResult(t, []string{"engine-0", "engine-1"}, []string{"engine-0"})
	restores := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restores++
		return executor.RestoreResult{}, nil
	}
	require.NoError(t, w.setRestoreInProgress(context.Background(), pod))
	live := livePod(t, w, pod)
	require.Contains(t, restoredPodCondition(live).Message, "container(s) engine-1 started after the restore ended")
	plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}

	result := w.restoreDestination(context.Background(), live, plan, "engine-0", "inference/restore-worker", true)

	assert.Zero(t, restores)
	assert.Equal(t, restoreResultFailed, result.state)
	assert.Contains(t, result.reason, "already has an earlier restore result in "+podcontract.RestoreSentinelDirPath)
	assert.Equal(t, "engine-0-first", result.containerID)
	assert.Equal(t, []string{"100/" + podcontract.RestoreFailedFile}, results.written)
}

// An agent restart after a restore again wrote restore-complete in the new
// container, and before it recorded that container, leaves a result that is
// the restore's own.
func TestARestoreAgainAnAgentRestartInterruptedRecoversItsResult(t *testing.T) {
	pod := endedRestorePod("main=first", "second")
	setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	results := &containerResults{}
	results.seed(4242, podcontract.RestoreCompleteFile, "pid=1\n")
	w.writeRestoreSentinelFn = results.write
	w.restoreSentinelExistsFn = results.exists
	restores := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restores++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}

	processQueuedRestorePod(t, w, pod)

	assert.Zero(t, restores, "CRIU must not run again")
	assert.Empty(t, results.written)
	live := livePod(t, w, pod)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(live).Reason)
	assert.Equal(t, "main=second", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
}

// A restore that allows retries counts its attempts against one deadline,
// which the ended restore used up. A restore again starts its attempts over,
// whether the agent holds the ended restore's attempts or, after an agent
// restart, only the Pod does. Attempts in the running container are its own.
func TestRestoreAgainStartsItsAttemptsOver(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for name, tc := range map[string]struct {
		left         types.ContainerRetryStatus
		onPodOnly    bool
		wantDeadline time.Time
	}{
		"the agent holds the ended restore's attempts": {
			left:         types.ContainerRetryStatus{Attempt: 2, RetryLimit: 2, Deadline: now.Add(-time.Hour), ContainerID: "first"},
			wantDeadline: now.Add(time.Minute),
		},
		"only the Pod holds them": {
			left:         types.ContainerRetryStatus{Attempt: 2, RetryLimit: 2, Deadline: now.Add(-time.Hour), ContainerID: "first"},
			onPodOnly:    true,
			wantDeadline: now.Add(time.Minute),
		},
		"an attempt of the restore again was interrupted": {
			left:         types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, Deadline: now.Add(30 * time.Second), ContainerID: "second"},
			onPodOnly:    true,
			wantDeadline: now.Add(30 * time.Second),
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := endedRestorePod("main=first", "second")
			pod.Annotations[podcontract.RestoreRetryLimitAnnotation] = "2"
			setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			tc.left.PodUID = pod.UID
			if tc.onPodOnly {
				leaveRetryStatus(t, pod, types.RestoreRetryStatus{"main": tc.left})
			}
			snapshot, content := readySnapshotObjects()
			w := makeTestController(t, pod, snapshot, content)
			if !tc.onPodOnly {
				putAttempts(w, pod.UID, "main", tc.left)
			}
			path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(path, 0o700))
			w.config.Restore.TimeoutSeconds = 60
			w.nowFn = func() time.Time { return now }
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			var seen *types.ContainerRetryStatus
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				seen = savedAttempts(w, pod.UID, "main")
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
			}

			processQueuedRestorePod(t, w, pod)

			require.NotNil(t, seen, "the restore again did not run")
			assert.Equal(t, 1, seen.Attempt)
			assert.Equal(t, "second", seen.ContainerID)
			assert.True(t, tc.wantDeadline.Equal(seen.Deadline), "the attempt's deadline is %s, want %s", seen.Deadline, tc.wantDeadline)
			live := livePod(t, w, pod)
			assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(live).Reason)
			assert.Equal(t, "main=second", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
		})
	}
}

// endedRestorePod returns a Pod whose restore succeeded with recorded as its
// RestoreContainerIDsAnnotation and whose main container runs running.
func endedRestorePod(recorded, running string) *corev1.Pod {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = recorded
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", running)}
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
