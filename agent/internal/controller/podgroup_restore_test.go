// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

const (
	restoreGroupUID = types.UID("restore-group-uid")
	capturedGroup   = types.UID("captured-group-uid")
)

// restoreGroup is a PodGroupRestore of a two-member PodGroupSnapshot, leader
// and worker, into two claimed targets on node-a, pinned unless unpinned.
type restoreGroup struct {
	captured *snapshotv1alpha1.PodGroupSnapshotContent
	restore  *snapshotv1alpha1.PodGroupRestore
	contents []*snapshotv1alpha1.PodSnapshotContent
	pods     []*corev1.Pod
}

func newRestoreGroup(t *testing.T) *restoreGroup {
	t.Helper()
	now := metav1.Now()
	rg := &restoreGroup{
		captured: &snapshotv1alpha1.PodGroupSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "captured-pair", UID: capturedGroup}},
		restore: &snapshotv1alpha1.PodGroupRestore{
			ObjectMeta: metav1.ObjectMeta{Name: "pair-again", Namespace: "inference", UID: restoreGroupUID, CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))},
			Spec: snapshotv1alpha1.PodGroupRestoreSpec{
				SnapshotRef:     snapshotv1alpha1.ObjectIdentity{Name: "pair", UID: "request-uid"},
				DeadlineSeconds: 600,
			},
		},
	}
	rg.restore.Status.FormedTime = &now
	rg.restore.Status.GroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: rg.captured.Name, UID: rg.captured.UID}
	for rank, id := range captureMemberIDs {
		contentName := "content-" + id
		content := &snapshotv1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: contentName, UID: types.UID(contentName + "-uid")},
			Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "pair-" + id, UID: types.UID("pair-" + id + "-uid")},
				Source: snapshotv1alpha1.PodSnapshotContentSource{
					PodRef: snapshotv1alpha1.PodReference{Name: fmt.Sprintf("worker-%d", rank), Containers: []string{"main"}}, NodeName: "source-node"},
				Storage: &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "store"},
			},
			Status: snapshotv1alpha1.PodSnapshotContentStatus{
				Conditions: []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Captured"}},
				Storage: &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{
					{ContainerName: "main", ArtifactHandle: "handle-" + id}}},
			},
		}
		rg.contents = append(rg.contents, content)
		rg.captured.Spec.Members = append(rg.captured.Spec.Members, snapshotv1alpha1.PodGroupSnapshotContentMember{ID: id})
		rg.captured.Status.Members = append(rg.captured.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
			ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
		})

		pod := groupTarget(t, fmt.Sprintf("target-%d", rank), fmt.Sprintf("10.1.0.%d", rank+1))
		pod.Labels["member"] = id
		rg.pods = append(rg.pods, pod)
		mapping := []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "engine"}}
		rg.restore.Status.Pods = append(rg.restore.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
			Name: pod.Name, UID: pod.UID, MemberID: id, Claimed: true, ContainerMappings: mapping,
		})
		rg.restore.Status.Members = append(rg.restore.Status.Members, snapshotv1alpha1.PodGroupRestoreMemberStatus{
			ID: id, Pod: snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID}, NodeName: testNodeName,
			ContainerMappings: mapping,
			Containers:        []snapshotv1alpha1.PodGroupRestoreContainerStatus{{Name: "engine", ContainerID: pod.Status.ContainerStatuses[0].ContainerID}},
			TargetPodIP:       pod.Status.PodIP, Phase: snapshotv1alpha1.RestorePhaseAdmitted,
		})
	}
	return rg
}

// groupTarget is a group target claimed by the restore, running on node-a.
func groupTarget(t *testing.T, name, ip string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "inference", UID: types.UID(name + "-uid")},
		Spec:       corev1.PodSpec{NodeName: testNodeName, Containers: []corev1.Container{{Name: "engine", Image: "workload:1"}}},
	}
	pod.Labels = map[string]string{"replica": "1", "member": name}
	built, err := podcontract.BuildGroupTarget(pod, podcontract.GroupTargetRequest{
		SnapshotName: "pair", GroupLabelKeys: []string{"replica"}, MemberLabelKey: "member",
		SourceContainer: "main", DestinationContainer: "engine",
	}, podcontract.Options{})
	require.NoError(t, err)
	claimed, err := podcontract.ClaimGroupTarget(built, restoreGroupUID, podcontract.ContainerMapping{Source: "main", Destination: "engine"})
	require.NoError(t, err)
	claimed.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		PodIP: ip,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: "engine", ContainerID: "containerd://" + name + "-engine",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}},
	}
	return claimed
}

func (rg *restoreGroup) unpin() {
	for i := range rg.restore.Status.Members {
		rg.restore.Status.Members[i].Containers = nil
		rg.restore.Status.Members[i].TargetPodIP = ""
		rg.restore.Status.Members[i].NodeName = ""
	}
}

func (rg *restoreGroup) unform() {
	rg.restore.Status.FormedTime, rg.restore.Status.GroupContentRef = nil, nil
	rg.restore.Status.Members = nil
}

// groupRestoreController is a controller with pod groups on, whose targets
// join srv, and whose restores restoreFn runs.
func groupRestoreController(t *testing.T, srv *coordinatortest.Coordinator, rg *restoreGroup,
	restoreFn func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error),
) (*NodeController, *containerStops, *sentinels) {
	t.Helper()
	objects := []runtime.Object{rg.captured}
	for _, content := range rg.contents {
		objects = append(objects, content)
	}
	w := makeTestController(t, nil, objects...)
	pods := make([]runtime.Object, len(rg.pods))
	for i := range rg.pods {
		pods[i] = rg.pods[i]
	}
	w.clientset = fake.NewClientset(pods...)
	w.log = testr.New(t)
	rt := &fakeRuntime{resolveContainerPID: 7, resolveContainerPIDs: map[string]int{"target-0-engine": 7, "target-1-engine": 8}}
	podUIDs := make(map[string]string, len(rg.pods))
	for _, pod := range rg.pods {
		if status := containerStatus(pod, "engine"); status != nil {
			podUIDs[snapshotruntime.StripCRIScheme(status.ContainerID)] = string(pod.UID)
		}
	}
	rt.podUIDFn = func(_ context.Context, id string) (string, error) {
		if rt.podUID != "" {
			return rt.podUID, nil
		}
		if uid := podUIDs[id]; uid != "" {
			return uid, nil
		}
		return "", status.Error(codes.NotFound, "the runtime has no recorded container")
	}
	w.runtime = rt
	w.restoreFn = restoreFn
	k := &containerStops{}
	w.runtime.(*fakeRuntime).terminateContainerFn = k.stop
	s := &sentinels{}
	w.readPodControlSentinelFn = s.readHost
	w.writePodControlSentinelFn = func(_ context.Context, uid, destination, name string, data []byte) error {
		return s.writeHost(uid, destination, name, data)
	}
	restores := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{uidIndex: func(obj any) ([]string, error) {
		accessor, err := meta.Accessor(obj)
		if err != nil {
			return nil, nil
		}
		return []string{string(accessor.GetUID())}, nil
	}})
	require.NoError(t, restores.Add(mustUnstructured(t, rg.restore)))
	w.podGroups = &podGroups{
		configFn: func(ctx context.Context, attempt, member string, sessionNode group.SessionNode) (coordinator.Config, error) {
			node, err := sessionNode(ctx)
			if err != nil {
				return coordinator.Config{}, err
			}
			if node != testNodeName {
				return coordinator.Config{}, fmt.Errorf("the session's node is %q", node)
			}
			if srv == nil {
				return coordinator.Config{}, errors.New("no coordinator in this test")
			}
			return srv.Config(types.UID(attempt), member), nil
		},
		joinFn:   group.Join,
		restores: restores,
	}
	return w, k, s
}

// sentinels records the control files a test's controller writes, and
// answers whether restore-complete exists.
type sentinels struct {
	mu              sync.Mutex
	written         map[string]string
	complete        bool
	releasedAttempt types.UID
	hostFiles       map[hostControlFile][]byte
}

type hostControlFile struct {
	podUID, destination, name string
}

func (s *sentinels) releaseOnHost(podUID, destination string) {
	s.hostFiles = map[hostControlFile][]byte{
		{podUID, destination, podcontract.RestoreCompleteFile}: podcontract.FormatRestoreComplete(
			podcontract.RestoreComplete{PID: 8, Attempt: restoreGroupUID}),
	}
}

func (s *sentinels) readHost(podUID, destination, name string) ([]byte, error) {
	if data := s.hostFiles[hostControlFile{podUID, destination, name}]; data != nil {
		return data, nil
	}
	if !s.complete || name != podcontract.RestoreCompleteFile {
		if marker := s.get(podUID + "/" + destination + "/" + name); marker != "" {
			return []byte(marker), nil
		}
		return nil, nil
	}
	attempt := s.releasedAttempt
	if attempt == "" {
		attempt = restoreGroupUID
	}
	return podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 8, Attempt: attempt}), nil
}

func (s *sentinels) writeHost(podUID, destination, name string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.written == nil {
		s.written = map[string]string{}
	}
	s.written[podUID+"/"+destination+"/"+name] += string(data)
	return nil
}

func (s *sentinels) get(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written[key]
}

// memberRestore stands in for the executor's part in a group restore, as
// executor.Restore plays it: admission with the capture's ID, the admitted
// barrier, the commit callback, then the first irreversible step and the
// release barrier. A member that fails ends the attempt.
type memberRestore struct {
	w           func() *NodeController
	refuse      map[string]bool
	panics      map[string]bool
	beforePanic func()
	mu          sync.Mutex
	timeline    []string
}

func (m *memberRestore) record(step string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timeline = append(m.timeline, step)
}

func (m *memberRestore) steps() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.timeline...)
}

func (m *memberRestore) fn(ctx context.Context, rt snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (_ executor.RestoreResult, retErr error) {
	g := req.Group
	if g == nil {
		return executor.RestoreResult{}, errors.New("a target's restore needs its group")
	}
	defer func() {
		if retErr != nil {
			_ = g.Fail(context.WithoutCancel(ctx))
		}
	}()
	if m.refuse[g.ID()] {
		return executor.RestoreResult{}, errors.New("the placeholder is not ready")
	}
	if err := g.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr(req.TargetPodIP), CaptureID: string(capturedGroup)}); err != nil {
		return executor.RestoreResult{}, err
	}
	if err := g.Barrier(ctx, group.Admitted); err != nil {
		return executor.RestoreResult{}, err
	}
	m.record(fmt.Sprintf("%s admitted: %s", g.ID(), m.report(req.PodName)))
	if err := req.RecordMemberStarted(ctx); err != nil {
		return executor.RestoreResult{}, err
	}
	m.record(fmt.Sprintf("%s committed: %s", g.ID(), m.report(req.PodName)))
	if m.panics[g.ID()] {
		if m.beforePanic != nil {
			m.beforePanic()
		}
		panic("restore panicked after the member started")
	}
	if err := g.Barrier(ctx, group.Release); err != nil {
		return executor.RestoreResult{}, fmt.Errorf("barrier: %w", err)
	}
	m.record(g.ID() + " released")
	pid, _, err := rt.ResolveContainer(ctx, req.ContainerID)
	if err != nil {
		return executor.RestoreResult{}, err
	}
	return executor.RestoreResult{RestoredPID: pid + 35}, nil
}

// report reads what the Pod reports, as the API server has it.
func (m *memberRestore) report(name string) string {
	pod, err := m.w().clientset.CoreV1().Pods("inference").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		return err.Error()
	}
	started := "not started"
	if restoreStarted(pod) {
		started = "started"
	}
	restored := "no report"
	if c := findRestoredCondition(pod); c != nil {
		restored = c.Reason
	}
	return started + ", " + restored
}

// restoreBoth serves both targets at once, as the restore queue's per-Pod
// goroutines do, and returns what each asked for.
func restoreBoth(t *testing.T, w *NodeController, rg *restoreGroup) []bool {
	t.Helper()
	requeued := make([]bool, len(rg.pods))
	ctx := within(t)
	var wg sync.WaitGroup
	for i, pod := range rg.pods {
		current := readTarget(t, w, pod)
		wg.Go(func() { requeued[i] = w.processGroupRestorePod(ctx, context.WithoutCancel(ctx), current) })
	}
	wg.Wait()
	return requeued
}

func serveTarget(t *testing.T, w *NodeController, pod *corev1.Pod) bool {
	t.Helper()
	return w.processGroupRestorePod(within(t), context.WithoutCancel(within(t)), readTarget(t, w, pod))
}

func readTarget(t *testing.T, w *NodeController, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	current, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return current
}

func podCondition(t *testing.T, w *NodeController, name string, conditionType string) *corev1.PodCondition {
	t.Helper()
	pod, err := w.clientset.CoreV1().Pods("inference").Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	for i := range pod.Status.Conditions {
		if string(pod.Status.Conditions[i].Type) == conditionType {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func TestGroupRestoreStopsAtACommitWriteWhenThePodIPChanges(t *testing.T) {
	for _, reason := range []string{"RestoreStarted", podcontract.RestoreReasonInProgress} {
		t.Run(reason, func(t *testing.T) {
			rg := newRestoreGroup(t)
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			var w *NodeController
			executor := &memberRestore{w: func() *NodeController { return w }}
			w, _, _ = groupRestoreController(t, srv, rg, executor.fn)
			clientset := w.clientset.(*fake.Clientset)
			pod := rg.pods[0]
			const changedIP = "10.1.0.99"
			var conflicted atomic.Bool
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				if patch.GetSubresource() != "status" || patch.GetName() != pod.Name ||
					!strings.Contains(string(patch.GetPatch()), reason) || !conflicted.CompareAndSwap(false, true) {
					return false, nil, nil
				}
				obj, err := clientset.Tracker().Get(action.GetResource(), pod.Namespace, pod.Name)
				if err != nil {
					return true, nil, err
				}
				changed := obj.(*corev1.Pod).DeepCopy()
				changed.Status.PodIP = changedIP
				if err := clientset.Tracker().Update(action.GetResource(), changed, pod.Namespace); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, pod.Name, errors.New("the Pod IP changed"))
			})

			restoreBoth(t, w, rg)
			waitForLeaving(t, w)

			assert.True(t, conflicted.Load())
			assert.NotContains(t, executor.steps(), "leader released")
			for _, step := range executor.steps() {
				assert.NotContains(t, step, "leader committed:")
			}
			failed := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, failed)
			assert.Equal(t, podcontract.RestoreReasonFailed, failed.Reason)
			assert.Contains(t, failed.Message, changedIP)
			group := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, group)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, group.Reason)
		})
	}
}

func TestGroupRestoreOfTwoMembersThroughTheirSession(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	executorFake := &memberRestore{w: func() *NodeController { return w }}
	w, k, s := groupRestoreController(t, srv, rg, executorFake.fn)

	assert.Equal(t, []bool{false, false}, restoreBoth(t, w, rg))
	waitForLeaving(t, w)

	assert.ElementsMatch(t, []string{
		"leader admitted: not started, no report", "leader committed: started, RestoreInProgress", "leader released",
		"worker admitted: not started, no report", "worker committed: started, RestoreInProgress", "worker released",
	}, executorFake.steps(), "RestoreStarted is written between the admitted barrier and the member's next step")
	for _, pod := range rg.pods {
		restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
		require.NotNil(t, restored)
		assert.Equal(t, corev1.ConditionTrue, restored.Status)
		assert.Equal(t, podcontract.RestoreReasonSucceeded, restored.Reason)
		assert.NotNil(t, podCondition(t, w, pod.Name, podcontract.RestoreStartedCondition), "the record is never removed")
		assert.Nil(t, podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition))
	}
	for i, pod := range rg.pods {
		assert.Equal(t, fmt.Sprintf("pid=%d\nattempt=restore-group-uid\n", 42+i),
			s.get(fmt.Sprintf("%s/engine/%s", pod.UID, podcontract.RestoreCompleteFile)), "restore-complete names the restored member and its attempt")
	}
	assert.Empty(t, k.list())
	events := eventsForReason(w.clientset.(*fake.Clientset), restoreRequestedReason)
	require.Len(t, events, 2)
	assert.ElementsMatch(t, []string{
		"Restore requested from PodSnapshot pair-leader for destination engine, as member leader of PodGroupRestore pair-again",
		"Restore requested from PodSnapshot pair-worker for destination engine, as member worker of PodGroupRestore pair-again",
	}, []string{events[0].Message, events[1].Message})
	assertFieldManagers(t, w, rg.pods)
}

// assertFieldManagers checks that RestoreStarted went out under its own field
// manager, and every other report under the restore's.
func assertFieldManagers(t *testing.T, w *NodeController, pods []*corev1.Pod) {
	t.Helper()
	starts := map[string]bool{}
	successes := map[string]bool{}
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		patch, ok := action.(clientgotesting.PatchActionImpl)
		if !ok || patch.GetSubresource() != "status" {
			continue
		}
		assert.Equal(t, types.ApplyPatchType, patch.GetPatchType())
		manager := patch.PatchOptions.FieldManager
		var applied corev1.Pod
		require.NoError(t, json.Unmarshal(patch.GetPatch(), &applied))
		for _, condition := range applied.Status.Conditions {
			if condition.Type == podcontract.RestoreStartedCondition {
				assert.Equal(t, targetstatus.StartedFieldManager, manager)
				starts[patch.GetName()] = true
				continue
			}
			assert.Equal(t, targetstatus.RestoreFieldManager, manager)
			if condition.Type == podcontract.RestoredCondition && condition.Status == corev1.ConditionTrue {
				successes[patch.GetName()] = true
			}
		}
	}
	for _, pod := range pods {
		assert.True(t, starts[pod.Name], "start apply for %s", pod.Name)
		assert.True(t, successes[pod.Name], "success apply for %s", pod.Name)
	}
}

func TestGroupRestoreWaitsForItsPin(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unpin()
	restoreFn := &memberRestore{}
	w, _, _ := groupRestoreController(t, nil, rg, restoreFn.fn)

	assert.False(t, serveTarget(t, w, rg.pods[0]), "the PodGroupRestore's update brings the target back")
	restored := podCondition(t, w, rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, corev1.ConditionFalse, restored.Status)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, restored.Reason)
	assert.False(t, podcontract.ClassifyRestoreOutcome([]corev1.PodCondition{*restored}).Terminal(),
		"the agent's own wait is not an outcome")
	assert.Empty(t, restoreFn.steps())

	actions := len(w.clientset.(*fake.Clientset).Actions())
	assert.False(t, serveTarget(t, w, rg.pods[0]))
	assert.Len(t, w.clientset.(*fake.Clientset).Actions(), actions+1, "an unchanged wait is not written again")
}

func TestDeclaredGroupRestoreWaitsForClaim(t *testing.T) {
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			want := podcontract.RestoreReasonGroupPending
			if !valid {
				delete(pod.Labels, "member")
				want = podcontract.RestoreReasonIncompatible
			}
			w, k, _ := groupRestoreController(t, nil, rg, nil)
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			require.NoError(t, index.Add(pod))
			w.restorePodLister = corev1listers.NewPodLister(index)

			w.enqueueRestorePod(pod)
			require.Equal(t, 1, w.restoreQueue.Len())
			key, shutdown := w.restoreQueue.Get()
			require.False(t, shutdown)
			w.processRestoreQueueItem(t.Context(), context.WithoutCancel(t.Context()), key)
			condition := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, condition)
			assert.Equal(t, corev1.ConditionFalse, condition.Status)
			assert.Equal(t, want, condition.Reason)
			assert.Nil(t, podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition))
			assert.Empty(t, k.list())
		})
	}
}

func TestClaimedGroupRestoreWaitsForFormation(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	assert.False(t, serveTarget(t, w, rg.pods[0]))
	got := podCondition(t, w, rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, got)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, got.Reason)
	assert.Empty(t, k.list())
}

func failRestoreAttempt(rg *restoreGroup) {
	rg.restore.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
		Reason: snapshotv1alpha1.PodGroupReasonCancelled, Message: "attempt cancelled",
	}}
}

func TestFailedAttemptEndsOnlyUnreleasedClaimedDestinations(t *testing.T) {
	for name, tc := range map[string]struct {
		editLive func(*corev1.Pod)
		stale    bool
		released bool
		wantEnd  bool
	}{
		"declared Pod with its saved mapping": {wantEnd: true},
		"claim remains after declaration removal": {
			editLive: func(pod *corev1.Pod) {
				delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
				pod.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=other"
			},
			wantEnd: true,
		},
		"a standalone declaration was added after the claim": {
			editLive: func(pod *corev1.Pod) {
				delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
				pod.Annotations[podcontract.RestoreFromAnnotation] = "another-snapshot"
			},
			wantEnd: true,
		},
		"the live claim changed": {
			stale: true,
			editLive: func(pod *corev1.Pod) {
				pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = "other-attempt"
			},
		},
		"the live Pod was replaced": {
			stale:    true,
			editLive: func(pod *corev1.Pod) { pod.UID = "replacement" },
		},
		"released destination": {released: true},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			rg.unform()
			failRestoreAttempt(rg)
			cached := rg.pods[0].DeepCopy()
			if tc.editLive != nil {
				tc.editLive(rg.pods[0])
			}
			if !tc.stale {
				cached = rg.pods[0].DeepCopy()
			}
			w, k, s := groupRestoreController(t, nil, rg, nil)
			s.complete = tc.released

			require.True(t, w.groupTargetRelevant(cached))
			assert.False(t, w.processGroupRestorePod(t.Context(), context.WithoutCancel(t.Context()), cached))
			if tc.wantEnd {
				assert.Equal(t, []string{"target-0-engine"}, k.list())
				assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))

				got := podCondition(t, w, cached.Name, podcontract.RestoredCondition)
				require.NotNil(t, got)
				assert.Equal(t, corev1.ConditionFalse, got.Status)
				assert.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled,
					podCondition(t, w, cached.Name, podcontract.GroupRestoreFailedCondition).Reason)
			} else {
				assert.Empty(t, k.list())
				assert.Nil(t, podCondition(t, w, cached.Name, podcontract.RestoredCondition))
			}
		})
	}
}

func TestFailedAttemptKeepsARefusedMembersReport(t *testing.T) {
	for _, tc := range []struct {
		name      string
		restarted bool
		invalid   bool
	}{
		{name: "saved report"},
		{name: "report from the live Pod after restart", restarted: true},
		{name: "invalid declaration on a claimed Pod", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			if tc.invalid {
				pod.Annotations[podcontract.RestoreFromAnnotation] = "snapshot-a"
			}
			w, k, _ := groupRestoreController(t, nil, rg, nil)
			message := "the destination GPU type cannot restore the snapshot"
			if tc.invalid {
				assert.False(t, serveTarget(t, w, pod))
				message = "a claimed group restore Pod must not carry " + podcontract.RestoreFromAnnotation
			} else {
				outcome := failedOutcome(restoreMemberOf(rg.restore, pod.UID), pod, "", errors.New(message))
				outcome.reason = podcontract.RestoreReasonIncompatible
				require.NoError(t, w.finishGroupRestore(t.Context(), w.log, pod, outcome))
			}
			if tc.restarted {
				w.forgetGroupTarget(pod.UID)
				w.handledRestores.Delete(string(pod.UID))
			}
			failRestoreAttempt(rg)
			require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))

			assert.False(t, serveTarget(t, w, pod))
			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, podcontract.RestoreReasonIncompatible, restored.Reason)
			assert.Equal(t, message, restored.Message)
			groupFailed := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, groupFailed)
			assert.Equal(t, session.ReasonCancelled, groupFailed.Reason)
			assert.Equal(t, []string{"target-0-engine"}, k.list(), "the unreleased destination still needs cleanup")
			clientset := w.clientset.(*fake.Clientset)
			assert.Len(t, eventsForReason(clientset, podcontract.RestoreReasonIncompatible), 1)
			assert.Empty(t, eventsForReason(clientset, session.ReasonCancelled), "the member already got its final event")
		})
	}
}

func TestUnclaimedGroupRestoreKeepsATerminalRefusal(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	delete(pod.Labels, "member")
	w, _, _ := groupRestoreController(t, nil, rg, nil)

	assert.False(t, serveTarget(t, w, pod))
	refused := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, refused)
	require.Equal(t, podcontract.RestoreReasonIncompatible, refused.Reason)

	live := readTarget(t, w, pod)
	live.Labels["member"] = "leader"
	_, err := w.clientset.CoreV1().Pods(pod.Namespace).Update(t.Context(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, refused, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
}

func TestGroupRestoreDropsASavedReportForADeletedPod(t *testing.T) {
	for _, tc := range []struct {
		name               string
		panicked, repeated bool
	}{
		{name: "final report"},
		{name: "panic report", panicked: true},
		{name: "repeated panic report", panicked: true, repeated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			cause := errors.New("restore failed")
			if tc.repeated {
				setPodCondition(&pod.Status, corev1.PodCondition{
					Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
					Reason: podcontract.RestoreReasonFailed, Message: cause.Error(),
				})
			}
			w, _, _ := groupRestoreController(t, nil, rg, nil)
			clientset := w.clientset.(*fake.Clientset)
			resource := corev1.SchemeGroupVersion.WithResource("pods")
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "status" {
					return false, nil, nil
				}
				// ApplyStatus to a deleted Pod cannot create it again.
				_, err := clientset.Tracker().Get(resource, action.GetNamespace(), action.(clientgotesting.PatchAction).GetName())
				return err != nil, nil, err
			})
			require.NoError(t, clientset.CoreV1().Pods(pod.Namespace).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
			w.forgetRestorePod(pod)

			if tc.panicked {
				assert.False(t, w.failRestoreAfterPanic(t.Context(), client.ObjectKeyFromObject(pod), pod, cause))
			} else {
				outcome := failedOutcome(restoreMemberOf(rg.restore, pod.UID), pod, "", cause)
				require.NoError(t, w.finishGroupRestore(t.Context(), w.log, pod, outcome))
			}
			assert.Nil(t, w.pendingRestoreOutcome(pod))
			assert.False(t, w.restoreHandled(pod))
		})
	}
}

func TestFailedUnpinnedGroupRestoreRecognizesAStoppedProxy(t *testing.T) {
	for _, released := range []bool{false, true} {
		name := "unreleased"
		if released {
			name = "released"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			rg.unform()
			failRestoreAttempt(rg)
			pod := rg.pods[0]
			pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
			status := &pod.Status.ContainerStatuses[0]
			status.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
			status.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ExitCode: podcontract.RestoreNotRepeatableExitCode}
			w, k, sentinels := groupRestoreController(t, nil, rg, nil)
			rt := w.runtime.(*fakeRuntime)
			rt.resolveContainerPIDs = nil
			rt.resolveContainerPID = 0
			if released {
				sentinels.releaseOnHost(string(pod.UID), status.Name)
			}
			w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
				t.Error("the stopped proxy already saw the outcome")
				return nil
			}

			assert.False(t, serveTarget(t, w, pod))
			assert.Empty(t, k.list())
			groupFailure := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
			if released {
				assert.Nil(t, groupFailure, "the release proof wins over the proxy's exit")
			} else {
				require.NotNil(t, groupFailure)
				assert.Equal(t, session.ReasonCancelled, groupFailure.Reason)
			}
		})
	}
}

func TestCleanupAndRecoveryCheckNRIForAReplacement(t *testing.T) {
	for _, failedAttempt := range []bool{true, false} {
		path := "restart recovery"
		if failedAttempt {
			path = "failed attempt cleanup"
		}
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name              string
				replaceBefore     bool
				replaceOnRead     bool
				replaceOnClaim    bool
				replaceOnLookup   bool
				replaceOnHostRead bool
				replaceOnPlan     bool
				replaceOnAction   bool
				releaseProof      bool
			}{
				{name: "replacement already known", replaceBefore: true, releaseProof: true},
				{name: "replacement observed during release read", replaceOnRead: true, releaseProof: true},
				{name: "replacement observed during unreleased read", replaceOnRead: true},
				{name: "replacement observed during the live claim read", replaceOnClaim: true},
				{name: "replacement observed during the Pod UID lookup", replaceOnLookup: true},
				{name: "replacement observed during host volume read", replaceOnHostRead: true},
				{name: "replacement observed while planning post-restore", replaceOnPlan: true, releaseProof: true},
				{name: "replacement observed before the success report", replaceOnAction: true, releaseProof: true},
				{name: "NRI reports the pin"},
			} {
				if (tc.replaceOnClaim && !failedAttempt) || ((tc.replaceOnLookup || tc.replaceOnPlan || tc.replaceOnAction) && failedAttempt) {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					rg := newRestoreGroup(t)
					pod := rg.pods[0]
					markStarted(pod)
					if failedAttempt {
						failRestoreAttempt(rg)
					}
					if tc.replaceOnAction {
						withPostRestore(rg, intstr.FromInt32(8000))
					}
					w, k, s := groupRestoreController(t, nil, rg, nil)
					key := restoreContainerKey(pod.UID, "engine")
					pinned := snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID)
					w.startedRestoreContainers.Store(key, pinned)
					replacement := func() { w.startedRestoreContainers.Store(key, "new-engine") }
					if tc.replaceBefore {
						replacement()
					}
					s.complete = tc.releaseProof
					readVolume := false
					w.readPodControlSentinelFn = func(podUID, container, name string) ([]byte, error) {
						readVolume = true
						if tc.replaceOnRead {
							replacement()
						}
						return s.readHost(podUID, container, name)
					}
					if tc.replaceOnClaim {
						w.clientset.(*fake.Clientset).PrependReactor("get", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
							if readVolume {
								replacement()
							}
							return false, nil, nil
						})
					}
					if tc.replaceOnLookup {
						w.runtime = &runtimeBeforePodUID{Runtime: w.runtime, before: replacement}
					}
					if tc.replaceOnHostRead {
						rt := w.runtime.(*fakeRuntime)
						rt.resolveContainerPID = 0
						rt.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
							return runtimeapi.ContainerState_CONTAINER_EXITED, nil
						}
						w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) {
							replacement()
							return nil, nil
						}
					}
					if tc.replaceOnPlan {
						failReads(w, func(obj client.Object) error {
							if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
								replacement()
							}
							return nil
						})
					}
					if tc.replaceOnAction {
						w.hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
							replacement()
							return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
						})}
					}
					hostWrites := 0
					w.writePodControlSentinelFn = func(_ context.Context, podUID, container, name string, data []byte) error {
						hostWrites++
						return s.writeHost(podUID, container, name, data)
					}

					assert.False(t, serveTarget(t, w, pod))

					got := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
					require.NotNil(t, got)
					assert.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
					if tc.name != "NRI reports the pin" {
						assert.Zero(t, hostWrites)
						assert.Contains(t, got.Message, "NRI saw")
						assert.Empty(t, k.list())
						assert.Empty(t, s.written)
					} else {
						assert.Equal(t, 1, hostWrites)
						assert.Equal(t, []string{"target-0-engine"}, k.list())
						assert.NotEmpty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
					}
				})
			}
		})
	}
}

// runtimeBeforePodUID runs before the Pod UID lookup, with the other
// runtime calls handled by the embedded runtime.
type runtimeBeforePodUID struct {
	snapshotruntime.Runtime
	before func()
}

func (r *runtimeBeforePodUID) ResolveContainerPodUID(ctx context.Context, id string) (string, error) {
	r.before()
	return r.Runtime.ResolveContainerPodUID(ctx, id)
}

func TestFormedAttemptEndsClaimedPodOutsideMembership(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := groupTarget(t, "duplicate", "10.1.0.9")
	rg.pods = append(rg.pods, pod)
	rg.restore.Status.Pods = append(rg.restore.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
		Name: pod.Name, UID: pod.UID, MemberID: "leader", Claimed: true,
		ContainerMappings: rg.restore.Status.Members[0].ContainerMappings,
	})
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, []string{"duplicate-engine"}, k.list())
	assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDuplicateMember,
		podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition).Reason)
}

func TestGroupRestoreCacheMissConfirmsAttemptLive(t *testing.T) {
	for name, tc := range map[string]struct {
		live, listError, released, otherMarker, ambiguous bool
		wantEnd                                           bool
	}{
		"live attempt is pending":                         {live: true},
		"live List failed":                                {listError: true},
		"orphaned attempt after restart":                  {wantEnd: true},
		"released orphan after restart":                   {released: true},
		"another attempt's marker does not prove release": {otherMarker: true, wantEnd: true},
		"ambiguous orphan's destination":                  {ambiguous: true},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			rg.unform()
			pod := rg.pods[0]
			if tc.ambiguous {
				other := pod.Spec.Containers[0].DeepCopy()
				other.Name = "other"
				for i := range other.VolumeMounts {
					if other.VolumeMounts[i].Name == podcontract.SnapshotControlVolumeName {
						other.VolumeMounts[i].SubPath = other.Name
					}
				}
				pod.Spec.Containers = append(pod.Spec.Containers, *other)
			}
			w, k, s := groupRestoreController(t, nil, rg, nil)
			require.NoError(t, w.podGroups.restores.Delete(mustUnstructured(t, rg.restore)))
			if tc.live {
				require.NoError(t, w.client.Create(t.Context(), rg.restore))
			}
			if tc.listError {
				w.client = interceptor.NewClient(w.client.(client.WithWatch), interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return errors.New("API unavailable")
					},
				})
			}
			s.complete = tc.released || tc.otherMarker
			if tc.otherMarker {
				s.releasedAttempt = "some-other-attempt"
			}

			assert.Equal(t, tc.listError, serveTarget(t, w, pod))
			got := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			switch {
			case tc.wantEnd:
				assert.Equal(t, []string{"target-0-engine"}, k.list())
				require.NotNil(t, got)
				assert.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
			case tc.live:
				assert.Empty(t, k.list())
				require.NotNil(t, got)
				assert.Equal(t, podcontract.RestoreReasonGroupPending, got.Reason)
			case tc.ambiguous:
				assert.Empty(t, k.list())
				require.NotNil(t, got)
				assert.Contains(t, got.Message, "cannot identify a single restore destination")
			default:
				assert.Empty(t, k.list())
				assert.Nil(t, got)
			}
		})
	}
}

func TestReleasedGroupDestinationWithNoMember(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		attemptGone, newerStart, newerSuccess bool
		successOnConflict                     bool
		wantReason                            string
	}{
		{name: "an extra Pod of a formed attempt", wantReason: podcontract.RestoreReasonInProgress},
		{name: "a deleted attempt", attemptGone: true, wantReason: podcontract.RestoreReasonFailed},
		{name: "the cache has not seen the start", attemptGone: true, newerStart: true, wantReason: podcontract.RestoreReasonFailed},
		{name: "the cache has not seen the success", attemptGone: true, newerSuccess: true, wantReason: podcontract.RestoreReasonSucceeded},
		{name: "success lands during the failure apply", attemptGone: true, successOnConflict: true, wantReason: podcontract.RestoreReasonSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			cached := pod.DeepCopy()
			if tc.newerStart {
				cached.Status.Conditions = nil
			}
			if tc.newerSuccess {
				restored := findRestoredCondition(pod)
				restored.Status = corev1.ConditionTrue
				restored.Reason = podcontract.RestoreReasonSucceeded
			}
			rg.restore.Status.Members = rg.restore.Status.Members[1:]
			w, k, s := groupRestoreController(t, nil, rg, nil)
			s.complete = true
			if tc.attemptGone {
				require.NoError(t, w.podGroups.restores.Delete(mustUnstructured(t, rg.restore)))
			}
			writes := 0
			if tc.successOnConflict {
				clientset := w.clientset.(*fake.Clientset)
				resource := corev1.SchemeGroupVersion.WithResource("pods")
				clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
					if action.GetSubresource() != "status" {
						return false, nil, nil
					}
					writes++
					if writes != 1 {
						return false, nil, nil
					}
					current := pod.DeepCopy()
					restored := findRestoredCondition(current)
					restored.Status = corev1.ConditionTrue
					restored.Reason = podcontract.RestoreReasonSucceeded
					require.NoError(t, clientset.Tracker().Update(resource, current, pod.Namespace))
					return true, nil, apierrors.NewConflict(resource.GroupResource(), pod.Name, errors.New("success landed"))
				})
			}

			assert.False(t, w.processGroupRestorePod(within(t), context.WithoutCancel(within(t)), cached))
			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.wantReason, restored.Reason)
			if tc.wantReason == podcontract.RestoreReasonFailed {
				assert.Contains(t, restored.Message, "was deleted; the post-restore action may already have run")
			}
			if tc.successOnConflict {
				assert.Equal(t, 1, writes, "the retry preserves the recorded success")
			}
			assert.Empty(t, k.list())
			assert.Empty(t, s.written)
		})
	}
}

func TestReleasedGroupDestinationSurvivesRuntimeLookupFailure(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	w, k, s := groupRestoreController(t, nil, rg, nil)
	w.runtime.(*fakeRuntime).resolveContainerPID = 0
	w.runtime.(*fakeRuntime).podUID = "host-pod-uid"
	s.releaseOnHost("host-pod-uid", "engine")

	w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
		t.Fatal("a released destination must not get a failure marker")
		return nil
	}

	assert.False(t, serveTarget(t, w, rg.pods[0]))
	assert.Empty(t, k.list())
	assert.Nil(t, podCondition(t, w, rg.pods[0].Name, podcontract.RestoredCondition))
}

func TestTerminatedReleasedDestinationKeepsItsOutcome(t *testing.T) {
	for _, reported := range []bool{true, false} {
		t.Run(fmt.Sprintf("reported=%t", reported), func(t *testing.T) {
			rg := newRestoreGroup(t)
			failRestoreAttempt(rg)
			pod := rg.pods[0]
			markStarted(pod)
			if reported {
				findRestoredCondition(pod).Status = corev1.ConditionTrue
				findRestoredCondition(pod).Reason = podcontract.RestoreReasonSucceeded
			}
			pod.Status.Phase = corev1.PodSucceeded
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{},
			}
			w, k, sentinels := groupRestoreController(t, nil, rg, nil)
			w.runtime.(*fakeRuntime).resolveContainerPID = 0
			sentinels.releaseOnHost(string(pod.UID), "engine")

			w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
				t.Fatal("a released destination must not get a failure marker")
				return nil
			}

			assert.False(t, serveTarget(t, w, pod))
			assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
			assert.Nil(t, podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition))
			assert.Empty(t, k.list())
		})
	}
}

func TestEndingGroupDestinationRetriesRuntimeAndReleaseReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rg := newRestoreGroup(t)
		rg.unform()
		failRestoreAttempt(rg)
		w, k, s := groupRestoreController(t, nil, rg, nil)
		pod := rg.pods[0]
		nodeRuntime := w.runtime.(*fakeRuntime)
		var failedStops []string
		nodeRuntime.terminateContainerFn = func(_ context.Context, id string) error {
			failedStops = append(failedStops, id)
			return errors.New("CRI stop unavailable")
		}
		hostMarkers := 0
		w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
			assert.Equal(t, podcontract.RestoreFailedFile, name)
			hostMarkers++
			return nil
		}
		assert.True(t, serveTarget(t, w, pod))
		assert.Equal(t, 1, hostMarkers)
		assert.Equal(t, []string{"target-0-engine", "target-0-engine", "target-0-engine", "target-0-engine"}, failedStops)
		assert.Empty(t, k.list())
		assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))

		nodeRuntime.terminateContainerFn = k.stop
		w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) { return nil, errors.New("control mount unavailable") }
		assert.True(t, serveTarget(t, w, pod))
		assert.Empty(t, k.list())
		assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))

		w.readPodControlSentinelFn = s.readHost
		assert.False(t, serveTarget(t, w, pod))
		assert.Equal(t, []string{"target-0-engine"}, k.list())
		assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
		assert.False(t, serveTarget(t, w, pod))
		assert.Equal(t, []string{"target-0-engine"}, k.list(), "the recorded outcome does not replay process termination")
	})
}

func TestGroupRestoreWithoutItsControlVolume(t *testing.T) {
	for _, attemptFailed := range []bool{false, true} {
		path := "recover the started member"
		if attemptFailed {
			path = "clean up the failed attempt"
		}
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name          string
				terminal      bool
				pinExited     bool
				runtimeExited bool
				hostRelease   bool
				wantFailed    bool
			}{
				{name: "the terminal Pod lost its volume", terminal: true, wantFailed: true},
				{name: "the pinned container has exited", pinExited: true, wantFailed: true},
				{name: "the runtime confirms the pin exited", runtimeExited: true, wantFailed: true},
				{name: "the host still has the release marker", terminal: true, hostRelease: true},
				{name: "the container may still run"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rg := newRestoreGroup(t)
					pod := rg.pods[0]
					markStarted(pod)
					if attemptFailed {
						failRestoreAttempt(rg)
					}
					if tc.terminal {
						pod.Status.Phase = corev1.PodFailed
					}
					if tc.pinExited {
						pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{},
						}
					}
					w, k, s := groupRestoreController(t, nil, rg, nil)
					if tc.runtimeExited {
						w.runtime.(*fakeRuntime).containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
							assert.Equal(t, "target-0-engine", id)
							return runtimeapi.ContainerState_CONTAINER_EXITED, nil
						}
					}
					missing := fmt.Errorf("open control directory: %w", fs.ErrNotExist)
					if tc.hostRelease {
						s.releaseOnHost(string(pod.UID), "engine")
					} else {
						w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) { return nil, missing }
					}
					w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
						t.Error("must not write a host marker when release is unknown")
						return nil
					}

					assert.Equal(t, !tc.wantFailed && !tc.hostRelease, serveTarget(t, w, pod))
					restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
					require.NotNil(t, restored)
					if tc.wantFailed {
						assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
						assert.Contains(t, restored.Message, "cannot determine whether the restore destination was released")
					} else if tc.hostRelease {
						assert.Equal(t, podcontract.RestoreReasonSucceeded, restored.Reason)
					} else {
						assert.Equal(t, podcontract.RestoreReasonInProgress, restored.Reason)
					}
					assert.Empty(t, k.list())
					assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				})
			}
		})
	}
}

func TestEndingGroupDestinationRechecksClaimAfterReadingReleaseProof(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	w, k, sentinels := groupRestoreController(t, nil, rg, nil)
	pod := rg.pods[0]
	w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) {
		modified := pod.DeepCopy()
		modified.Annotations[podcontract.RestoreGroupUIDAnnotation] = "new-attempt"
		_, err := w.clientset.CoreV1().Pods(pod.Namespace).Update(t.Context(), modified, metav1.UpdateOptions{})
		return nil, err
	}

	assert.False(t, serveTarget(t, w, pod))
	assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Empty(t, k.list())
	assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
}

func TestEndingGroupDestinationRetriesWhenTheContainerChanges(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	w, k, sentinels := groupRestoreController(t, nil, rg, nil)
	pod := rg.pods[0]
	w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) {
		restarted := pod.DeepCopy()
		restarted.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		_, err := w.clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), restarted, metav1.UpdateOptions{})
		return nil, err
	}

	assert.True(t, serveTarget(t, w, pod))
	assert.Empty(t, k.list())
	assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))

	w.readPodControlSentinelFn = sentinels.readHost
	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, []string{"replacement"}, k.list())

}

// TestGroupRestoreRejectsReleaseProofFromAPredecessor covers a live kubelet
// status change during a read of the Pod's shared completion marker.
func TestGroupRestoreRejectsReleaseProofFromAPredecessor(t *testing.T) {
	for name, failed := range map[string]bool{"failed attempt cleanup": true, "started member recovery": false} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			if failed {
				failRestoreAttempt(rg)
			}
			w, stops, markers := groupRestoreController(t, nil, rg, nil)
			w.readPodControlSentinelFn = func(uid, container, name string) ([]byte, error) {
				assert.Equal(t, string(pod.UID), uid)
				assert.Equal(t, "engine", container)
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				live := pod.DeepCopy()
				live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
					return nil, err
				}
				return podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID}), nil
			}

			require.False(t, serveTarget(t, w, pod))
			got := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, got)
			require.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
			require.Contains(t, got.Message, "replaced")
			require.Empty(t, stops.list())
			require.Empty(t, markers.written)
		})
	}
}

// TestPinnedGroupRestoreStopsOnlyItsOriginalContainer covers a replacement
// after the agent has verified the Pod and the release marker.
func TestPinnedGroupRestoreStopsOnlyItsOriginalContainer(t *testing.T) {
	for name, recovery := range map[string]bool{"failed attempt cleanup": false, "started member recovery": true} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			if recovery {
				markStarted(pod)
			} else {
				failRestoreAttempt(rg)
			}
			w, stops, markers := groupRestoreController(t, nil, rg, nil)
			w.runtime.(*fakeRuntime).podUID = "verified-host-uid"
			w.readPodControlSentinelFn = func(uid, destination, name string) ([]byte, error) {
				assert.Equal(t, "verified-host-uid", uid)
				assert.Equal(t, "engine", destination)
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				return nil, nil
			}
			w.writePodControlSentinelFn = func(_ context.Context, uid, destination, name string, data []byte) error {
				live := pod.DeepCopy()
				live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
					return err
				}
				return markers.writeHost(uid, destination, name, data)
			}

			require.False(t, serveTarget(t, w, pod))
			require.Equal(t, []string{"target-0-engine"}, stops.list())
			require.NotEmpty(t, markers.get("verified-host-uid/engine/"+podcontract.RestoreFailedFile))
		})
	}
}

func TestEndingGroupDestinationWaitsForARestartingContainer(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	pod := rg.pods[0]
	pod.Spec.RestartPolicy = corev1.RestartPolicyNever
	restart := corev1.ContainerRestartPolicyAlways
	pod.Spec.Containers[0].RestartPolicy = &restart
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
	}
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	nodeRuntime := w.runtime.(*fakeRuntime)
	nodeRuntime.resolveContainerPID = 0

	assert.True(t, serveTarget(t, w, pod))
	assert.Empty(t, k.list())
	assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))

	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()},
	}
	pod.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
	_, err := w.clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	nodeRuntime.resolveContainerPID = 7

	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, []string{"replacement"}, k.list())

}

// TestGroupRestoreWhenCoordinatorRefusedSession covers admission to a
// session the coordinator ended before the agent connected.
func TestGroupRestoreWhenCoordinatorRefusedSession(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs, refuseTwoMemberSession)
	executor := &memberRestore{}
	w, k, _ := groupRestoreController(t, srv, rg, executor.fn)
	executor.w = func() *NodeController { return w }

	assert.False(t, serveTarget(t, w, rg.pods[0]))
	waitForLeaving(t, w)

	name := rg.pods[0].Name
	failed := podCondition(t, w, name, podcontract.GroupRestoreFailedCondition)
	require.NotNil(t, failed)
	assert.Equal(t, corev1.ConditionTrue, failed.Status)
	assert.Equal(t, session.ReasonRefused, failed.Reason)
	assert.Contains(t, failed.Message, "publish the admission")
	assert.Nil(t, podCondition(t, w, name, podcontract.RestoreStartedCondition))
	assert.Empty(t, k.list())
}

func TestGroupRestoreReasons(t *testing.T) {
	t.Run("a member that fails because the attempt ended reports the attempt's reason", func(t *testing.T) {
		rg := newRestoreGroup(t)
		srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
		var w *NodeController
		executorFake := &memberRestore{w: func() *NodeController { return w }, refuse: map[string]bool{"worker": true}}
		w, k, _ := groupRestoreController(t, srv, rg, executorFake.fn)

		restoreBoth(t, w, rg)

		leaderRestored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
		assert.Equal(t, podcontract.RestoreReasonFailed, leaderRestored.Reason)
		groupFailed := podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition)
		require.NotNil(t, groupFailed, "the attempt's reason goes on GroupRestoreFailed")
		assert.Equal(t, "Refused", groupFailed.Reason)
		assert.Equal(t, leaderRestored.Message, groupFailed.Message, "written in the same report as Restored")

		workerRestored := podCondition(t, w, "target-1", podcontract.RestoredCondition)
		assert.Equal(t, podcontract.RestoreReasonFailed, workerRestored.Reason)
		assert.Nil(t, podCondition(t, w, "target-1", podcontract.GroupRestoreFailedCondition),
			"a member that fails on its own leaves GroupRestoreFailed unset")
		for _, pod := range rg.pods {
			assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoreStartedCondition))
		}
		assert.Empty(t, k.list(), "members that never started are left as found")
	})

	for name, tc := range map[string]struct {
		modify func(*restoreGroup)
		want   string
	}{
		"a Pod IP that changed since the pin": {
			modify: func(rg *restoreGroup) { rg.pods[0].Status.PodIP = "10.1.0.99" },
			want:   snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a container that changed since the pin": {
			modify: func(rg *restoreGroup) { rg.pods[0].Status.ContainerStatuses[0].ContainerID = "containerd://another" },
			want:   snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			tc.modify(rg)
			restoreFn := &memberRestore{}
			w, _, _ := groupRestoreController(t, nil, rg, restoreFn.fn)
			joins := countJoins(w)

			assert.False(t, serveTarget(t, w, rg.pods[0]))

			assert.Empty(t, restoreFn.steps(), "a member that fails a group check never joins its restore")
			assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, "target-0", podcontract.RestoredCondition).Reason)
			assert.Equal(t, tc.want, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition).Reason)
			assert.Zero(t, joins.Load(), "its failure on the Pod is all its peers learn of it; it does not join to refuse")
		})
	}
}

// countJoins counts the attempts that w's targets set out to join.
func countJoins(w *NodeController) *atomic.Int32 {
	joins := &atomic.Int32{}
	config := w.podGroups.configFn
	w.podGroups.configFn = func(ctx context.Context, attempt, member string, sessionNode group.SessionNode) (coordinator.Config, error) {
		joins.Add(1)
		return config(ctx, attempt, member, sessionNode)
	}
	return joins
}

func TestGroupRestoreReportsEveryPreflightFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		// target returns the Pod to serve, which it adds to rg's Pods.
		target func(*testing.T, *restoreGroup) *corev1.Pod
		want   string
	}{
		"a claimed Pod that its PodGroupRestore has no target for": {
			target: func(t *testing.T, rg *restoreGroup) *corev1.Pod {
				rg.pods = append(rg.pods, groupTarget(t, "stranger", "10.1.0.9"))
				return rg.pods[len(rg.pods)-1]
			},
			want: "formed without this Pod",
		},
		"a Pod that is not Pending or Running": {
			target: func(_ *testing.T, rg *restoreGroup) *corev1.Pod {
				rg.pods[0].Status.Phase = corev1.PodSucceeded
				return rg.pods[0]
			},
			want: "expected Pending or Running",
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := tc.target(t, rg)
			restoreFn := &memberRestore{}
			w, _, _ := groupRestoreController(t, nil, rg, restoreFn.fn)
			joins := countJoins(w)

			assert.False(t, serveTarget(t, w, pod))

			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored, "the failure is reported on the Pod, as every preflight failure is")
			assert.Equal(t, corev1.ConditionFalse, restored.Status)
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			assert.Contains(t, restored.Message, tc.want)
			assert.Empty(t, restoreFn.steps())
			assert.Zero(t, joins.Load())
		})
	}
}

// failReads makes w's reads of one kind fail with the error that fail
// returns for it, while fail returns one.
func failReads(w *NodeController, fail func(client.Object) error) {
	w.client = interceptor.NewClient(w.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := fail(obj); err != nil {
				return err
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

func TestGroupRestoreWaitsOutATransientRead(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	executorFake := &memberRestore{w: func() *NodeController { return w }}
	w, k, _ := groupRestoreController(t, srv, rg, executorFake.fn)
	var failing atomic.Value
	failing.Store("")
	failReads(w, func(obj client.Object) error {
		switch obj.(type) {
		case *snapshotv1alpha1.PodGroupSnapshotContent:
			if failing.Load() == "PodGroupSnapshotContent" {
				return apierrors.NewTooManyRequests("the API server is throttling", 1)
			}
		case *snapshotv1alpha1.PodSnapshotContent:
			if failing.Load() == "PodSnapshotContent" {
				return apierrors.NewServerTimeout(schema.GroupResource{Group: "nvidia.com", Resource: "podsnapshotcontents"}, "get", 1)
			}
		}
		return nil
	})

	for kind, want := range map[string]string{
		"PodGroupSnapshotContent": "Unable to read PodGroupSnapshotContent captured-pair; retrying",
		"PodSnapshotContent":      "Unable to read PodSnapshotContent content-leader; retrying",
	} {
		failing.Store(kind)
		assert.True(t, serveTarget(t, w, rg.pods[0]), "a failed read of the %s is tried again", kind)
		restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
		require.NotNil(t, restored)
		assert.Equal(t, podcontract.RestoreReasonGroupPending, restored.Reason)
		assert.Contains(t, restored.Message, want)
		assert.Nil(t, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition))
	}
	waitForLeaving(t, w)
	assert.Empty(t, executorFake.steps())

	// Nothing was refused: once the reads succeed, both members restore.
	failing.Store("")
	assert.Equal(t, []bool{false, false}, restoreBoth(t, w, rg))
	waitForLeaving(t, w)
	for _, pod := range rg.pods {
		assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
	}
	assert.Empty(t, k.list())
}

func TestGroupRestoreFailsWhenItsContentIsGone(t *testing.T) {
	for kind, gone := range map[string]func(client.Object) bool{
		"PodGroupSnapshotContent": func(obj client.Object) bool { _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); return ok },
		"PodSnapshotContent":      func(obj client.Object) bool { _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); return ok },
	} {
		t.Run(kind, func(t *testing.T) {
			rg := newRestoreGroup(t)
			restoreFn := &memberRestore{}
			w, _, _ := groupRestoreController(t, nil, rg, restoreFn.fn)
			joins := countJoins(w)
			failReads(w, func(obj client.Object) error {
				if gone(obj) {
					return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com"}, obj.GetName())
				}
				return nil
			})

			assert.False(t, serveTarget(t, w, rg.pods[0]))

			restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			assert.Contains(t, restored.Message, "is gone")
			assert.Empty(t, restoreFn.steps())
			assert.Zero(t, joins.Load(), "a snapshot that is gone fails the member on its Pod only")
		})
	}
}

func TestGroupRestoreThatCannotRecordItsStartFailsTheAttempt(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	executorFake := &memberRestore{w: func() *NodeController { return w }}
	w, k, s := groupRestoreController(t, srv, rg, executorFake.fn)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetName() == "target-1" && strings.Contains(string(patch.GetPatch()), podcontract.RestoreStartedCondition) {
			return true, nil, errors.New("the API server is unavailable")
		}
		return false, nil, nil
	})

	restoreBoth(t, w, rg)

	assert.Nil(t, podCondition(t, w, "target-1", podcontract.RestoreStartedCondition))
	assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, "target-1", podcontract.RestoredCondition).Reason)
	assert.Nil(t, podCondition(t, w, "target-1", podcontract.GroupRestoreFailedCondition), "its own failure")

	assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, "target-0", podcontract.RestoredCondition).Reason)
	assert.Equal(t, session.ReasonMemberFailed, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition).Reason,
		"the leader reports the attempt's reason")
	assert.NotContains(t, executorFake.steps(), "leader released")
	// The leader may learn that the attempt failed before its admitted barrier
	// returns, and then never start. Both outcomes are legitimate; only a
	// member that started is failed, which ends its processes.
	if podCondition(t, w, "target-0", podcontract.RestoreStartedCondition) != nil {
		assert.Equal(t, []string{"target-0-engine"}, k.list(), "only the member that started is failed, which ends its processes")
		assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	} else {
		assert.Empty(t, k.list(), "no member started, so no placeholder is touched")
		assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile), "a leader that never started is left as found")
	}
	assert.Empty(t, s.get("target-1-uid/engine/"+podcontract.RestoreFailedFile), "the worker never started")
}

func TestGroupRestoreRetriesThePanicReport(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		unclaimed, ends, outage bool
	}{
		{name: "claimed, with an open attempt"},
		{name: "claimed, after the attempt expires", ends: true},
		{name: "claimed, after the attempt expires while status writes fail", ends: true, outage: true},
		{name: "unclaimed", unclaimed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			if tc.unclaimed {
				delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			} else {
				pod.Finalizers = []string{restorePodFinalizer}
			}
			w, k, _ := groupRestoreController(t, nil, rg, nil)
			w.restoreQueue.ShutDown()
			testClock := clocktesting.NewFakeClock(time.Now())
			w.restoreQueue = workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[client.ObjectKey]{Clock: testClock})
			t.Cleanup(w.restoreQueue.ShutDown)
			indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			require.NoError(t, indexer.Add(pod))
			w.restorePodLister = corev1listers.NewPodLister(indexer)
			const cause = "restore work panicked"
			starts := 0
			w.podGroups.configFn = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
				starts++
				panic(cause)
			}
			failedWrites := 0
			outage := tc.outage
			w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "status" {
					return false, nil, nil
				}
				if tc.unclaimed && strings.Contains(string(action.(clientgotesting.PatchAction).GetPatch()), "Waiting for the operator to claim") {
					starts++
					panic(cause)
				}
				if failedWrites < panicStatusRetries {
					failedWrites++
					return true, nil, errors.New("the API server is unavailable")
				}
				if outage {
					return true, nil, errors.New("the API server is unavailable")
				}
				return false, nil, nil
			})
			key := client.ObjectKeyFromObject(pod)
			w.restoreQueue.Add(key)
			item, shutdown := w.restoreQueue.Get()
			require.False(t, shutdown)
			w.processRestoreQueueItem(t.Context(), context.WithoutCancel(t.Context()), item)

			assert.Equal(t, panicStatusRetries, failedWrites)
			assert.False(t, w.restoreHandled(pod))
			assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
			if tc.ends {
				failRestoreAttempt(rg)
				rg.restore.Status.Conditions[len(rg.restore.Status.Conditions)-1].Reason = session.ReasonDeadlineExceeded
				require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))
			}
			testClock.Step(restoreSafetyRequeueInterval)
			require.Eventually(t, func() bool { return w.restoreQueue.Len() == 1 }, time.Second, time.Millisecond)
			item, shutdown = w.restoreQueue.Get()
			require.False(t, shutdown)
			w.processRestoreQueueItem(t.Context(), context.WithoutCancel(t.Context()), item)
			if tc.outage {
				assert.Equal(t, []string{"target-0-engine"}, k.list(), "cleanup does not wait for a status write")
				assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
				outage = false
				testClock.Step(restoreSafetyRequeueInterval)
				require.Eventually(t, func() bool { return w.restoreQueue.Len() == 1 }, time.Second, time.Millisecond)
				item, shutdown = w.restoreQueue.Get()
				require.False(t, shutdown)
				w.processRestoreQueueItem(t.Context(), context.WithoutCancel(t.Context()), item)
			}

			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Contains(t, restored.Message, cause)
			assert.Equal(t, 1, starts, "the retry does not replay the work")
			if tc.unclaimed {
				assert.Equal(t, podcontract.RestoreReasonGroupPending, restored.Reason)
				assert.False(t, w.restoreHandled(pod))
				assert.False(t, isRestoreTerminal(readTarget(t, w, pod)))
				return
			}
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			if !tc.ends {
				assert.True(t, hasFinalizer(readTarget(t, w, pod), restorePodFinalizer))
				assert.False(t, w.restoreHandled(pod))
				assert.Empty(t, eventsForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
				failRestoreAttempt(rg)
				require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))
				assert.False(t, serveTarget(t, w, pod))
				assert.False(t, hasFinalizer(readTarget(t, w, pod), restorePodFinalizer))
				assert.Len(t, eventsForReason(w.clientset.(*fake.Clientset), session.ReasonCancelled), 1)
				finalizerWrites := 0
				for _, action := range w.clientset.(*fake.Clientset).Actions() {
					if action.Matches("patch", "pods") && action.GetSubresource() == "" {
						finalizerWrites++
					}
				}
				assert.Equal(t, 1, finalizerWrites)
			}
			if tc.ends {
				assert.Equal(t, []string{"target-0-engine"}, k.list(), "the failed attempt still ends the unreleased destination")
				group := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
				require.NotNil(t, group)
				assert.Equal(t, session.ReasonDeadlineExceeded, group.Reason)
			}
		})
	}
}

func TestReleasedGroupPanicFinalizesOnceAfterAFailedFinalizerWrite(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	pod.Finalizers = []string{restorePodFinalizer}
	w, k, sentinels := groupRestoreController(t, nil, rg, nil)
	sentinels.complete = true
	assert.False(t, w.failGroupRestoreAfterPanic(t.Context(), pod, errors.New("restore work panicked")))
	failRestoreAttempt(rg)
	require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))

	clientset := w.clientset.(*fake.Clientset)
	var finalizerWrites int
	clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "" {
			finalizerWrites++
			if finalizerWrites == 1 {
				return true, nil, errors.New("failed to remove the finalizer")
			}
		}
		return false, nil, nil
	})
	assert.True(t, serveTarget(t, w, pod))
	live := readTarget(t, w, pod)
	assert.True(t, hasFinalizer(live, restorePodFinalizer))
	live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
	_, err := clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{})
	require.NoError(t, err)

	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, 2, finalizerWrites)
	assert.False(t, hasFinalizer(readTarget(t, w, pod), restorePodFinalizer))
	assert.Len(t, eventsForReason(clientset, podcontract.RestoreReasonFailed), 1)
	assert.Empty(t, k.list())
}

func TestCorrectedGroupRestoreClaimCanProceedAfterAnUnclaimedPanic(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	pod.Labels["member"] = "incorrect"
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberRestore{w: func() *NodeController { return w }}
	w, _, _ = groupRestoreController(t, srv, rg, executor.fn)

	assert.False(t, w.failGroupRestoreAfterPanic(t.Context(), pod, errors.New("restore work panicked")))
	reported := readTarget(t, w, pod)
	assert.False(t, isRestoreTerminal(reported))
	assert.False(t, w.restoreHandled(reported))
	reported.Labels["member"] = "leader"
	reported.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(restoreGroupUID)
	_, err := w.clientset.CoreV1().Pods(pod.Namespace).Update(t.Context(), reported, metav1.UpdateOptions{})
	require.NoError(t, err)

	assert.Equal(t, []bool{false, false}, restoreBoth(t, w, rg))
	waitForLeaving(t, w)
	assert.True(t, isRestoreSucceeded(readTarget(t, w, pod)))
}

func TestGroupRestoreThatPanicsAfterItStartedFailsTheMember(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		name := "NRI reports the pin"
		if replacement {
			name = "NRI reports a replacement"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			var w *NodeController
			executorFake := &memberRestore{w: func() *NodeController { return w }, panics: map[string]bool{"leader": true}}
			w, k, s := groupRestoreController(t, srv, rg, executorFake.fn)
			pod := rg.pods[0]
			key := restoreContainerKey(pod.UID, "engine")
			w.startedRestoreContainers.Store(key, snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID))
			if replacement {
				executorFake.beforePanic = func() { w.startedRestoreContainers.Store(key, "replacement") }
			}

			restoreBoth(t, w, rg)

			restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			outcome := w.pendingRestoreOutcome(readTarget(t, w, pod))
			require.NotNil(t, outcome)
			assert.Equal(t, replacement, outcome.skipDestinationCleanup)
			var terminated []string
			if replacement {
				assert.Contains(t, restored.Message, "NRI saw")
				assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			} else {
				assert.Contains(t, restored.Message, "panic")
				assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				terminated = append(terminated, "target-0-engine")
			}
			assert.Equal(t, session.ReasonMemberFailed, podCondition(t, w, "target-1", podcontract.GroupRestoreFailedCondition).Reason,
				"the attempt fails for the peer")
			// The peer may learn that the attempt failed before its admitted
			// barrier returns, and then never start.
			if podCondition(t, w, "target-1", podcontract.RestoreStartedCondition) != nil {
				assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-1-uid/engine/"+podcontract.RestoreFailedFile))
				terminated = append(terminated, "target-1-engine")
			} else {
				assert.Empty(t, s.get("target-1-uid/engine/"+podcontract.RestoreFailedFile), "a peer that never started is left as found")
			}
			assert.ElementsMatch(t, terminated, k.list())
		})
	}
}

func TestGroupPostRestorePanicDoesNotRunPreReleaseCleanup(t *testing.T) {
	rg := newRestoreGroup(t)
	withPostRestore(rg, intstr.FromInt32(8000))
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	restore := &memberRestore{w: func() *NodeController { return w }}
	w, k, sentinels := groupRestoreController(t, srv, rg, restore.fn)
	stopped := recordContainerStops(w, 0)
	w.hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		panic("post-restore action panicked")
	})}

	restoreBoth(t, w, rg)

	assert.NotEmpty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreCompleteFile))
	assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Empty(t, k.list())
	assert.Equal(t, []string{"target-0-engine"}, stopped())
	restored := podCondition(t, w, rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Contains(t, restored.Message, "post-restore action panicked")
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
}

// TestGroupPostRestoreRecoveryStopsTheReleasedContainerAfterAPanic covers
// the same post-release failure path after an agent restart.
func TestGroupPostRestoreRecoveryStopsTheReleasedContainerAfterAPanic(t *testing.T) {
	rg := newRestoreGroup(t)
	withPostRestore(rg, intstr.FromInt32(8000))
	markStarted(rg.pods[0])
	w, k, sentinels := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
	sentinels.complete = true
	stopped := recordContainerStops(w, 0)
	w.hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		panic("post-restore action panicked")
	})}

	require.NotPanics(t, func() { assert.False(t, serveTarget(t, w, rg.pods[0])) })

	restored := podCondition(t, w, rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "post-restore action panicked")
	assert.Equal(t, []string{"target-0-engine"}, stopped())
	assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Empty(t, k.list())
}

func TestGroupRestoreIsBoundByTheGroupsDeadlineOnly(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var deadline time.Time
	w, _, _ := groupRestoreController(t, srv, rg,
		func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
			deadline, _ = ctx.Deadline()
			return executor.RestoreResult{}, errors.New("stop once the deadline is read")
		})
	w.config.Restore.TimeoutSeconds = 60
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w.processGroupRestorePod(ctx, context.WithoutCancel(ctx), rg.pods[0])
	assert.WithinDuration(t, rg.restore.Status.FormedTime.Add(600*time.Second), deadline, time.Second,
		"restore.timeoutSeconds does not bound a member, so it fails as the group does")
}

func TestGroupRestoreStopsDiscoveringTheCoordinatorWhenItsAttemptFails(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	w.podGroups.configFn = func(ctx context.Context, _, _ string, node group.SessionNode) (coordinator.Config, error) {
		before, err := node(ctx)
		require.NoError(t, err)
		require.Equal(t, testNodeName, before)
		failRestoreAttempt(rg)
		require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))
		_, err = node(ctx)
		require.ErrorIs(t, err, group.ErrNoAttempt)
		return coordinator.Config{}, err
	}

	assert.True(t, serveTarget(t, w, pod), "stop waiting and queue cleanup")
	assert.Empty(t, k.list())
	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, []string{"target-0-engine"}, k.list())
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled,
		podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition).Reason)
}

func TestRestoreSessionNodeUsesTheCurrentAttempt(t *testing.T) {
	rg := newRestoreGroup(t)
	w, _, _ := groupRestoreController(t, nil, rg, nil)
	earlier := rg.restore.DeepCopy()
	earlier.Status.Members[0].NodeName = ""
	member := restoreMemberOf(earlier, rg.pods[1].UID)
	require.NotNil(t, member)

	node, err := w.restoreSessionNode(member)(t.Context())

	require.NoError(t, err)
	assert.Equal(t, rg.restore.Status.Members[0].NodeName, node)
}

func TestGroupRestoreRefusesAnNRIReplacementBeforeRecordingStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		conflict bool
	}{
		{name: "before the first write"},
		{name: "after a write conflict", conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			mounted := false
			var w *NodeController
			w, k, s := groupRestoreController(t, srv, rg,
				func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					if !tc.conflict {
						w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "engine"), "replacement")
					}
					if err := req.RecordMemberStarted(ctx); err != nil {
						return executor.RestoreResult{}, err
					}
					mounted = true
					return executor.RestoreResult{RestoredPID: 42}, nil
				})

			if tc.conflict {
				w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
					patch := action.(clientgotesting.PatchAction)
					if !strings.Contains(string(patch.GetPatch()), string(podcontract.RestoreStartedCondition)) {
						return false, nil, nil
					}
					w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "engine"), "replacement")
					return true, nil, apierrors.NewConflict(corev1.Resource("pods"), pod.Name, errors.New("status changed"))
				})
			}

			assert.False(t, serveTarget(t, w, pod))
			assert.False(t, mounted)
			assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoreStartedCondition))
			failed := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, failed)
			assert.Equal(t, podcontract.RestoreReasonFailed, failed.Reason)
			assert.Contains(t, failed.Message, "NRI saw")
			assert.Empty(t, k.list())
			assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
		})
	}
}

func TestGroupRestoreStopsWhenTheContainerChangesBetweenStartReports(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	restoring := false
	w, k, s := groupRestoreController(t, srv, rg,
		func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
			if err := req.RecordMemberStarted(ctx); err != nil {
				return executor.RestoreResult{}, err
			}
			restoring = true
			return executor.RestoreResult{RestoredPID: 42}, nil
		})
	clientset := w.clientset.(*fake.Clientset)
	resource := corev1.SchemeGroupVersion.WithResource("pods")
	clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if !strings.Contains(string(patch.GetPatch()), podcontract.RestoreReasonInProgress) {
			return false, nil, nil
		}
		obj, err := clientset.Tracker().Get(resource, pod.Namespace, pod.Name)
		require.NoError(t, err)
		current := obj.(*corev1.Pod)
		require.True(t, restoreStarted(current))
		current.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		require.NoError(t, clientset.Tracker().Update(resource, current, pod.Namespace))
		return true, nil, apierrors.NewConflict(resource.GroupResource(), pod.Name, errors.New("container changed"))
	})

	assert.False(t, serveTarget(t, w, pod))
	assert.False(t, restoring)
	restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "pinned restore container was replaced")

	failRestoreAttempt(rg)
	require.NoError(t, w.podGroups.restores.Update(mustUnstructured(t, rg.restore)))
	assert.False(t, serveTarget(t, w, pod))
	assert.Empty(t, k.list())
	assert.Empty(t, s.written)

	// An agent restart discards the saved outcome. The pin still prevents
	// the failed attempt from touching the replacement.
	rg.pods[0] = readTarget(t, w, pod)
	restarted, kills, markers := groupRestoreController(t, nil, rg, nil)
	assert.False(t, serveTarget(t, restarted, rg.pods[0]))
	assert.Equal(t, restored.Message, podCondition(t, restarted, pod.Name, podcontract.RestoredCondition).Message)
	assert.Empty(t, kills.list())
	assert.Empty(t, markers.written)
}

func TestGroupRestoreRetriesSuccessAfterTheContainerChanges(t *testing.T) {
	for _, tc := range []struct {
		name      string
		published bool
		want      corev1.ConditionStatus
	}{
		{name: "the first write did not land", want: corev1.ConditionFalse},
		{name: "the first write landed and the response was lost", published: true, want: corev1.ConditionTrue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			w, k, s := groupRestoreController(t, nil, rg, nil)
			ctx := within(t)
			clientset := w.clientset.(*fake.Clientset)
			successWrites := 0
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				if !strings.Contains(string(patch.GetPatch()), podcontract.RestoreReasonSucceeded) {
					return false, nil, nil
				}
				successWrites++
				if tc.published {
					current := pod.DeepCopy()
					current.Status.Conditions[1] = corev1.PodCondition{
						Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded,
					}
					require.NoError(t, clientset.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), current, pod.Namespace))
				}
				return true, nil, errors.New("the status response was lost")
			})
			member := restoreMemberOf(rg.restore, pod.UID)
			require.ErrorContains(t, w.finishGroupRestore(ctx, w.log, pod, succeededOutcome(member, pod, "Restored member")),
				"the status response was lost")
			pods := clientset.CoreV1().Pods(pod.Namespace)
			current, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			current.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			_, err = pods.UpdateStatus(ctx, current, metav1.UpdateOptions{})
			require.NoError(t, err)

			assert.False(t, serveTarget(t, w, pod))
			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.want, restored.Status)
			if !tc.published {
				assert.Contains(t, restored.Message, "pinned restore container was replaced")
			}
			assert.Equal(t, 1, successWrites, "the agent must not send success to a replacement")
			assert.True(t, w.restoreHandled(pod))
			assert.Empty(t, k.list())
			assert.Empty(t, s.written)
		})
	}
}

func TestGroupRestoreExecutorFailureChecksNRI(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replacement bool
	}{
		{name: "NRI reports the pin"},
		{name: "replacement during Pod UID lookup", replacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			key := restoreContainerKey(pod.UID, "engine")
			var w *NodeController
			w, k, s := groupRestoreController(t, srv, rg,
				func(ctx context.Context, rt snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					require.NoError(t, req.RecordMemberStarted(ctx))
					if tc.replacement {
						w.runtime = &runtimeBeforePodUID{Runtime: rt, before: func() {
							w.startedRestoreContainers.Store(key, "replacement")
						}}
					}
					return executor.RestoreResult{}, &session.AbortError{Reason: session.ReasonCancelled}
				})
			w.startedRestoreContainers.Store(key, snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID))
			hostWrites := 0
			w.writePodControlSentinelFn = func(_ context.Context, podUID, container, name string, data []byte) error {
				hostWrites++
				return s.writeHost(podUID, container, name, data)
			}

			assert.False(t, serveTarget(t, w, pod))

			outcome := w.pendingRestoreOutcome(readTarget(t, w, pod))
			require.NotNil(t, outcome)
			assert.Equal(t, tc.replacement, outcome.skipDestinationCleanup)
			groupFailed := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, groupFailed)
			assert.Equal(t, session.ReasonCancelled, groupFailed.Reason)
			switch {
			case tc.replacement:
				assert.Contains(t, outcome.message, "NRI saw")
				assert.Empty(t, s.written)
				assert.Zero(t, hostWrites)
				assert.Empty(t, k.list())
			default:
				assert.NotEmpty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				assert.Equal(t, 1, hostWrites)
				assert.Equal(t, []string{"target-0-engine"}, k.list())
			}
		})
	}
}

func TestGroupRestoreDoesNotReleaseAfterItsDeadline(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		name := "NRI reports the pin"
		if replacement {
			name = "NRI reports a replacement"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			deadline := rg.restore.Status.FormedTime.Add(600 * time.Second)
			pod := rg.pods[0]
			key := restoreContainerKey(pod.UID, "engine")
			var w *NodeController
			w, k, s := groupRestoreController(t, srv, rg,
				func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					require.NoError(t, req.RecordMemberStarted(ctx))
					if replacement {
						w.startedRestoreContainers.Store(key, "replacement")
					}
					w.nowFn = func() time.Time { return deadline }
					return executor.RestoreResult{RestoredPID: 42}, nil
				})

			w.startedRestoreContainers.Store(key, snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID))

			assert.False(t, serveTarget(t, w, pod))
			assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreCompleteFile))
			outcome := w.pendingRestoreOutcome(readTarget(t, w, pod))
			require.NotNil(t, outcome)
			assert.Equal(t, replacement, outcome.skipDestinationCleanup)
			if replacement {
				assert.Contains(t, outcome.message, "NRI saw")
				assert.Empty(t, s.written)
				assert.Empty(t, k.list())
			} else {
				assert.NotEmpty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				assert.Equal(t, []string{"target-0-engine"}, k.list())
			}
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
				podCondition(t, w, rg.pods[0].Name, podcontract.GroupRestoreFailedCondition).Reason)

			// The local clock reached the deadline first. The session's outcome
			// is still available for the coordinator's deadline decision.
			peer, err := coordinator.Connect(within(t), srv.Config(restoreGroupUID, "worker"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = peer.Close() })
			require.NoError(t, peer.Fail(within(t), session.ReasonDeadlineExceeded))
			waitForLeaving(t, w)
		})
	}
}

// TestGroupRestorePublicationRechecksTheDeadline records a deadline that
// passes during the destination UID lookup, before publication can start.
func TestGroupRestorePublicationRechecksTheDeadline(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
	var w *NodeController
	w, stops, markers := groupRestoreController(t, srv, rg,
		func(ctx context.Context, rt snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
			if err := req.RecordMemberStarted(ctx); err != nil {
				return executor.RestoreResult{}, err
			}
			w.runtime = &runtimeBeforePodUID{Runtime: rt, before: func() {
				w.nowFn = func() time.Time { return rg.restore.Status.FormedTime.Add(10 * time.Minute) }
			}}
			return executor.RestoreResult{RestoredPID: 42}, nil
		})

	require.False(t, serveTarget(t, w, pod))
	require.Empty(t, markers.get("target-0-uid/engine/"+podcontract.RestoreCompleteFile))
	require.Equal(t, []string{"target-0-engine"}, stops.list())
	group := podCondition(t, w, pod.Name, podcontract.GroupRestoreFailedCondition)
	require.NotNil(t, group)
	require.Equal(t, session.ReasonDeadlineExceeded, group.Reason)
	peer, err := coordinator.Connect(within(t), srv.Config(restoreGroupUID, "worker"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	require.NoError(t, peer.Fail(within(t), session.ReasonDeadlineExceeded))
	waitForLeaving(t, w)
}

func TestGroupRestoreAfterARestart(t *testing.T) {
	started := func(pod *corev1.Pod) {
		pod.Status.Conditions = append(pod.Status.Conditions,
			corev1.PodCondition{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, Reason: "RestoreStarted"},
			corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress})
	}

	t.Run("a member that started but was not released fails", func(t *testing.T) {
		rg := newRestoreGroup(t)
		started(rg.pods[0])
		restoreFn := &memberRestore{}
		w, k, s := groupRestoreController(t, nil, rg, restoreFn.fn)

		assert.False(t, serveTarget(t, w, rg.pods[0]))
		assert.Empty(t, restoreFn.steps(), "CRIU never runs again into a started Pod")
		restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
		assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
		assert.Contains(t, restored.Message, "never restored again")
		assert.Equal(t, []string{"target-0-engine"}, k.list())
		assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
		assert.NotNil(t, podCondition(t, w, "target-0", podcontract.RestoreStartedCondition))
	})

	t.Run("a released member waits out a failed read of its content", func(t *testing.T) {
		rg := newRestoreGroup(t)
		started(rg.pods[0])
		restoreFn := &memberRestore{}
		w, k, s := groupRestoreController(t, nil, rg, restoreFn.fn)
		s.complete = true
		failReads(w, func(obj client.Object) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				return apierrors.NewTooManyRequests("the API server is throttling", 1)
			}
			return nil
		})

		assert.True(t, serveTarget(t, w, rg.pods[0]), "its post-restore action needs the bound content, so it tries again")
		assert.Equal(t, podcontract.RestoreReasonInProgress, podCondition(t, w, "target-0", podcontract.RestoredCondition).Reason)
		assert.Empty(t, k.list())
	})

	t.Run("a member that was released keeps running", func(t *testing.T) {
		rg := newRestoreGroup(t)
		started(rg.pods[0])
		restoreFn := &memberRestore{}
		w, k, s := groupRestoreController(t, nil, rg, restoreFn.fn)
		s.complete = true

		assert.False(t, serveTarget(t, w, rg.pods[0]))
		assert.Empty(t, restoreFn.steps())
		assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, "target-0", podcontract.RestoredCondition).Reason)
		assert.Empty(t, k.list())
	})

	t.Run("an outcome this agent holds is reported again", func(t *testing.T) {
		rg := newRestoreGroup(t)
		restoreFn := &memberRestore{}
		w, _, _ := groupRestoreController(t, nil, rg, restoreFn.fn)
		w.podGroups.restoreOutcomes.Store(rg.pods[0].UID, failedOutcome(nil, rg.pods[0], session.ReasonCoordinatorLost,
			errors.New("the coordinator was lost")))

		assert.False(t, serveTarget(t, w, rg.pods[0]))
		assert.Empty(t, restoreFn.steps())
		assert.Equal(t, session.ReasonCoordinatorLost, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition).Reason)
	})
}

func TestRestoreMemberOf(t *testing.T) {
	rg := newRestoreGroup(t)
	// Status is a map list. Its order does not decide ranks.
	rg.restore.Status.Members[0], rg.restore.Status.Members[1] = rg.restore.Status.Members[1], rg.restore.Status.Members[0]
	rg.restore.Status.Members[1].NodeName = "coordinator-node"
	w, _, _ := groupRestoreController(t, nil, rg, nil)
	attempt, err := w.findGroupRestore(t.Context(), rg.restore.Namespace, restoreGroupUID)
	require.NoError(t, err)
	require.NotNil(t, attempt)
	member := restoreMemberOf(attempt, rg.pods[1].UID)
	require.NotNil(t, member)
	assert.Equal(t, "worker", member.id)
	assert.Equal(t, restoreGroupUID, member.attempt())
	require.NotNil(t, member.pin)
	assert.Equal(t, rg.pods[1].UID, fence(member, rg.pods[1]))
	assert.WithinDuration(t, rg.restore.Status.FormedTime.Add(600*time.Second), member.deadline, time.Second)
	node, err := w.restoreSessionNode(member)(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "coordinator-node", node)

	assert.Nil(t, restoreMemberOf(attempt, "other-pod"))
	rg.unpin()
	member = restoreMemberOf(rg.restore, rg.pods[0].UID)
	require.NotNil(t, member)
	assert.Nil(t, member.pin)
	assert.Equal(t, rg.pods[0].UID, fence(member, rg.pods[0]))
	rg.unform()
	assert.Nil(t, restoreMemberOf(rg.restore, rg.pods[0].UID))
}

func TestCheckGroupPin(t *testing.T) {
	for name, tc := range map[string]struct {
		// modify changes the Pod, as the API server and the agent's cache both
		// hold it, and its pin.
		modify func(*corev1.Pod, *snapshotv1alpha1.PodGroupRestoreMemberStatus)
		// stale changes the Pod in the agent's cache only.
		stale      func(*corev1.Pod)
		wantReason string
		pending    bool
		// reads is how many times the check reads the Pod from the API server.
		reads int
	}{
		"the pinned Pod and container": {},
		"another Pod": {
			modify:     func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.Pod.UID = "replaced" },
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
			reads:      1,
		},
		"another node": {
			modify:     func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.NodeName = "other-node" },
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
			reads:      1,
		},
		"the pinned IPv4 becomes secondary": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.PodIPs = []corev1.PodIP{{IP: "fd00::10"}, {IP: pod.Status.PodIP}}
				pod.Status.PodIP = "fd00::10"
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
			reads:      1,
		},
		"another IP": {
			modify:     func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pod.Status.PodIP = "10.9.9.9" },
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
			reads:      1,
		},
		"another container": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://restarted"
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
			reads:      1,
		},
		"a pin that names no container": {
			modify:     func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.Containers = nil },
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a destination that is not running": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
			},
			pending: true,
		},
		"an IP the cache does not hold yet": {
			stale:   func(pod *corev1.Pod) { pod.Status.PodIP = "" },
			pending: true,
		},
		"an IP the cache holds wrong, which the API server clears": {
			stale:   func(pod *corev1.Pod) { pod.Status.PodIP = "10.9.9.9" },
			pending: true,
			reads:   1,
		},
		"a Pod UID the cache holds wrong, which the API server clears": {
			stale:   func(pod *corev1.Pod) { pod.UID = "an-older-pod" },
			pending: true,
			reads:   1,
		},
		"a container ID the cache holds from before a restart, which the API server clears": {
			stale:   func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].ContainerID = "containerd://before-the-restart" },
			pending: true,
			reads:   1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			if tc.modify != nil {
				tc.modify(rg.pods[0], &rg.restore.Status.Members[0])
			}
			w, _, _ := groupRestoreController(t, nil, rg, nil)
			// Read the fixed binding before changing the cached or live Pod.
			m := restoreMemberOf(rg.restore, rg.restore.Status.Members[0].Pod.UID)
			require.NotNil(t, m)
			if m.pin == nil {
				m.pin = &rg.restore.Status.Members[0]
			}
			pod := rg.pods[0].DeepCopy()
			if tc.stale != nil {
				tc.stale(pod)
			}

			containerID, err := w.checkGroupPin(within(t), pod, m)
			assert.Equal(t, tc.reads, podReads(w), "a mismatch in the cache is confirmed with one read")
			switch {
			case tc.pending:
				assert.Equal(t, podcontract.RestoreReasonGroupPending, pendingRestoreReason(t, err))
			case tc.wantReason != "":
				var check *groupCheckError
				require.ErrorAs(t, err, &check)
				assert.Equal(t, tc.wantReason, check.reason)
			default:
				require.NoError(t, err)
				assert.Equal(t, "target-0-engine", containerID)
			}
		})
	}
}

// podReads counts w's reads of a Pod from the API server.
func podReads(w *NodeController) int {
	reads := 0
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if action.GetVerb() == "get" && action.GetResource().Resource == "pods" {
			reads++
		}
	}
	return reads
}

func TestCheckGroupPinConfirmsAMismatch(t *testing.T) {
	for name, tc := range map[string]struct {
		// apiServer changes the Pod, or the answer to the agent's read of it,
		// on the API server only.
		apiServer  func(*fake.Clientset, *corev1.Pod)
		wantReason string
		wantWait   string
	}{
		"a read that fails": {
			apiServer: func(clientset *fake.Clientset, _ *corev1.Pod) {
				clientset.PrependReactor("get", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("the API server is unavailable")
				})
			},
			wantWait: "Unable to read Pod inference/target-0; retrying",
		},
		"a Pod that is gone": {
			apiServer: func(clientset *fake.Clientset, pod *corev1.Pod) {
				require.NoError(t, clientset.CoreV1().Pods(pod.Namespace).Delete(context.Background(), pod.Name, metav1.DeleteOptions{}))
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a Pod that was replaced": {
			apiServer: func(clientset *fake.Clientset, pod *corev1.Pod) {
				replaced := pod.DeepCopy()
				replaced.UID = "replaced"
				require.NoError(t, clientset.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), replaced, pod.Namespace))
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a Pod whose IP is not the pinned one": {
			apiServer: func(clientset *fake.Clientset, pod *corev1.Pod) {
				changed := pod.DeepCopy()
				changed.Status.PodIP = "10.9.9.9"
				require.NoError(t, clientset.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), changed, pod.Namespace))
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a Pod whose destination is not the pinned container": {
			apiServer: func(clientset *fake.Clientset, pod *corev1.Pod) {
				changed := pod.DeepCopy()
				changed.Status.ContainerStatuses[0].ContainerID = "containerd://restarted"
				require.NoError(t, clientset.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), changed, pod.Namespace))
			},
			wantReason: snapshotv1alpha1.PodGroupReasonPodIPChanged,
		},
		"a Pod that waits for its destination to run again": {
			apiServer: func(clientset *fake.Clientset, pod *corev1.Pod) {
				changed := pod.DeepCopy()
				changed.Status.ContainerStatuses[0].ContainerID = ""
				require.NoError(t, clientset.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), changed, pod.Namespace))
			},
			wantWait: "Waiting for container engine to run",
		},
		"a Pod that matches the pin": {
			apiServer: func(*fake.Clientset, *corev1.Pod) {},
			wantWait:  "Waiting for the node agent to see the pinned Pod",
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			w, _, _ := groupRestoreController(t, nil, rg, nil)
			// Read the fixed binding before changing the cached or live Pod.
			m := restoreMemberOf(rg.restore, rg.restore.Status.Members[0].Pod.UID)
			require.NotNil(t, m)
			tc.apiServer(w.clientset.(*fake.Clientset), rg.pods[0])
			cached := rg.pods[0].DeepCopy()
			cached.Status.PodIP = "10.9.9.9"

			_, err := w.checkGroupPin(within(t), cached, m)
			assert.Equal(t, 1, podReads(w), "one read decides")
			if tc.wantWait != "" {
				var pending *restorePendingError
				require.ErrorAs(t, err, &pending)
				assert.Equal(t, tc.wantWait, pending.message)
				return
			}
			var check *groupCheckError
			require.ErrorAs(t, err, &check)
			assert.Equal(t, tc.wantReason, check.reason)
		})
	}
}

func TestRunChecksThatPodGroupRestoresAreReadable(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"a permission the agent lacks": {
			err:  apierrors.NewForbidden(podGroupRestoreGVR.GroupResource(), "", errors.New("RBAC denied the list")),
			want: "pod groups need permission to list and watch podgrouprestores.nvidia.com in every namespace",
		},
		"credentials the API server refuses": {
			err:  apierrors.NewUnauthorized("the token expired"),
			want: "the API server refused the agent's credentials when it listed podgrouprestores.nvidia.com",
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := makeTestController(t, nil)
			w.podGroups = &podGroups{}
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{podGroupRestoreGVR: "PodGroupRestoreList"})
			dynClient.PrependReactor("list", "podgrouprestores", func(clientgotesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.err
			})
			w.dynClient = dynClient

			err := w.Run(within(t))
			require.ErrorContains(t, err, tc.want, "the agent exits rather than wait for a cache that never syncs")
		})
	}
}

func TestRunWithoutGroupRestoreCRDServesStandaloneCapture(t *testing.T) {
	g := newCaptureGroup()
	g.contents[0].Spec.PodGroup = nil
	w := makeTestController(t, nil)
	w.client = crfake.NewClientBuilder().WithScheme(contentScheme(t)).
		WithObjects(g.snaps[0], g.contents[0], g.pods[0]).
		WithStatusSubresource(&snapshotv1alpha1.PodSnapshotContent{}).Build()
	w.config.NodeName = "node-a"
	w.podGroups = &podGroups{}
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	fc := &fakeCheckpointer{}
	w.checkpointFn = fc.fn
	content := mustUnstructured(t, getContent(t, w, g.contents[0].Name))
	content.SetGroupVersionKind(snapshotv1alpha1.GroupVersion.WithKind("PodSnapshotContent"))
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			podSnapshotContentGVR: "PodSnapshotContentList", podGroupRestoreGVR: "PodGroupRestoreList",
		}, content)
	dynClient.PrependReactor("list", "podgrouprestores", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(podGroupRestoreGVR.GroupResource(), "")
	})
	w.dynClient = dynClient
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("the controller did not stop")
		}
	})

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got := &snapshotv1alpha1.PodSnapshotContent{}
		if assert.NoError(c, w.client.Get(t.Context(), client.ObjectKeyFromObject(content), got)) {
			assert.True(c, isContentReady(got))
		}
	}, 5*time.Second, 10*time.Millisecond, "a missing group CRD does not hold standalone work")
	assert.True(t, fc.wasCalled())
}

func TestCheckPodGroupRestoresReadable(t *testing.T) {
	for name, tc := range map[string]struct {
		err      error
		wantErr  bool
		wantSync bool
	}{
		"readable":                           {wantSync: true},
		"a CRD that is not installed":        {err: apierrors.NewNotFound(podGroupRestoreGVR.GroupResource(), "")},
		"a permission the agent lacks":       {err: apierrors.NewForbidden(podGroupRestoreGVR.GroupResource(), "", errors.New("denied")), wantErr: true},
		"credentials the API server refuses": {err: apierrors.NewUnauthorized("expired"), wantErr: true},
		"an API server briefly unavailable":  {err: apierrors.NewServiceUnavailable("starting"), wantSync: true},
	} {
		t.Run(name, func(t *testing.T) {
			w := makeTestController(t, nil)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{podGroupRestoreGVR: "PodGroupRestoreList"})
			if tc.err != nil {
				dynClient.PrependReactor("list", "podgrouprestores", func(clientgotesting.Action) (bool, runtime.Object, error) {
					return true, nil, tc.err
				})
			}
			w.dynClient = dynClient

			waitForSync, err := w.checkPodGroupRestoresReadable(within(t))
			assert.Equal(t, tc.wantSync, waitForSync)
			if tc.wantErr {
				require.ErrorIs(t, err, tc.err)
			} else {
				require.NoError(t, err, "the informer retries while standalone work stays available")
			}
		})
	}
}

func TestEnqueueGroupTargets(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.restore.Status.Members = rg.restore.Status.Members[1:]
	w, _, _ := groupRestoreController(t, nil, rg, nil)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	other := groupTarget(t, "target-1", "10.1.0.2")
	other.Spec.NodeName = "node-b"
	require.NoError(t, indexer.Add(rg.pods[0]))
	require.NoError(t, indexer.Add(other))
	w.restorePodLister = corev1listers.NewPodLister(indexer)

	obj := mustUnstructured(t, rg.restore)
	for name, event := range map[string]any{
		"update": obj,
		"missed deletion": cache.DeletedFinalStateUnknown{
			Key: client.ObjectKeyFromObject(rg.restore).String(),
			Obj: obj,
		},
	} {
		t.Run(name, func(t *testing.T) {
			w.enqueueGroupTargets(event)

			require.Equal(t, 1, w.restoreQueue.Len(), "only the targets on this node are queued")
			key, _ := w.restoreQueue.Get()
			defer w.restoreQueue.Done(key)
			assert.Equal(t, client.ObjectKeyFromObject(rg.pods[0]), key)
		})
	}
}

func TestRestoreAttemptWakeupSkipsAnUndeclaredUnclaimedPod(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	pod := rg.pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, indexer.Add(pod))
	w.restorePodLister = corev1listers.NewPodLister(indexer)
	w.enqueueGroupTargets(mustUnstructured(t, rg.restore))

	require.Equal(t, 1, w.restoreQueue.Len())
	key, shutdown := w.restoreQueue.Get()
	require.False(t, shutdown)
	w.processRestoreQueueItem(t.Context(), context.WithoutCancel(t.Context()), key)
	assert.Nil(t, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
	assert.Empty(t, k.list())
}

// markStarted makes pod a target whose member had started when the agent
// restarted: RestoreStarted, and Restored still in progress.
func markStarted(pod *corev1.Pod) {
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, Reason: "RestoreStarted"},
		{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress},
	}
}

// withPostRestore gives the leader's checkpoint an HTTP post-restore action on
// port.
func withPostRestore(rg *restoreGroup, port intstr.IntOrString) {
	rg.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{Name: "main",
		Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
			PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{HTTPPost: &snapshotv1alpha1.HTTPPostAction{
				Path: "/resume", Port: port,
			}},
		}},
	}}
}

// notifications counts the post-restore requests a test's controller sends,
// and answers each with 200.
func notifications(w *NodeController) *atomic.Int32 {
	calls := &atomic.Int32{}
	w.hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	return calls
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestGroupRestoreRecoveryRetriesWhenTheControlVolumeIsUnavailable(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	w, k, _ := groupRestoreController(t, nil, rg, nil)
	w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) {
		return nil, errors.New("control volume unavailable for the running container")
	}

	assert.True(t, serveTarget(t, w, pod))
	assert.Equal(t, podcontract.RestoreReasonInProgress, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
	assert.Empty(t, k.list())
}

func TestGroupRestoreRecoveryReadsReleaseProofAfterTheContainerExits(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{},
	}
	w, k, sentinels := groupRestoreController(t, nil, rg, nil)
	w.runtime.(*fakeRuntime).resolveContainerPID = 0
	sentinels.releaseOnHost(string(pod.UID), "engine")

	w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
		t.Fatal("a released destination must not get a failure marker")
		return nil
	}

	assert.False(t, serveTarget(t, w, pod))
	assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
	assert.Empty(t, k.list())
}

func TestGroupRestoreRecoveryTrustsOnlyThePinnedContainer(t *testing.T) {
	rg := newRestoreGroup(t)
	markStarted(rg.pods[0])
	cached := rg.pods[0].DeepCopy()
	// The kubelet restarted the container after the release. The control
	// volume is an emptyDir, so the old restore-complete is still there.
	rg.pods[0].Status.ContainerStatuses[0].ContainerID = "containerd://replacement-container"
	restoreFn := &memberRestore{}
	w, k, s := groupRestoreController(t, nil, rg, restoreFn.fn)
	s.complete = true

	assert.False(t, w.processGroupRestorePod(within(t), context.WithoutCancel(within(t)), cached))

	restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, corev1.ConditionFalse, restored.Status, "an old restore-complete in a new container proves nothing")
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Nil(t, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition), "a reason of the member's own")
	events := eventsForReason(w.clientset.(*fake.Clientset), reasonRestoreInterrupted)
	require.Len(t, events, 1)
	assert.Contains(t, events[0].Message, "was replaced")
	assert.Empty(t, restoreFn.steps(), "CRIU never runs again into a started Pod")
	assert.Empty(t, k.list(), "nothing restored runs in the replacement")
}

func TestGroupRestoreRecoveryNeverSkipsARequiredNotification(t *testing.T) {
	for name, tc := range map[string]struct {
		port  intstr.IntOrString
		reads func(client.Object) error
	}{
		"its PodGroupSnapshotContent is gone": {
			port: intstr.FromInt32(8000),
			reads: func(obj client.Object) error {
				if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
					return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com", Resource: "podgroupsnapshotcontents"}, obj.GetName())
				}
				return nil
			},
		},
		"its PodSnapshotContent is gone": {
			port: intstr.FromInt32(8000),
			reads: func(obj client.Object) error {
				if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
					return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com", Resource: "podsnapshotcontents"}, obj.GetName())
				}
				return nil
			},
		},
		"its action cannot be planned": {port: intstr.FromString("no-such-port")},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			markStarted(rg.pods[0])
			withPostRestore(rg, tc.port)
			w, k, s := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
			s.complete = true
			calls := notifications(w)
			stopped := recordContainerStops(w, 0)
			if tc.reads != nil {
				failReads(w, tc.reads)
			}

			assert.False(t, serveTarget(t, w, rg.pods[0]))

			restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, corev1.ConditionFalse, restored.Status, "a notification that never ran is not a success")
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			assert.Contains(t, restored.Message, "post-restore action")
			assert.Nil(t, podCondition(t, w, "target-0", podcontract.GroupRestoreFailedCondition))
			assert.Zero(t, calls.Load())
			assert.Empty(t, s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile), "the destination was already released")
			assert.Empty(t, k.list())
			assert.Equal(t, []string{"target-0-engine"}, stopped())
		})
	}

	t.Run("an action that can be read runs", func(t *testing.T) {
		rg := newRestoreGroup(t)
		markStarted(rg.pods[0])
		withPostRestore(rg, intstr.FromInt32(8000))
		w, k, s := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
		s.complete = true
		calls := notifications(w)

		assert.False(t, serveTarget(t, w, rg.pods[0]))
		assert.Equal(t, int32(1), calls.Load())
		assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, "target-0", podcontract.RestoredCondition).Reason)
		assert.Empty(t, k.list())
	})
}

// containerStops records the container IDs a test's controller stops.
type containerStops struct {
	mu        sync.Mutex
	ids       []string
	failFirst int
}

func (k *containerStops) stop(_ context.Context, id string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.ids = append(k.ids, id)
	if len(k.ids) <= k.failFirst {
		return errors.New("CRI stop failed")
	}
	return nil
}

func (k *containerStops) list() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.ids...)
}

// recordContainerStops installs an exact-ID stop recorder on the fake runtime.
func recordContainerStops(w *NodeController, failAttempts int) func() []string {
	stops := &containerStops{failFirst: failAttempts}
	w.runtime.(*fakeRuntime).terminateContainerFn = stops.stop
	return stops.list
}

func TestRecoveredGroupHTTPActionChecksThePinnedDestination(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		firstReadErr           bool
		empty                  bool
		replaced               bool
		replacedInNRI          bool
		emptyIP                bool
		changedIP              bool
		missingContainerStatus bool
		deadline               bool
		unresolved             bool
		wantRequests           int32
		stopFailures           int
		wantStops              int
	}{
		{name: "replaced between requests", replaced: true, wantRequests: 1},
		{name: "NRI saw the replacement before kubelet", replacedInNRI: true, wantRequests: 1},
		{name: "failed read waits", firstReadErr: true, wantRequests: 1},
		{name: "empty container ID waits", empty: true, wantRequests: 1},
		{name: "empty IP waits", emptyIP: true, wantRequests: 1},
		{name: "IP changed between requests", changedIP: true, wantRequests: 1},
		{name: "IP changed and container status is missing", changedIP: true, missingContainerStatus: true, wantRequests: 1},
		{name: "deadline with the pin already gone", deadline: true, unresolved: true, wantRequests: 1, wantStops: 1},
		{name: "deadline stops the pin", deadline: true, wantRequests: 1, wantStops: 1},
		{name: "failed stop is retried", deadline: true, stopFailures: 1, wantRequests: 1, wantStops: 2},
		{name: "failed stops exhaust retries", deadline: true, stopFailures: wantContainerOperationAttempts, wantRequests: 1, wantStops: wantContainerOperationAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			withPostRestore(rg, intstr.FromInt32(8000))
			pin := pod.Status.ContainerStatuses[0].ContainerID
			pinnedIP := pod.Status.PodIP
			if tc.emptyIP {
				pod.Status.PodIP = ""
			}
			if tc.empty {
				pod.Status.ContainerStatuses[0].ContainerID = ""
			}
			w, k, sentinels := groupRestoreController(t, nil, rg, nil)
			sentinels.complete = true
			stopped := recordContainerStops(w, tc.stopFailures)
			var requests atomic.Int32
			w.hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				requests.Add(1)
				code := http.StatusOK
				if tc.deadline || tc.replaced || tc.replacedInNRI || tc.changedIP {
					code = http.StatusServiceUnavailable
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(""))}, nil
			})}
			if tc.firstReadErr {
				checking := false
				failReads(w, func(obj client.Object) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
						checking = true
					}
					return nil
				})
				w.clientset.(*fake.Clientset).PrependReactor("get", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
					if checking {
						checking = false
						return true, nil, errors.New("Pod read failed")
					}
					return false, nil, nil
				})
			}
			var waits int
			w.postRestoreWaitFn = func(ctx context.Context, _ time.Duration) error {
				waits++
				if waits > 1 {
					return context.DeadlineExceeded
				}
				if tc.empty || tc.firstReadErr || tc.emptyIP {
					assert.Zero(t, requests.Load(), "an unconfirmed destination gets no request")
				}
				if tc.deadline {
					if tc.unresolved {
						w.runtime.(*fakeRuntime).resolveContainerPID = 0
					}
					return context.DeadlineExceeded
				}
				live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil {
					return err
				}
				live.Status.ContainerStatuses[0].ContainerID = pin
				live.Status.PodIP = pinnedIP
				if tc.replacedInNRI {
					w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "engine"), "replacement")
				}
				if tc.changedIP {
					live.Status.PodIP = "10.0.0.99"
				}
				if tc.replaced {
					live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				}
				if tc.missingContainerStatus {
					live.Status.ContainerStatuses = nil
				}
				_, err = w.clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(ctx, live, metav1.UpdateOptions{})
				return err
			}
			hostWrites := 0
			w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
				hostWrites++
				return nil
			}

			assert.False(t, serveTarget(t, w, pod))

			assert.Equal(t, tc.wantRequests, requests.Load())
			assert.Empty(t, k.list())
			assert.Len(t, stopped(), tc.wantStops)
			for _, id := range stopped() {
				assert.Equal(t, "target-0-engine", id)
			}
			assert.Zero(t, hostWrites, "cleanup cannot write into a replacement's shared control directory")
			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			switch {
			case tc.replacedInNRI:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "NRI saw")
				assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.replaced:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "containerd://replacement")
				assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.changedIP:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "the pinned restore Pod IP changed")
				assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.deadline:
				if tc.stopFailures == wantContainerOperationAttempts {
					assert.Contains(t, restored.Message, "the pinned destination may still be running")
				}
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Empty(t, sentinels.get("target-0-uid/engine/"+podcontract.RestoreFailedFile), "a released member does not need a failure marker")
			default:
				assert.Equal(t, podcontract.RestoreReasonSucceeded, restored.Reason)
			}
		})
	}
}

func TestGroupPostRestoreFailureRetriesOnlyItsFinalReport(t *testing.T) {
	for _, subresource := range []string{"status", ""} {
		name := "status write"
		if subresource == "" {
			name = "finalizer removal"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = append(pod.Finalizers, restorePodFinalizer)
			failRestoreAttempt(rg)
			w, k, _ := groupRestoreController(t, nil, rg, nil)
			failPatch := true
			w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				if failPatch && action.GetSubresource() == subresource {
					failPatch = false
					return true, nil, errors.New("final report write failed")
				}
				return false, nil, nil
			})
			w.readPodControlSentinelFn = func(string, string, string) ([]byte, error) {
				t.Error("a saved post-restore outcome must not run group cleanup")
				return nil, nil
			}
			outcome := failedOutcomeWithoutCleanup(restoreMemberOf(rg.restore, pod.UID), pod, errors.New("the pinned destination may still be running"))
			require.ErrorContains(t, w.finishGroupRestore(t.Context(), w.log, pod, outcome), "final report write failed")

			assert.False(t, serveTarget(t, w, pod))
			restored := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Contains(t, restored.Message, "the pinned destination may still be running")
			assert.Empty(t, k.list())
		})
	}
}

func TestGroupRestoreRecoveryKeepsTheAttemptsDeadline(t *testing.T) {
	for name, tc := range map[string]struct {
		created    time.Duration
		wantCalls  int32
		wantReason string
		wantStops  []string
	}{
		"past the deadline": {
			created: -20 * time.Minute, wantReason: podcontract.RestoreReasonFailed,
			// As without the restart: the action failed, so the member does.
			wantStops: []string{"target-0-engine"},
		},
		"within the deadline": {created: -time.Minute, wantCalls: 1, wantReason: podcontract.RestoreReasonSucceeded},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			formed := metav1.NewTime(time.Now().Add(tc.created))
			rg.restore.Status.FormedTime = &formed // a 10-minute deadline
			markStarted(rg.pods[0])
			withPostRestore(rg, intstr.FromInt32(8000))
			w, k, s := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
			s.complete = true
			calls := notifications(w)
			stopped := recordContainerStops(w, 0)

			assert.False(t, serveTarget(t, w, rg.pods[0]))

			assert.Equal(t, tc.wantCalls, calls.Load(), "a restart never renews the attempt's budget for the notification")
			restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.wantReason, restored.Reason)
			assert.Empty(t, k.list())
			assert.Equal(t, tc.wantStops, stopped())
		})
	}
}

// throttleSnapshotReads makes every read of the member's snapshot objects
// fail as a throttled API server's do, and counts them.
func throttleSnapshotReads(w *NodeController) *atomic.Int32 {
	reads := &atomic.Int32{}
	failReads(w, func(obj client.Object) error {
		switch obj.(type) {
		case *snapshotv1alpha1.PodGroupSnapshotContent, *snapshotv1alpha1.PodSnapshotContent:
			reads.Add(1)
			return apierrors.NewTooManyRequests("the API server is throttling", 1)
		}
		return nil
	})
	return reads
}

func TestGroupRestoreRecoveryFailsAnUnreleasedMemberWithoutReadingItsSnapshot(t *testing.T) {
	rg := newRestoreGroup(t)
	markStarted(rg.pods[0])
	withPostRestore(rg, intstr.FromInt32(8000))
	w, k, s := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
	reads := throttleSnapshotReads(w)

	assert.False(t, serveTarget(t, w, rg.pods[0]), "restore-complete decides; nothing waits for the API server")

	restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "before its release")
	assert.Zero(t, reads.Load(), "an unreleased member's snapshot is never read")
	assert.Equal(t, []string{"target-0-engine"}, k.list(), "the partly restored workload ends")
	assert.Equal(t, string(restoreFailedSentinelContents), s.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
}

func TestGroupRestoreRecoveryStopsWaitingForItsSnapshotAtTheDeadline(t *testing.T) {
	for name, tc := range map[string]struct {
		created    time.Duration
		requeue    bool
		wantReason string
		wantStops  []string
	}{
		"before the deadline": {created: -time.Minute, requeue: true, wantReason: podcontract.RestoreReasonInProgress},
		"past the deadline": {
			created: -20 * time.Minute, wantReason: podcontract.RestoreReasonFailed,
			// As a post-restore action that failed: the workload ends.
			wantStops: []string{"target-0-engine"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			formed := metav1.NewTime(time.Now().Add(tc.created))
			rg.restore.Status.FormedTime = &formed // a 10-minute deadline
			markStarted(rg.pods[0])
			withPostRestore(rg, intstr.FromInt32(8000))
			w, k, s := groupRestoreController(t, nil, rg, (&memberRestore{}).fn)
			s.complete = true
			calls := notifications(w)
			stopped := recordContainerStops(w, 0)
			reads := throttleSnapshotReads(w)

			assert.Equal(t, tc.requeue, serveTarget(t, w, rg.pods[0]))

			assert.Positive(t, reads.Load(), "a released member reads its snapshot for its post-restore action")
			restored := podCondition(t, w, "target-0", podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.wantReason, restored.Reason)
			assert.Zero(t, calls.Load())
			assert.Empty(t, k.list())
			assert.Equal(t, tc.wantStops, stopped())
			if !tc.requeue {
				assert.Contains(t, restored.Message, "deadline")
			}
		})
	}
}

// TestGroupRestorePublicationRequiresTheOriginalContainer checks the
// identity and liveness gates after reconstruction and before publishing.
func TestGroupRestorePublicationRequiresTheOriginalContainer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		state     runtimeapi.ContainerState
		failReads int
	}{
		{name: "running", state: runtimeapi.ContainerState_CONTAINER_RUNNING},
		{name: "exited", state: runtimeapi.ContainerState_CONTAINER_EXITED},
		{name: "transient state read", state: runtimeapi.ContainerState_CONTAINER_RUNNING, failReads: 1},
		{name: "persistent state read", state: runtimeapi.ContainerState_CONTAINER_UNKNOWN, failReads: wantContainerOperationAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			w, stops, markers := groupRestoreController(t, srv, rg,
				func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					if err := req.RecordMemberStarted(ctx); err != nil {
						return executor.RestoreResult{}, err
					}
					return executor.RestoreResult{RestoredPID: 42}, nil
				})
			reads := 0
			w.runtime.(*fakeRuntime).containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				assert.Equal(t, "target-0-engine", id)
				reads++
				if reads <= tc.failReads {
					return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("CRI state read unavailable")
				}
				return tc.state, nil
			}

			ctx, cancel := context.WithCancel(within(t))
			assert.False(t, w.processGroupRestorePod(ctx, context.WithoutCancel(ctx), pod))
			cancel()
			waitForLeaving(t, w)

			completion := markers.get("target-0-uid/engine/" + podcontract.RestoreCompleteFile)
			failure := markers.get("target-0-uid/engine/" + podcontract.RestoreFailedFile)
			switch tc.state {
			case runtimeapi.ContainerState_CONTAINER_EXITED:
				assert.Empty(t, completion)
				assert.Empty(t, failure)
				assert.Empty(t, stops.list())
				assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
			case runtimeapi.ContainerState_CONTAINER_UNKNOWN:
				assert.Empty(t, completion)
				assert.NotEmpty(t, failure)
				assert.Equal(t, []string{"target-0-engine"}, stops.list())
				assert.Equal(t, podcontract.RestoreReasonFailed, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
			default:
				assert.NotEmpty(t, completion)
				assert.Empty(t, failure)
				assert.Empty(t, stops.list())
				assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
			}
			condition := podCondition(t, w, pod.Name, podcontract.RestoredCondition)
			stopped := stops.list()
			assert.False(t, serveTarget(t, w, pod))
			assert.Equal(t, condition, podCondition(t, w, pod.Name, podcontract.RestoredCondition))
			assert.Equal(t, stopped, stops.list())
		})
	}
}

// TestGroupRecoveryLookupFailurePreservesRelease keeps a started member
// pending until CRI makes its host control volume readable again.
func TestGroupRecoveryLookupFailurePreservesRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rg := newRestoreGroup(t)
		pod := rg.pods[0]
		markStarted(pod)
		restore := &memberRestore{}
		w, stops, markers := groupRestoreController(t, nil, rg, restore.fn)
		markers.releaseOnHost("node-pod-uid", "engine")
		unavailable := true
		w.runtime.(*fakeRuntime).podUIDFn = func(context.Context, string) (string, error) {
			if unavailable {
				return "", status.Error(codes.Unavailable, "CRI status unavailable")
			}
			return "node-pod-uid", nil
		}

		assert.True(t, serveTarget(t, w, pod))
		assert.Equal(t, podcontract.RestoreReasonInProgress, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
		unavailable = false
		assert.False(t, serveTarget(t, w, pod))
		assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
		assert.False(t, serveTarget(t, w, pod))
		assert.Equal(t, podcontract.RestoreReasonSucceeded, podCondition(t, w, pod.Name, podcontract.RestoredCondition).Reason)
		assert.Empty(t, stops.list())
		assert.Empty(t, restore.steps())
		assert.Empty(t, markers.written)
	})
}

// TestGroupPublicationLeavesObservedReplacementAlone makes sure a second
// failure cannot hide the new destination from cleanup.
func TestGroupPublicationLeavesObservedReplacementAlone(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deadline bool
		apiFails bool
	}{
		{name: "runtime unavailable"},
		{name: "deadline passed", deadline: true},
		{name: "API unavailable with NRI replacement", apiFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			srv := ensureSession(t, restoreGroupUID, captureMemberIDs)
			var w *NodeController
			w, stops, markers := groupRestoreController(t, srv, rg,
				func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					if err := req.RecordMemberStarted(ctx); err != nil {
						return executor.RestoreResult{}, err
					}
					if tc.apiFails {
						w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "engine"), "replacement")
						w.clientset.(*fake.Clientset).PrependReactor("get", "pods",
							func(clientgotesting.Action) (bool, runtime.Object, error) {
								return true, nil, errors.New("Pod lookup unavailable")
							})
						return executor.RestoreResult{RestoredPID: 42}, nil
					}
					pods := w.clientset.CoreV1().Pods(pod.Namespace)
					live, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
					if err != nil {
						return executor.RestoreResult{}, err
					}
					live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
					if _, err := pods.UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
						return executor.RestoreResult{}, err
					}
					return executor.RestoreResult{RestoredPID: 42}, nil
				})
			w.runtime.(*fakeRuntime).containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
				if tc.deadline {
					w.nowFn = func() time.Time { return rg.restore.Status.FormedTime.Add(10 * time.Minute) }
					return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
				}
				return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("CRI state read unavailable")
			}

			ctx, cancel := context.WithCancel(within(t))
			defer cancel()
			w.processGroupRestorePod(ctx, context.WithoutCancel(ctx), pod)
			assert.Empty(t, stops.list())
			assert.Empty(t, markers.written)
		})
	}
}
