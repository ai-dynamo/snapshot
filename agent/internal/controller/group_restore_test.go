// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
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
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/server"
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
				PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "pair-" + id, UID: types.UID("pair-" + id + "-uid")},
				Source: &snapshotv1alpha1.PodSnapshotContentSource{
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

// recordedRestoreVolumes records writes and uses the real Pod control volume.
type recordedRestoreVolumes struct {
	snapshotruntime.PodControlVolumes
	read    func(string, string, string) ([]byte, error)
	write   func(context.Context, string, string, string, []byte) error
	mu      sync.Mutex
	written map[string]string
}

func (v *recordedRestoreVolumes) release(t *testing.T, uid, destination string, attempt types.UID) {
	t.Helper()
	mountTestRestoreVolume(t, v.PodControlVolumes, uid)
	data := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{
		PID: 8, Attempt: attempt, ContainerID: firstDestination,
	})
	require.NoError(t, v.PodControlVolumes.Write(t.Context(), uid, destination, podcontract.RestoreCompleteFile, data))
}

func (v *recordedRestoreVolumes) Read(podUID, destination, name string) ([]byte, error) {
	if v.read != nil {
		return v.read(podUID, destination, name)
	}
	return v.PodControlVolumes.Read(podUID, destination, name)
}

func (v *recordedRestoreVolumes) Write(ctx context.Context, podUID, destination, name string, data []byte) error {
	write := v.write
	if write == nil {
		write = v.PodControlVolumes.Write
	}
	if err := write(ctx, podUID, destination, name, data); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.written == nil {
		v.written = map[string]string{}
	}
	v.written[podUID+"/"+destination+"/"+name] += string(data)
	return nil
}

func (v *recordedRestoreVolumes) get(key string) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.written[key]
}

// memberRestore stands in for the executor's part in a group restore, as
// executor.Restore plays it: admission with the capture's ID, the admitted
// barrier, the commit callback, then the first irreversible step and the
// release barrier. A member that fails ends the attempt.
type memberRestore struct {
	pods     kubernetes.Interface
	refuse   map[string]bool
	mu       sync.Mutex
	timeline []string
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
	pod, err := m.pods.CoreV1().Pods("inference").Get(context.Background(), name, metav1.GetOptions{})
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

func readTarget(t *testing.T, w *NodeController, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	current, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return current
}

// See SNEP-324, Group restore.
func TestGroupRestoreStopsAtACommitWriteWhenThePodIPChanges(t *testing.T) {
	for _, reason := range []string{"RestoreStarted", podcontract.RestoreReasonInProgress} {
		t.Run(reason, func(t *testing.T) {
			rg := newRestoreGroup(t)
			t.Log("Drive both members through the SNEP restore session")
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			executor := &memberRestore{pods: h.pods}
			h.setup().restore = executor.fn
			pod := rg.pods[0]
			const changedIP = "10.1.0.99"
			var conflicted atomic.Bool
			h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				if patch.GetSubresource() != "status" || patch.GetName() != pod.Name ||
					!strings.Contains(string(patch.GetPatch()), reason) || !conflicted.CompareAndSwap(false, true) {
					return false, nil, nil
				}
				obj, err := h.pods.Tracker().Get(action.GetResource(), pod.Namespace, pod.Name)
				if err != nil {
					return true, nil, err
				}
				changed := obj.(*corev1.Pod).DeepCopy()
				changed.Status.PodIP = changedIP
				if err := h.pods.Tracker().Update(action.GetResource(), changed, pod.Namespace); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, pod.Name, errors.New("the Pod IP changed"))
			})

			h.step()
			h.reconcileTargets(rg.pods)

			assert.True(t, conflicted.Load())
			assert.NotContains(t, executor.steps(), "leader released")
			for _, step := range executor.steps() {
				assert.NotContains(t, step, "leader committed:")
			}
			failed := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, failed)
			assert.Equal(t, podcontract.RestoreReasonFailed, failed.Reason)
			assert.Contains(t, failed.Message, changedIP)
			group := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, group)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, group.Reason)
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreOfTwoMembersThroughTheirSession(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.pods[1].Spec.HostNetwork = true
	t.Log("Drive both members through the SNEP restore session")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.runtime.resolveContainerPIDs = map[string]int{"target-0-engine": 7, "target-1-engine": 8}
	executorFake := &memberRestore{pods: h.pods}
	h.setup().restore = func(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req executor.RestoreRequest, m executor.RestoreMounter) (executor.RestoreResult, error) {
		assert.Equal(t, req.PodName == rg.pods[1].Name, req.HostNetwork, "host networking follows the destination Pod")
		return executorFake.fn(ctx, rt, log, req, m)
	}

	h.step()
	assert.Equal(t, []bool{false, false}, h.reconcileTargets(rg.pods))

	assert.ElementsMatch(t, []string{
		"leader admitted: not started, no report", "leader committed: started, RestoreInProgress", "leader released",
		"worker admitted: not started, no report", "worker committed: started, RestoreInProgress", "worker released",
	}, executorFake.steps(), "RestoreStarted is written between the admitted barrier and the member's next step")
	for _, pod := range rg.pods {
		restored := h.condition(pod.Name, podcontract.RestoredCondition)
		require.NotNil(t, restored)
		assert.Equal(t, corev1.ConditionTrue, restored.Status)
		assert.Equal(t, podcontract.RestoreReasonSucceeded, restored.Reason)
		assert.NotNil(t, h.condition(pod.Name, podcontract.RestoreStartedCondition), "the record is never removed")
		assert.Nil(t, h.condition(pod.Name, podcontract.GroupRestoreFailedCondition))
	}
	for i, pod := range rg.pods {
		want := fmt.Sprintf("pid=%d\nattempt=restore-group-uid\ncontainerID=target-%d-engine\n", 42+i, i)
		assert.Equal(t, want, h.markers.get(fmt.Sprintf("%s/engine/%s", pod.UID, podcontract.RestoreCompleteFile)), "restore-complete names the restored member and its attempt")
		assert.Equal(t, want, h.results.get(7+i, podcontract.RestoreCompleteFile), "the member's container has its own copy")
	}
	assert.Empty(t, h.stops.list())
	events := eventsForReason(h.pods, restoreRequestedReason)
	require.Len(t, events, 2)
	assert.ElementsMatch(t, []string{
		"Restore requested from PodSnapshot pair-leader for destination engine, as member leader of PodGroupRestore pair-again",
		"Restore requested from PodSnapshot pair-worker for destination engine, as member worker of PodGroupRestore pair-again",
	}, []string{events[0].Message, events[1].Message})
	assertFieldManagers(t, h.pods, rg.pods)
}

// assertFieldManagers checks that RestoreStarted went out under its own field
// manager, and every other report under the restore's.
func assertFieldManagers(t *testing.T, api *fake.Clientset, pods []*corev1.Pod) {
	t.Helper()
	starts := map[string]bool{}
	successes := map[string]bool{}
	for _, action := range api.Actions() {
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
				assert.Equal(t, "snapshot-agent-restore-started", manager)
				starts[patch.GetName()] = true
				continue
			}
			assert.Equal(t, "snapshot-agent-restore", manager)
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

// See SNEP-324, Group restore.
func TestGroupRestoreWaitsForItsPin(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unpin()
	restoreFn := &memberRestore{}
	t.Log("Claim a destination before the operator pins its container")
	h := newRestoreHarness(t, rg)
	h.setup().restore = restoreFn.fn

	h.step()
	assert.False(t, h.reconcile(rg.pods[0]), "the PodGroupRestore's update brings the target back")
	restored := h.condition(rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, corev1.ConditionFalse, restored.Status)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, restored.Reason)
	assert.False(t, podcontract.ClassifyRestoreOutcome([]corev1.PodCondition{*restored}).Terminal(),
		"the agent's own wait is not an outcome")
	assert.Empty(t, restoreFn.steps())

	h.observed(rg.pods[0], func(pod *corev1.Pod) bool {
		return findRestoredCondition(pod) != nil && findRestoredCondition(pod).Reason == podcontract.RestoreReasonGroupPending
	})
	t.Log("Complete another queue pass after the wait reaches the Pod cache")
	key := client.ObjectKeyFromObject(rg.pods[0])
	passes := h.restoreCompletions.count(key)
	actions := len(h.pods.Actions())
	assert.False(t, h.reconcile(rg.pods[0]))
	require.Equal(t, passes+1, h.restoreCompletions.count(key))
	for _, action := range h.pods.Actions()[actions:] {
		assert.NotEqual(t, "patch", action.GetVerb(), "an unchanged wait is not written again")
	}
}

// TestPinnedGroupRestoreWaitsForPodOrNRI covers the watch-driven wait and
// the next pass through the real Pod-keyed restore worker.
func TestPinnedGroupRestoreWaitsForPodOrNRI(t *testing.T) {
	for _, next := range []string{"container starts", "Pod gets its IP", "Pod fails"} {
		t.Run(next, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Report a pinned destination's missing prerequisite")
				rg := newRestoreGroup(t)
				pod := rg.pods[0]
				ready := pod.DeepCopy()
				want := "Waiting for container engine to run"
				if next == "Pod gets its IP" {
					pod.Status.PodIP = ""
					want = "Waiting for the Pod's IP"
				} else {
					pod.Status.ContainerStatuses = nil
				}
				h := newRestoreHarness(t, rg)
				h.setup().join = func(context.Context, coordinator.Config) (*group.Member, error) {
					return nil, group.ErrNoAttempt
				}
				h.restoreEnqueues = &queueAdds[client.ObjectKey]{}
				h.step()

				synctest.Wait()
				key := client.ObjectKeyFromObject(pod)
				initialAdds := h.restoreEnqueues.count(key)
				h.pods.ClearActions()
				assert.False(t, h.reconcile(pod))
				assert.NotContains(t, podActionVerbs(h.pods), "get")
				condition := h.condition(pod.Name, podcontract.RestoredCondition)
				require.NotNil(t, condition)
				assert.Equal(t, podcontract.RestoreReasonGroupPending, condition.Reason)
				assert.Equal(t, want, condition.Message)
				assert.Equal(t, 1, countPodWrites(h.pods))
				h.observed(pod, func(cached *corev1.Pod) bool {
					c := findRestoredCondition(cached)
					return c != nil && c.Message == want
				})

				synctest.Wait()
				require.Greater(t, h.restoreEnqueues.count(key), initialAdds, "the diagnostic's own informer event was delivered")

				t.Log("A repeated wait makes no live request and schedules no retry")
				h.pods.ClearActions()
				assert.False(t, h.reconcile(pod))
				assert.Empty(t, podActionVerbs(h.pods))
				assert.Zero(t, h.joins.Load())

				t.Log("The next observation queues the destination and advances the restore")
				before := h.restoreEnqueues.count(key)
				switch next {
				case "container starts":
					h.observeStart(pod, "engine", firstDestination)
				case "Pod gets its IP", "Pod fails":
					live := h.live(pod)
					if next == "Pod fails" {
						live.Status.Phase = corev1.PodFailed
					} else {
						live.Status.PodIP = ready.Status.PodIP
					}
					_, err := h.pods.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{})
					require.NoError(t, err)
					h.observed(pod, func(cached *corev1.Pod) bool {
						return cached.Status.Phase == live.Status.Phase && cached.Status.PodIP == live.Status.PodIP
					})
				}
				synctest.Wait()
				require.Greater(t, h.restoreEnqueues.count(key), before)
				if next == "Pod fails" {
					assert.False(t, h.reconcile(pod))
					assert.Equal(t, podcontract.RestoreReasonFailed, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
					assert.False(t, restoreStarted(h.live(pod)))
					return
				}

				h.reconcile(pod)
				assert.EqualValues(t, 1, h.joins.Load(), "the destination is ready to join the session")
			})
		})
	}
}

func countPodWrites(pods *fake.Clientset) int {
	writes := 0
	for _, action := range pods.Actions() {
		if action.Matches("patch", "pods") && action.GetSubresource() == "status" {
			writes++
		}
	}
	return writes
}

// See SNEP-324, Group restore.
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
			t.Log("Read the declared restore while the operator's claim is absent")
			h := newRestoreHarness(t, rg)
			h.step()
			h.reconcile(pod)
			condition := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, condition)
			assert.Equal(t, corev1.ConditionFalse, condition.Status)
			assert.Equal(t, want, condition.Reason)
			assert.Nil(t, h.condition(pod.Name, podcontract.GroupRestoreFailedCondition))
			assert.Empty(t, h.stops.list())
		})
	}
}

func failRestoreAttempt(rg *restoreGroup) {
	rg.restore.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
		Reason: snapshotv1alpha1.PodGroupReasonCancelled, Message: "attempt cancelled",
	}}
}

// See SNEP-324, Failure handling and recovery.
func TestFailedAttemptEndsOnlyUnreleasedClaimedDestinations(t *testing.T) {
	for _, tc := range []struct {
		name              string
		annotations       map[string]string
		uid               types.UID
		removeDeclaration bool
		stale             bool
		released          bool
		wantEnd           bool
	}{
		{name: "declared Pod with its saved mapping", wantEnd: true},
		{name: "claim remains after declaration removal", removeDeclaration: true, wantEnd: true,
			annotations: map[string]string{podcontract.RestoreContainerMapAnnotation: "main=other"}},
		{name: "a standalone declaration was added after the claim", removeDeclaration: true, wantEnd: true,
			annotations: map[string]string{podcontract.RestoreFromAnnotation: "another-snapshot"}},
		{name: "the live claim changed", stale: true,
			annotations: map[string]string{podcontract.RestoreGroupUIDAnnotation: "other-attempt"}},
		{name: "the live Pod was replaced", stale: true, uid: "replacement"},
		{name: "released destination", released: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			rg.unform()
			failRestoreAttempt(rg)
			t.Log("Process the attempt's failure against the Pod's current claim")
			pod := rg.pods[0]
			live := pod.DeepCopy()
			if tc.removeDeclaration {
				delete(live.Annotations, podcontract.RestoreFromGroupAnnotation)
			}
			for key, value := range tc.annotations {
				live.Annotations[key] = value
			}
			if tc.uid != "" {
				live.UID = tc.uid
			}
			if !tc.stale {
				rg.pods[0] = live
			}
			h := newRestoreHarness(t, rg)
			if tc.stale {
				deliver := h.holdPodUpdates()
				defer deliver()
			}
			h.step()
			if tc.stale {
				t.Log("Change the live Pod and retain the original informer record")
				h.apply(live)
			}
			if tc.released {
				h.release(pod, firstDestination)
			}

			h.pods.ClearActions()
			assert.False(t, h.reconcile(pod))
			assert.Contains(t, podActionVerbs(h.pods), "get", "the pass checked the live Pod")
			if tc.wantEnd {
				assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
				assert.Equal(t, string(restoreFailedSentinelContents), h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				assert.Equal(t, string(restoreFailedSentinelContents), h.results.get(7, podcontract.RestoreFailedFile), "the container's proxy reads its own copy")

				got := h.condition(pod.Name, podcontract.RestoredCondition)
				require.NotNil(t, got)
				assert.Equal(t, corev1.ConditionFalse, got.Status)
				want := podcontract.RestoreReasonFailed
				if rg.pods[0].Annotations[podcontract.RestoreFromAnnotation] != "" {
					want = podcontract.RestoreReasonIncompatible
				}
				assert.Equal(t, want, got.Reason)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled,
					h.condition(pod.Name, podcontract.GroupRestoreFailedCondition).Reason)
			} else {
				assert.Empty(t, h.stops.list())
				if tc.released {
					require.NotNil(t, h.condition(pod.Name, podcontract.RestoredCondition))
					assert.Equal(t, podcontract.RestoreReasonInProgress, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
				} else {
					assert.Nil(t, h.condition(pod.Name, podcontract.RestoredCondition))
				}
			}
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestFailedAttemptPreservesAPersistedTerminalReport(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	pod.Finalizers = []string{restorePodFinalizer}
	original := corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonIncompatible, Message: "the destination GPU type cannot restore the snapshot"}
	setPodCondition(&pod.Status, original)
	failRestoreAttempt(rg)
	t.Log("Deliver the group failure after the member has a terminal report")
	h := newRestoreHarness(t, rg)

	h.step()
	assert.False(t, h.reconcile(pod))

	live := h.live(pod)
	require.NotNil(t, findRestoredCondition(live))
	assert.Equal(t, original.Reason, findRestoredCondition(live).Reason)
	assert.Equal(t, original.Message, findRestoredCondition(live).Message)
	assert.NotContains(t, live.Finalizers, restorePodFinalizer)
	for _, action := range h.pods.Actions() {
		assert.NotEqual(t, "status", action.GetSubresource(), "do not write the terminal status again")
	}
	assert.Empty(t, h.stops.list())
	assert.Empty(t, h.markers.written)
}

// See SNEP-324, Group restore.
func TestUnclaimedGroupRestoreKeepsATerminalRefusal(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	delete(pod.Labels, "member")
	t.Log("Reconcile an unclaimed Pod after the declaration was refused")
	h := newRestoreHarness(t, rg)

	h.step()
	assert.False(t, h.reconcile(pod))
	refused := h.condition(pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, refused)
	require.Equal(t, podcontract.RestoreReasonIncompatible, refused.Reason)

	live := h.live(pod)
	live.Labels["member"] = "leader"
	_, err := h.pods.CoreV1().Pods(pod.Namespace).Update(t.Context(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, refused, h.condition(pod.Name, podcontract.RestoredCondition))
}

// See SNEP-324, Failure handling and recovery.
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
			t.Log("Clean up a failed attempt after its unpinned proxy already exited")
			h := newRestoreHarness(t, rg)
			h.runtime.resolveContainerPIDs = nil
			h.runtime.resolveContainerPID = 0
			if released {
				h.markers.release(t, string(pod.UID), status.Name, restoreGroupUID)
			}

			h.step()
			assert.False(t, h.reconcile(pod))
			assert.Empty(t, h.stops.list())
			groupFailure := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
			if released {
				assert.Nil(t, groupFailure, "the release proof wins over the proxy's exit")
				assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			} else {
				assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				require.NotNil(t, groupFailure)
				assert.Equal(t, session.ReasonCancelled, groupFailure.Reason)
			}
		})
	}
}

// TestCleanupAndRecoveryCheckNRIForAReplacement covers SNEP-324's
// Failure handling for a changed restore destination.
func TestCleanupAndRecoveryCheckNRIForAReplacement(t *testing.T) {
	type replacementPoint uint8
	const (
		unchanged replacementPoint = iota
		beforeChecks
		volumeRead
		claimRead
		uidLookup
		hostRead
		planNotification
		sendNotification
	)
	for _, tc := range []struct {
		name          string
		replaceAt     replacementPoint
		failedAttempt bool
		releaseProof  bool
	}{
		{name: "failed attempt cleanup/replacement already known", replaceAt: beforeChecks, failedAttempt: true, releaseProof: true},
		{name: "failed attempt cleanup/replacement observed during release read", replaceAt: volumeRead, failedAttempt: true, releaseProof: true},
		{name: "failed attempt cleanup/replacement observed during unreleased read", replaceAt: volumeRead, failedAttempt: true},
		{name: "failed attempt cleanup/replacement observed during the live claim read", replaceAt: claimRead, failedAttempt: true},
		{name: "failed attempt cleanup/replacement observed during host volume read", replaceAt: hostRead, failedAttempt: true},
		{name: "failed attempt cleanup/NRI reports the pin", failedAttempt: true},
		{name: "restart recovery/replacement already known", replaceAt: beforeChecks, releaseProof: true},
		{name: "restart recovery/replacement observed during release read", replaceAt: volumeRead, releaseProof: true},
		{name: "restart recovery/replacement observed during unreleased read", replaceAt: volumeRead},
		{name: "restart recovery/replacement observed during the Pod UID lookup", replaceAt: uidLookup},
		{name: "restart recovery/replacement observed during host volume read", replaceAt: hostRead},
		{name: "restart recovery/replacement observed while planning post-restore", replaceAt: planNotification, releaseProof: true},
		{name: "restart recovery/replacement observed before the success report", replaceAt: sendNotification, releaseProof: true},
		{name: "restart recovery/NRI reports the pin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			if tc.failedAttempt {
				failRestoreAttempt(rg)
			}
			if tc.replaceAt == sendNotification {
				withPostRestore(rg, intstr.FromInt32(8000))
			}
			t.Log("Report the original container to NRI, then exercise the identity change at the selected step")
			h := newRestoreHarness(t, rg)
			pinned := snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID)
			replacement := func() { h.observeStart(pod, "engine", "new-engine") }
			if tc.releaseProof {
				h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
			}
			readVolume := false
			h.markers.read = func(podUID, container, name string) ([]byte, error) {
				readVolume = true
				if tc.replaceAt == volumeRead {
					replacement()
				}
				return h.markers.PodControlVolumes.Read(podUID, container, name)
			}
			if tc.replaceAt == claimRead {
				h.prependPodReactor("get", func(clientgotesting.Action) (bool, runtime.Object, error) {
					if readVolume {
						replacement()
					}
					return false, nil, nil
				})
			}
			if tc.replaceAt == uidLookup {
				h.beforePodUID(replacement)
			}
			if tc.replaceAt == hostRead {
				h.runtime.resolveContainerPID = 0
				h.runtime.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
					return runtimeapi.ContainerState_CONTAINER_EXITED, nil
				}
				h.markers.read = func(string, string, string) ([]byte, error) {
					replacement()
					return nil, nil
				}
			}
			if tc.replaceAt == planNotification {
				h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
						replacement()
					}
					return nil
				}))
			}
			if tc.replaceAt == sendNotification {
				h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
					replacement()
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				})}
			}
			hostWrites := 0
			h.markers.write = func(_ context.Context, podUID, container, name string, data []byte) error {
				hostWrites++
				return h.markers.PodControlVolumes.Write(t.Context(), podUID, container, name, data)
			}

			h.step()
			h.observeStart(pod, "engine", pinned)
			if tc.replaceAt == beforeChecks {
				replacement()
			}
			assert.False(t, h.reconcile(pod))

			got := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, got)
			assert.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
			t.Log("Check the report, marker and exact-container stop against the release proof")
			if tc.releaseProof {
				assert.Zero(t, hostWrites)
				assert.Empty(t, h.markers.written)
			} else {
				assert.Equal(t, 1, hostWrites)
				assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			}
			if tc.replaceAt == unchanged {
				assert.Equal(t, []string{firstDestination}, h.stops.list())
			} else {
				assert.Contains(t, got.Message, "NRI saw")
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// See SNEP-324, Group restore.
func TestFormedAttemptEndsClaimedPodOutsideMembership(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := groupTarget(t, "duplicate", "10.1.0.9")
	rg.pods = append(rg.pods, pod)
	rg.restore.Status.Pods = append(rg.restore.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
		Name: pod.Name, UID: pod.UID, MemberID: "leader", Claimed: true,
		ContainerMappings: rg.restore.Status.Members[0].ContainerMappings,
	})
	t.Log("Deliver formation to an extra claimed Pod outside the fixed member set")
	h := newRestoreHarness(t, rg)
	h.step()
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, []string{"duplicate-engine"}, h.stops.list())
	assert.Equal(t, podcontract.RestoreReasonFailed, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDuplicateMember,
		h.condition(pod.Name, podcontract.GroupRestoreFailedCondition).Reason)
}

// TestClaimedGroupRestoreWaitsForFormation checks a claimed member whose
// unformed attempt is already in the informer.
// See SNEP-324, Group restore.
func TestClaimedGroupRestoreWaitsForFormation(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	pod := rg.pods[0]
	t.Log("Create a claimed, scheduled Pod before the attempt forms")
	h := newRestoreHarness(t, rg)

	t.Log("The scheduled and claimed Pod waits for its cached attempt to form")
	h.step()
	assert.False(t, h.reconcile(pod))
	condition := findRestoredCondition(h.live(pod))
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, condition.Reason)
	assert.Empty(t, h.stops.list())
}

// TestGroupRestoreChangesItsWaitAfterClaim checks the transition before any
// runtime pins exist and the watch-driven wait after the report lands.
func TestGroupRestoreChangesItsWaitAfterClaim(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	pod := rg.pods[0]
	claim := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	h := newRestoreHarness(t, rg)
	h.step()

	t.Log("Report the wait for the claim")
	require.False(t, h.reconcile(pod))
	unclaimed := h.live(pod)
	require.Equal(t, waitingForGroupClaim, findRestoredCondition(unclaimed).Message)

	t.Log("After the claim, report the wait for formation instead")
	unclaimed.Annotations[podcontract.RestoreGroupUIDAnnotation] = claim
	h.apply(unclaimed)
	h.observed(pod, func(p *corev1.Pod) bool {
		return p.Annotations[podcontract.RestoreGroupUIDAnnotation] == claim
	})
	require.False(t, h.reconcile(pod))
	formedWait := findRestoredCondition(h.live(pod))
	require.NotNil(t, formedWait)
	require.Equal(t, waitingForGroupPin(nil), formedWait.Message)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, formedWait.Reason)

	t.Log("An unchanged wait needs no further write")
	h.observed(pod, func(p *corev1.Pod) bool {
		report := findRestoredCondition(p)
		return report != nil && report.Message == formedWait.Message
	})
	h.pods.ClearActions()
	require.False(t, h.reconcile(pod))
	assert.NotContains(t, podActionVerbs(h.pods), "patch")
}

// See SNEP-324, Failure handling and recovery.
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
			t.Log("Process a claimed Pod while the informer has no attempt")
			h := newRestoreHarness(t, rg)
			require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
			if tc.listError {
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return errors.New("API unavailable")
					},
				}))
			}
			if tc.otherMarker {
				h.markers.release(t, string(pod.UID), "engine", "some-other-attempt")
			} else if tc.released {
				h.markers.release(t, string(pod.UID), "engine", restoreGroupUID)
			}

			if tc.live {
				deliver := h.holdSnapshotUpdates()
				defer deliver()
				h.step()
				replacement := rg.restore.DeepCopy()
				replacement.ResourceVersion = ""
				require.NoError(t, h.snapshots.Create(t.Context(), replacement))
			} else {
				h.step()
			}
			assert.Equal(t, tc.listError || tc.ambiguous, h.reconcile(pod))
			got := h.condition(pod.Name, podcontract.RestoredCondition)
			switch {
			case tc.wantEnd:
				assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
				require.NotNil(t, got)
				assert.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
			case tc.live || tc.released:
				assert.Empty(t, h.stops.list())
				require.NotNil(t, got)
				want := podcontract.RestoreReasonGroupPending
				if tc.released {
					want = podcontract.RestoreReasonInProgress
				}
				assert.Equal(t, want, got.Reason)
			case tc.ambiguous:
				assert.Empty(t, h.stops.list())
				assert.Nil(t, got)
			default:
				assert.Empty(t, h.stops.list())
				assert.Nil(t, got)
			}
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestReleasedGroupDestinationWithNoMember(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		attemptGone, newerStart, newerSuccess bool
		successOnConflict                     bool
		wantReason                            string
	}{
		{name: "an extra Pod of a formed attempt", wantReason: podcontract.RestoreReasonInProgress},
		{name: "a deleted attempt", attemptGone: true, wantReason: podcontract.RestoreReasonInProgress},
		{name: "the cache has not seen the start", attemptGone: true, newerStart: true, wantReason: podcontract.RestoreReasonInProgress},
		{name: "the cache has not seen the success", attemptGone: true, newerSuccess: true, wantReason: podcontract.RestoreReasonSucceeded},
		{name: "success lands during the pending apply", attemptGone: true, successOnConflict: true, wantReason: podcontract.RestoreReasonSucceeded},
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
			t.Log("Observe a durable release while the informer can still have older Pod state")
			rg.pods[0] = cached
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			if tc.attemptGone {
				require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
			}

			writes := 0
			if tc.successOnConflict {
				resource := corev1.SchemeGroupVersion.WithResource("pods")
				h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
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
					require.NoError(t, h.pods.Tracker().Update(resource, current, pod.Namespace))
					return true, nil, apierrors.NewConflict(resource.GroupResource(), pod.Name, errors.New("success landed"))
				})
			}

			if tc.newerStart || tc.newerSuccess {
				deliver := h.holdPodUpdates()
				defer deliver()
				h.step()
				h.apply(pod)
			} else {
				h.step()
			}
			assert.False(t, h.reconcile(pod))
			restored := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.wantReason, restored.Reason)
			if tc.wantReason == podcontract.RestoreReasonInProgress {
				assert.Contains(t, restored.Message, "post-restore settings are unavailable")
			}
			if tc.successOnConflict {
				assert.Equal(t, 1, writes, "the retry preserves the recorded success")
			}
			assert.Empty(t, h.stops.list())
			assert.Empty(t, h.markers.written)
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestReleasedGroupDestinationSurvivesRuntimeLookupFailure(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	t.Log("Recover a released Pod whose runtime container lookup fails")
	h := newRestoreHarness(t, rg)
	h.runtime.resolveContainerPID = 0
	h.runtime.podUID = "host-pod-uid"
	h.markers.release(t, "host-pod-uid", "engine", restoreGroupUID)

	h.markers.write = func(context.Context, string, string, string, []byte) error {
		t.Fatal("a released destination must not get a failure marker")
		return nil
	}

	h.step()
	assert.False(t, h.reconcile(rg.pods[0]))
	assert.Empty(t, h.stops.list())
	assert.Equal(t, podcontract.RestoreReasonInProgress, h.condition(rg.pods[0].Name, podcontract.RestoredCondition).Reason)
}

// See SNEP-324, Failure handling and recovery.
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
			t.Log("Reconcile a completed Pod after its destination exits")
			h := newRestoreHarness(t, rg)
			h.runtime.resolveContainerPID = 0
			h.markers.release(t, string(pod.UID), "engine", restoreGroupUID)

			h.markers.write = func(context.Context, string, string, string, []byte) error {
				t.Fatal("a released destination must not get a failure marker")
				return nil
			}

			h.step()
			assert.False(t, h.reconcile(pod))
			assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
			assert.Nil(t, h.condition(pod.Name, podcontract.GroupRestoreFailedCondition))
			assert.Empty(t, h.stops.list())
		})
	}
}

// TestGroupDestinationThatStartsAfterItsRestoreEndedIsEnded covers a member
// container that starts again after the Pod's group restore ended. Nothing
// restores it again, so restore-failed makes its proxy exit.
func TestGroupDestinationThatStartsAfterItsRestoreEndedIsEnded(t *testing.T) {
	const againPID = 9
	for _, tc := range []struct {
		name      string
		finalizer bool
		waiting   bool
		seed      string
		lookupErr bool
		exited    bool
		wantEnded bool
		wantRetry bool
	}{
		{name: "the container has no result", wantEnded: true},
		{name: "the finalizer is still present", finalizer: true, wantEnded: true},
		{name: "the restored container", seed: podcontract.RestoreCompleteFile},
		{name: "the container already has a failure", seed: podcontract.RestoreFailedFile},
		{name: "the container is not running", waiting: true},
		{name: "the runtime lookup fails", lookupErr: true, wantRetry: true},
		{name: "the container exited before the lookup", lookupErr: true, exited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			findRestoredCondition(pod).Status = corev1.ConditionTrue
			findRestoredCondition(pod).Reason = podcontract.RestoreReasonSucceeded
			if tc.finalizer {
				pod.Finalizers = []string{restorePodFinalizer}
			}
			status := &pod.Status.ContainerStatuses[0]
			status.ContainerID = "containerd://target-0-again"
			status.RestartCount = 1
			if tc.waiting {
				status.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
			}
			h := newRestoreHarness(t, rg)
			h.runtime.resolveContainerPIDs = map[string]int{"target-0-again": againPID}
			if tc.lookupErr {
				h.runtime.resolveContainerFn = func(context.Context, string) (int, *specs.Spec, error) {
					return 0, nil, errors.New("container not found")
				}
			}
			if tc.exited {
				h.runtime.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
					return runtimeapi.ContainerState_CONTAINER_EXITED, nil
				}
			}
			if tc.seed != "" {
				h.results.seed(againPID, tc.seed, "seeded")
			}

			t.Log("Reconcile the Pod after its destination starts again")
			h.step()
			assert.Equal(t, tc.wantRetry, h.reconcile(pod))
			if tc.wantEnded {
				assert.Equal(t, []string{fmt.Sprintf("%d/%s", againPID, podcontract.RestoreFailedFile)}, h.results.writes())
				assert.Equal(t, string(restoreFailedSentinelContents), h.results.get(againPID, podcontract.RestoreFailedFile))
			} else {
				assert.Empty(t, h.results.writes())
			}
			if tc.finalizer {
				assert.NotContains(t, h.live(pod).Finalizers, restorePodFinalizer)
			}
			assert.Empty(t, h.stops.list())
			assert.Empty(t, h.markers.written, "the volume keeps the restore's own result")
			assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestEndingGroupDestinationRechecksClaimAfterReadingReleaseProof(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	t.Log("Change the Pod claim during the read of its release marker")
	h := newRestoreHarness(t, rg)
	pod := rg.pods[0]
	h.markers.read = func(string, string, string) ([]byte, error) {
		modified := pod.DeepCopy()
		modified.Annotations[podcontract.RestoreGroupUIDAnnotation] = "new-attempt"
		_, err := h.pods.CoreV1().Pods(pod.Namespace).Update(t.Context(), modified, metav1.UpdateOptions{})
		return nil, err
	}

	h.step()
	assert.False(t, h.reconcile(pod))
	assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Empty(t, h.stops.list())
	assert.Nil(t, h.condition(pod.Name, podcontract.RestoredCondition))
}

// See SNEP-324, Failure handling and recovery.
func TestEndingGroupDestinationRetriesWhenTheContainerChanges(t *testing.T) {
	rg := newRestoreGroup(t)
	rg.unform()
	failRestoreAttempt(rg)
	t.Log("Replace the unpinned container during cleanup and retry with a fresh observation")
	h := newRestoreHarness(t, rg)
	pod := rg.pods[0]
	h.markers.read = func(string, string, string) ([]byte, error) {
		restarted := pod.DeepCopy()
		restarted.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		_, err := h.pods.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), restarted, metav1.UpdateOptions{})
		return nil, err
	}

	h.step()
	assert.True(t, h.reconcile(pod))
	assert.Empty(t, h.stops.list())
	assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Nil(t, h.condition(pod.Name, podcontract.RestoredCondition))

	t.Log("Observe the replacement consistently on the next pass and stop that unpinned destination")
	h.markers.read = nil
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, []string{"replacement"}, h.stops.list())
}

// TestGroupRestoreRejectsReleaseProofFromAPredecessor covers a live kubelet
// status change during a read of the Pod's shared completion marker.
// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreRejectsReleaseProofFromAPredecessor(t *testing.T) {
	for name, failed := range map[string]bool{"failed attempt cleanup": true, "started member recovery": false} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			if failed {
				failRestoreAttempt(rg)
			}
			t.Log("Change the live container while reading a stale release marker")
			h := newRestoreHarness(t, rg)
			h.markers.read = func(uid, container, name string) ([]byte, error) {
				assert.Equal(t, string(pod.UID), uid)
				assert.Equal(t, "engine", container)
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				live := pod.DeepCopy()
				live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				if _, err := h.pods.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
					return nil, err
				}
				return podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID, ContainerID: firstDestination}), nil
			}

			h.step()
			require.False(t, h.reconcile(pod))
			got := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, got)
			require.Equal(t, podcontract.RestoreReasonFailed, got.Reason)
			require.Contains(t, got.Message, "replaced")
			require.Empty(t, h.stops.list())
			require.Empty(t, h.markers.written)
		})
	}
}

// TestPinnedGroupRestoreStopsOnlyItsOriginalContainer covers a replacement
// after the agent has verified the Pod and the release marker.
// See SNEP-324, Failure handling and recovery.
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
			t.Log("Change the pinned container after checking its Pod and release marker")
			h := newRestoreHarness(t, rg)
			h.runtime.podUID = "verified-host-uid"
			mountTestRestoreVolume(t, h.volumes, "verified-host-uid")
			h.markers.read = func(uid, destination, name string) ([]byte, error) {
				assert.Equal(t, "verified-host-uid", uid)
				assert.Equal(t, "engine", destination)
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				return nil, nil
			}
			h.markers.write = func(_ context.Context, uid, destination, name string, data []byte) error {
				live := pod.DeepCopy()
				live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				if _, err := h.pods.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
					return err
				}
				return h.markers.PodControlVolumes.Write(t.Context(), uid, destination, name, data)
			}

			h.step()
			require.False(t, h.reconcile(pod))
			require.Empty(t, h.stops.list(), "the second ownership check declines the stop")
			require.NotEmpty(t, h.markers.get("verified-host-uid/engine/"+podcontract.RestoreFailedFile))
		})
	}
}

// See SNEP-324, Failure handling and recovery.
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
	t.Log("Wait for the runtime to identify the unpinned destination during cleanup")
	h := newRestoreHarness(t, rg)
	h.runtime.resolveContainerPID = 0

	h.step()
	assert.True(t, h.reconcile(pod))
	assert.Empty(t, h.stops.list())
	assert.Nil(t, h.condition(pod.Name, podcontract.RestoredCondition))

	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()},
	}
	pod.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
	_, err := h.pods.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	h.runtime.resolveContainerPID = 7

	assert.False(t, h.reconcile(pod))
	assert.Equal(t, []string{"replacement"}, h.stops.list())

}

// TestGroupRestoreWhenCoordinatorRefusedSession covers admission to a
// session the coordinator ended before the agent connected.
// See SNEP-324, Session semantics.
func TestGroupRestoreWhenCoordinatorRefusedSession(t *testing.T) {
	rg := newRestoreGroup(t)
	srv := ensureSession(t, restoreGroupUID, captureMemberIDs, refuseTwoMemberSession)
	executor := &memberRestore{}
	t.Log("Join an attempt that already ended with Refused")
	h := newRestoreHarness(t, rg, withCoordinator(srv))
	h.setup().restore = executor.fn

	h.step()
	assert.False(t, h.reconcile(rg.pods[0]))

	name := rg.pods[0].Name
	failed := h.condition(name, podcontract.GroupRestoreFailedCondition)
	require.NotNil(t, failed)
	assert.Equal(t, corev1.ConditionTrue, failed.Status)
	assert.Equal(t, session.ReasonRefused, failed.Reason)
	assert.Contains(t, failed.Message, "publish the admission")
	assert.Nil(t, h.condition(name, podcontract.RestoreStartedCondition))
	assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
}

// TestGroupRestoreWhenCoordinatorLost exercises the reason the server
// publishes when an old member observes a restarted coordinator.
// See SNEP-324, Session semantics.
func TestGroupRestoreWhenCoordinatorLost(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	srv := coordinatortest.Start(t)
	spec := server.Spec{UID: restoreGroupUID, Deadline: time.Now().Add(time.Hour)}
	for rank, id := range captureMemberIDs {
		spec.Members = append(spec.Members, session.Member{ID: id, Rank: rank})
	}
	require.NoError(t, srv.EnsureEnded(t.Context(), spec, session.ReasonCoordinatorLost))

	restorer := &memberRestore{}
	t.Log("Join an attempt that already ended with CoordinatorLost")
	h := newRestoreHarness(t, rg, withCoordinator(srv))
	h.setup().restore = restorer.fn
	t.Log("The agent joins the terminal coordinator session and ends the unreleased destination")
	h.step()
	assert.False(t, h.reconcile(pod))

	failed := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
	require.NotNil(t, failed)
	assert.Equal(t, session.ReasonCoordinatorLost, failed.Reason)
	assert.Nil(t, h.condition(pod.Name, podcontract.RestoreStartedCondition))
	assert.Empty(t, restorer.steps())
	assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Equal(t, []string{firstDestination}, h.stops.list())
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreReasons(t *testing.T) {
	t.Run("a member that fails because the attempt ended reports the attempt's reason", func(t *testing.T) {
		rg := newRestoreGroup(t)
		t.Log("Drive both members through the SNEP restore session")
		h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
		executorFake := &memberRestore{pods: h.pods, refuse: map[string]bool{"worker": true}}
		h.setup().restore = executorFake.fn

		h.step()
		h.reconcileTargets(rg.pods)

		leaderRestored := h.condition("target-0", podcontract.RestoredCondition)
		assert.Equal(t, podcontract.RestoreReasonFailed, leaderRestored.Reason)
		groupFailed := h.condition("target-0", podcontract.GroupRestoreFailedCondition)
		require.NotNil(t, groupFailed, "the attempt's reason goes on GroupRestoreFailed")
		assert.Equal(t, "Refused", groupFailed.Reason)
		assert.Equal(t, leaderRestored.Message, groupFailed.Message, "written in the same report as Restored")

		workerRestored := h.condition("target-1", podcontract.RestoredCondition)
		assert.Equal(t, podcontract.RestoreReasonFailed, workerRestored.Reason)
		assert.Nil(t, h.condition("target-1", podcontract.GroupRestoreFailedCondition),
			"a member that fails on its own leaves GroupRestoreFailed unset")
		for _, pod := range rg.pods {
			assert.Nil(t, h.condition(pod.Name, podcontract.RestoreStartedCondition))
		}
		assert.ElementsMatch(t, []string{"target-0-engine", "target-1-engine"}, h.stops.list(), "both unreleased destinations end")
	})

}

// See SNEP-324, Group restore.
func TestGroupRestoreReportsEveryPreflightFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		// target returns the Pod to serve, which it adds to rg's Pods.
		target func(*testing.T, *restoreGroup) *corev1.Pod
		want   string
	}{
		"a claimed Pod that its PodGroupRestore has no target for": {
			target: func(t *testing.T, rg *restoreGroup) *corev1.Pod {
				pod := groupTarget(t, "stranger", "10.1.0.9")
				rg.pods = append(rg.pods, pod)
				rg.restore.Status.Pods = append(rg.restore.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
					Name: pod.Name, UID: pod.UID, MemberID: "leader", Claimed: true,
					ContainerMappings: rg.restore.Status.Pods[0].ContainerMappings,
				})
				return pod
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
			t.Log("Attempt restore with the selected invalid preflight input")
			h := newRestoreHarness(t, rg)
			h.setup().restore = restoreFn.fn

			h.step()
			assert.False(t, h.reconcile(pod))

			restored := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored, "the failure is reported on the Pod, as every preflight failure is")
			assert.Equal(t, corev1.ConditionFalse, restored.Status)
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			assert.Contains(t, restored.Message, tc.want)
			assert.Empty(t, restoreFn.steps())
			assert.Zero(t, h.joins.Load())
		})
	}
}

// failReads makes w's reads of one kind fail with the error that fail
// returns for it, while fail returns one.
func failReads(w *NodeController, fail func(client.Object) error) {
	w.client = withFailedReads(w.client.(client.WithWatch), fail)
}

func withFailedReads(reader client.WithWatch, fail func(client.Object) error) client.WithWatch {
	return interceptor.NewClient(reader, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := fail(obj); err != nil {
				return err
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreWaitsOutATransientRead(t *testing.T) {
	rg := newRestoreGroup(t)
	t.Log("Drive both members through the SNEP restore session")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	executorFake := &memberRestore{pods: h.pods}
	h.setup().restore = executorFake.fn
	var failing atomic.Value
	failing.Store("")
	h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
		switch obj.(type) {
		case *snapshotv1alpha1.PodGroupSnapshotContent:
			switch failing.Load() {
			case "throttled group content":
				return apierrors.NewTooManyRequests("the API server is throttling", 1)
			case "unavailable group content":
				return apierrors.NewServiceUnavailable("the API server is unavailable")
			}
		case *snapshotv1alpha1.PodSnapshotContent:
			if failing.Load() == "PodSnapshotContent" {
				return apierrors.NewServerTimeout(schema.GroupResource{Group: "nvidia.com", Resource: "podsnapshotcontents"}, "get", 1)
			}
		}
		return nil
	}))

	h.step()
	t.Log("Two errors reading the same content share one pending diagnostic")
	pod := rg.pods[0]
	failing.Store("throttled group content")
	h.pods.ClearActions()
	assert.True(t, h.reconcile(pod))
	first := h.condition(pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, first)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, first.Reason)
	assert.Contains(t, first.Message, "Unable to read PodGroupSnapshotContent captured-pair; retrying")
	assert.Equal(t, 1, countPodWrites(h.pods))
	h.observed(pod, func(cached *corev1.Pod) bool {
		c := findRestoredCondition(cached)
		return c != nil && c.Message == first.Message
	})

	failing.Store("unavailable group content")
	h.pods.ClearActions()
	assert.True(t, h.reconcile(pod))
	assert.Equal(t, first.Message, h.condition(pod.Name, podcontract.RestoredCondition).Message)
	assert.Zero(t, countPodWrites(h.pods))

	t.Log("A member content read failure also retries")
	failing.Store("PodSnapshotContent")
	assert.True(t, h.reconcile(pod))
	restored := h.condition(pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, restored.Reason)
	assert.Contains(t, restored.Message, "Unable to read PodSnapshotContent content-leader; retrying")
	assert.Nil(t, h.condition(pod.Name, podcontract.GroupRestoreFailedCondition))

	assert.Empty(t, executorFake.steps())

	// Nothing was refused: once the reads succeed, both members restore.
	failing.Store("")
	assert.Equal(t, []bool{false, false}, h.reconcileTargets(rg.pods))

	for _, pod := range rg.pods {
		assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
	}
	assert.Empty(t, h.stops.list())
}

// See SNEP-324, Group restore.
func TestGroupRestoreFailsWhenItsContentIsGone(t *testing.T) {
	for kind, gone := range map[string]func(client.Object) bool{
		"PodGroupSnapshotContent": func(obj client.Object) bool { _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); return ok },
		"PodSnapshotContent":      func(obj client.Object) bool { _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); return ok },
	} {
		t.Run(kind, func(t *testing.T) {
			rg := newRestoreGroup(t)
			restoreFn := &memberRestore{}
			t.Log("Try to read the original artifact after it disappears")
			h := newRestoreHarness(t, rg)
			h.setup().restore = restoreFn.fn
			h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
				if gone(obj) {
					return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com"}, obj.GetName())
				}
				return nil
			}))

			h.step()
			assert.False(t, h.reconcile(rg.pods[0]))

			restored := h.condition("target-0", podcontract.RestoredCondition)
			assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
			assert.Contains(t, restored.Message, "is gone")
			assert.Empty(t, restoreFn.steps())
			assert.Zero(t, h.joins.Load(), "a snapshot that is gone fails the member on its Pod only")
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreThatCannotRecordItsStartFailsTheAttempt(t *testing.T) {
	rg := newRestoreGroup(t)
	t.Log("Drive both members through the SNEP restore session")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	executorFake := &memberRestore{pods: h.pods}
	h.setup().restore = executorFake.fn
	h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetName() == "target-1" && strings.Contains(string(patch.GetPatch()), podcontract.RestoreStartedCondition) {
			return true, nil, errors.New("the API server is unavailable")
		}
		return false, nil, nil
	})

	h.step()
	h.reconcileTargets(rg.pods)

	assert.Nil(t, h.condition("target-1", podcontract.RestoreStartedCondition))
	assert.Equal(t, podcontract.RestoreReasonFailed, h.condition("target-1", podcontract.RestoredCondition).Reason)
	assert.Nil(t, h.condition("target-1", podcontract.GroupRestoreFailedCondition), "its own failure")

	assert.Equal(t, podcontract.RestoreReasonFailed, h.condition("target-0", podcontract.RestoredCondition).Reason)
	assert.Equal(t, session.ReasonMemberFailed, h.condition("target-0", podcontract.GroupRestoreFailedCondition).Reason,
		"the leader reports the attempt's reason")
	assert.NotContains(t, executorFake.steps(), "leader released")

	assert.ElementsMatch(t, []string{"target-0-engine", "target-1-engine"}, h.stops.list())
	for _, pod := range rg.pods {
		assert.NotEmpty(t, h.markers.get(string(pod.UID)+"/engine/"+podcontract.RestoreFailedFile))
	}
}

// See SNEP-411, Restore and release.
func TestGroupPostRestorePanicDoesNotRunPreReleaseCleanup(t *testing.T) {
	rg := newRestoreGroup(t)
	withPostRestore(rg, intstr.FromInt32(8000))
	t.Log("Drive both members through the SNEP restore session")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	restore := &memberRestore{pods: h.pods}
	h.setup().restore = restore.fn
	h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		panic("post-restore action panicked")
	})}

	h.step()
	h.reconcileTargets(rg.pods)

	assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreCompleteFile))
	assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
	assert.Empty(t, h.stops.list())
	restored := h.condition(rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Positive(t, h.restoreRetries(rg.pods[0]))
	assert.Equal(t, podcontract.RestoreReasonInProgress, restored.Reason)
}

// TestGroupPostRestoreRecoveryRetriesAfterAPanic covers
// the same post-release failure path after an agent restart.
// See SNEP-411, Restore and release.
func TestGroupPostRestoreRecoveryRetriesAfterAPanic(t *testing.T) {
	rg := newRestoreGroup(t)
	withPostRestore(rg, intstr.FromInt32(8000))
	markStarted(rg.pods[0])
	t.Log("Panic on the notification and reconcile the released destination again")
	h := newRestoreHarness(t, rg)
	h.setup().restore = (&memberRestore{}).fn
	h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
	h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		panic("post-restore action panicked")
	})}

	h.step()
	require.NotPanics(t, func() { assert.True(t, h.reconcile(rg.pods[0])) })

	restored := h.condition(rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonInProgress, restored.Reason)
	assert.Positive(t, h.restoreRetries(rg.pods[0]))
	assert.Empty(t, h.stops.list())
	assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
}

// See SNEP-324, Deadlines.
func TestGroupRestoreIsBoundByTheGroupsDeadlineOnly(t *testing.T) {
	rg := newRestoreGroup(t)
	var deadline time.Time
	t.Log("Restore a member with a standalone timeout shorter than the group deadline")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		deadline, _ = ctx.Deadline()
		return executor.RestoreResult{}, errors.New("stop once the deadline is read")
	}
	h.configureAgent().Restore.TimeoutSeconds = 60
	h.step()
	h.reconcile(rg.pods[0])
	assert.WithinDuration(t, rg.restore.Status.FormedTime.Add(600*time.Second), deadline, time.Second,
		"restore.timeoutSeconds does not bound a member, so it fails as the group does")
}

// See SNEP-324, Session semantics.
func TestGroupRestoreStopsDiscoveringTheCoordinatorWhenItsAttemptFails(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	t.Log("Watch a real attempt transition while the member waits for its coordinator")
	h := newRestoreHarness(t, rg)
	h.setup().sessionConfig = func(ctx context.Context, _, _ string, node group.SessionNode) (coordinator.Config, error) {
		before, err := node.Node(ctx)
		require.NoError(t, err)
		require.Equal(t, testNodeName, before)
		failRestoreAttempt(rg)
		h.apply(rg.restore)
		h.observedAttempt(rg.restore, func(current *snapshotv1alpha1.PodGroupRestore) bool {
			return meta.IsStatusConditionTrue(current.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		})
		_, err = node.Node(ctx)
		require.ErrorIs(t, err, group.ErrNoAttempt)
		return coordinator.Config{}, err
	}

	h.step()
	assert.True(t, h.reconcile(pod), "stop waiting and queue cleanup")
	assert.Empty(t, h.stops.list())
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled,
		h.condition(pod.Name, podcontract.GroupRestoreFailedCondition).Reason)
}

// See SNEP-324, Failure handling and recovery.
func TestRestoreSessionNodeUsesTheCurrentAttempt(t *testing.T) {
	t.Log("Publish rank zero's pin after the local member entered coordinator discovery")
	rg := newRestoreGroup(t)
	rg.restore.Status.Members[0].NodeName = ""
	pod := rg.pods[1]
	h := newRestoreHarness(t, rg)
	h.setup().sessionConfig = func(ctx context.Context, _, _ string, node group.SessionNode) (coordinator.Config, error) {
		before, err := node.Node(ctx)
		require.NoError(t, err)
		assert.Empty(t, before)
		rg.restore.Status.Members[0].NodeName = testNodeName
		h.apply(rg.restore)
		h.observedAttempt(rg.restore, func(current *snapshotv1alpha1.PodGroupRestore) bool {
			return current.Status.Members[0].NodeName == testNodeName
		})
		placement, err := node.Node(ctx)
		require.NoError(t, err)
		assert.Equal(t, testNodeName, placement)
		return coordinator.Config{}, errors.New("stop after reading the new placement")
	}
	h.step()
	h.reconcile(pod)
	require.EqualValues(t, 1, h.joins.Load())
}

// See SNEP-324, Group restore.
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
			mounted := false
			t.Log("Report the replacement to NRI at the selected start-write boundary")
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				if !tc.conflict {
					h.observeStart(pod, "engine", "replacement")
				}
				if err := req.RecordMemberStarted(ctx); err != nil {
					return executor.RestoreResult{}, err
				}
				mounted = true
				return executor.RestoreResult{RestoredPID: 42}, nil
			}

			if tc.conflict {
				h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
					patch := action.(clientgotesting.PatchAction)
					if !strings.Contains(string(patch.GetPatch()), string(podcontract.RestoreStartedCondition)) {
						return false, nil, nil
					}
					h.observeStart(pod, "engine", "replacement")
					return true, nil, apierrors.NewConflict(corev1.Resource("pods"), pod.Name, errors.New("status changed"))
				})
			}

			h.step()
			assert.False(t, h.reconcile(pod))
			assert.False(t, mounted)
			assert.Nil(t, h.condition(pod.Name, podcontract.RestoreStartedCondition))
			failed := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, failed)
			assert.Equal(t, podcontract.RestoreReasonFailed, failed.Reason)
			assert.Contains(t, failed.Message, "NRI saw")
			assert.Empty(t, h.stops.list())
			assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreStopsWhenTheContainerChangesBetweenStartReports(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	restoring := false
	t.Log("Replace the pinned container during the first progress status write")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		if err := req.RecordMemberStarted(ctx); err != nil {
			return executor.RestoreResult{}, err
		}
		restoring = true
		return executor.RestoreResult{RestoredPID: 42}, nil
	}
	resource := corev1.SchemeGroupVersion.WithResource("pods")
	h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if !strings.Contains(string(patch.GetPatch()), podcontract.RestoreReasonInProgress) {
			return false, nil, nil
		}
		obj, err := h.pods.Tracker().Get(resource, pod.Namespace, pod.Name)
		require.NoError(t, err)
		current := obj.(*corev1.Pod)
		require.True(t, restoreStarted(current))
		current.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		require.NoError(t, h.pods.Tracker().Update(resource, current, pod.Namespace))
		return true, nil, apierrors.NewConflict(resource.GroupResource(), pod.Name, errors.New("container changed"))
	})

	h.step()
	assert.False(t, h.reconcile(pod))
	assert.False(t, restoring)
	restored := h.condition(pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "pinned restore container was replaced")

	t.Log("Deliver the failed attempt, then check that the recorded report protects the replacement")
	failRestoreAttempt(rg)
	h.apply(rg.restore)
	h.observedAttempt(rg.restore, func(cached *snapshotv1alpha1.PodGroupRestore) bool {
		return meta.IsStatusConditionTrue(cached.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	})
	assert.False(t, h.reconcile(pod))
	assert.Empty(t, h.stops.list())
	assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))

	// An agent restart discards the saved outcome. The pin still prevents
	// the failed attempt from touching the replacement.
	t.Log("Restart the agent and check that the terminal report and marker are unchanged")
	previous := h.markers.get("target-0-uid/engine/" + podcontract.RestoreFailedFile)
	h = h.crash()
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, restored.Message, h.condition(pod.Name, podcontract.RestoredCondition).Message)
	assert.Empty(t, h.stops.list())
	assert.Equal(t, previous, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
}

// See SNEP-324, Failure handling and recovery.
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
			t.Log("Resume a real release, then lose the success write response")
			markStarted(pod)
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			ctx := within(t)
			successWrites := 0
			h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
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
					require.NoError(t, h.pods.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), current, pod.Namespace))
				}
				return true, nil, errors.New("the status response was lost")
			})
			h.step()
			h.reconcile(pod)
			require.Equal(t, 1, successWrites)

			t.Log("Replace the destination before the next reconcile")
			pods := h.pods.CoreV1().Pods(pod.Namespace)
			current, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			current.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			_, err = pods.UpdateStatus(ctx, current, metav1.UpdateOptions{})
			require.NoError(t, err)

			assert.False(t, h.reconcile(pod))
			restored := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.want, restored.Status)
			if !tc.published {
				assert.Contains(t, restored.Message, "pinned restore container was replaced")
			}
			assert.Equal(t, 1, successWrites, "the agent must not send success to a replacement")
			assert.Empty(t, h.stops.list())
			assert.Empty(t, h.markers.written)
		})
	}
}

// See SNEP-324, Failure handling and recovery.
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
			t.Log("Abort after start and check the destination during cleanup")
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				require.NoError(t, req.RecordMemberStarted(ctx))
				return executor.RestoreResult{}, &session.AbortError{Reason: session.ReasonCancelled}
			}
			if tc.replacement {
				h.beforePodUID(func() { h.observeStart(pod, "engine", "replacement") })
			}
			hostWrites := 0
			h.markers.write = func(_ context.Context, podUID, container, name string, data []byte) error {
				hostWrites++
				return h.markers.PodControlVolumes.Write(t.Context(), podUID, container, name, data)
			}

			h.step()
			h.observeStart(pod, "engine", snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID))
			assert.False(t, h.reconcile(pod))

			outcome := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, outcome)
			groupFailed := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
			require.NotNil(t, groupFailed)
			assert.Equal(t, session.ReasonCancelled, groupFailed.Reason)
			switch {
			case tc.replacement:
				assert.Contains(t, outcome.Message, "NRI saw")
				assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				assert.Equal(t, 1, hostWrites)
				assert.Empty(t, h.stops.list())
			default:
				assert.NotEmpty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
				assert.Equal(t, 1, hostWrites)
				assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
			}
		})
	}
}

// See SNEP-324, Group restore.
func TestRestoreMemberOf(t *testing.T) {
	t.Log("Resolve the immutable Pod UID binding from the formed members")
	rg := newRestoreGroup(t)
	// Status is a map list. Its order does not decide ranks.
	rg.restore.Status.Members[0], rg.restore.Status.Members[1] = rg.restore.Status.Members[1], rg.restore.Status.Members[0]
	rg.restore.Status.Members[1].NodeName = "coordinator-node"
	attempt := rg.restore
	member := restoreMemberOf(attempt, rg.pods[1].UID)
	require.NotNil(t, member)
	assert.Equal(t, "worker", member.id)
	assert.Equal(t, restoreGroupUID, member.attempt())
	require.NotNil(t, member.pin)
	assert.Equal(t, rg.pods[1].UID, (destinationFactory{}).forMember(rg.pods[1], attempt, member).fence().UID)
	assert.WithinDuration(t, rg.restore.Status.FormedTime.Add(600*time.Second), member.deadline, time.Second)
	assert.Equal(t, "coordinator-node", restoreRankZero(attempt, rg.captured))

	assert.Nil(t, restoreMemberOf(attempt, "other-pod"))
	rg.unpin()
	member = restoreMemberOf(rg.restore, rg.pods[0].UID)
	require.NotNil(t, member)
	assert.Nil(t, member.pin)
	assert.Equal(t, rg.pods[0].UID, (destinationFactory{}).forMember(rg.pods[0], rg.restore, member).fence().UID)
	rg.unform()
	assert.Nil(t, restoreMemberOf(rg.restore, rg.pods[0].UID))
}

// See SNEP-324, Group restore.
func TestMatchGroupPin(t *testing.T) {
	t.Log("Check the observed Pod and destination against the runtime pin")
	for name, tc := range map[string]struct {
		modify  func(*corev1.Pod, *snapshotv1alpha1.PodGroupRestoreMemberStatus)
		changed bool
		pending bool
	}{
		"the pinned Pod and container": {},
		"another Pod": {
			modify:  func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.Pod.UID = "replaced" },
			changed: true,
		},
		"another node": {
			modify:  func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.NodeName = "other-node" },
			changed: true,
		},
		"the pinned IPv4 becomes secondary": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.PodIPs = []corev1.PodIP{{IP: "fd00::10"}, {IP: pod.Status.PodIP}}
				pod.Status.PodIP = "fd00::10"
			},
			changed: true,
		},
		"another IP": {
			modify:  func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pod.Status.PodIP = "10.9.9.9" },
			changed: true,
		},
		"another container": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://restarted"
			},
			changed: true,
		},
		"a pin that names no container": {
			modify:  func(_ *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pin.Containers = nil },
			changed: true,
		},
		"a destination that is not running": {
			modify: func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) {
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
			},
			pending: true,
		},
		"the Pod has no IP yet": {
			modify:  func(pod *corev1.Pod, _ *snapshotv1alpha1.PodGroupRestoreMemberStatus) { pod.Status.PodIP = "" },
			pending: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			if tc.modify != nil {
				tc.modify(rg.pods[0], &rg.restore.Status.Members[0])
			}
			m := restoreMemberOf(rg.restore, rg.restore.Status.Members[0].Pod.UID)
			require.NotNil(t, m)
			if m.pin == nil {
				m.pin = &rg.restore.Status.Members[0]
			}
			containerID, err := (destinationFactory{startedRestoreContainers: &sync.Map{}}).matchPin(rg.pods[0], m, pinnedContainerID(m))
			switch {
			case tc.pending:
				assert.Equal(t, podcontract.RestoreReasonGroupPending, pendingRestoreReason(t, err))
			case tc.changed:
				require.ErrorIs(t, err, errGroupPinChanged)
			default:
				require.NoError(t, err)
				assert.Equal(t, "target-0-engine", containerID)
			}
		})
	}
}

// TestGroupRestoreFinalizerDuringInformerFailure covers the 403 case from
// r4813896327. The successful list follows an observed group retry.
func TestGroupRestoreFinalizerDuringInformerFailure(t *testing.T) {
	t.Log("Start with the group list forbidden and a standalone restore available")
	rg := newRestoreGroup(t)
	rg.unpin()
	deleting, waiting := rg.pods[0], rg.pods[1]
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{restorePodFinalizer}
	h := newRestoreHarness(t, rg)
	standalone := prepareStandaloneForRun(t, h)
	h.apply(standalone)
	var allowed atomic.Bool
	var rejectedLists, waitingReads atomic.Int32
	h.dynamic.PrependReactor("list", "podgrouprestores", func(clientgotesting.Action) (bool, runtime.Object, error) {
		if allowed.Load() {
			return false, nil, nil
		}
		rejectedLists.Add(1)
		return true, nil, apierrors.NewForbidden(podGroupRestoreGVR.GroupResource(), "", errors.New("RBAC denied the list"))
	})
	h.prependPodReactor("get", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if !allowed.Load() && action.(clientgotesting.GetAction).GetName() == waiting.Name {
			waitingReads.Add(1)
		}
		return false, nil, nil
	})
	h.start()

	t.Log("A requeued group Pod proves group work waited while standalone and deletion progressed")
	require.Eventually(t, func() bool { return rejectedLists.Load() > 0 && h.restoreRetries(waiting) > 0 }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		live, err := h.savedPod(deleting)
		return err == nil && !hasFinalizer(live, restorePodFinalizer)
	}, 5*time.Second, time.Millisecond)
	requireStartedStandalone(t, h, standalone)
	assert.Zero(t, waitingReads.Load(), "waiting for informer sync does not read the Pod live")
	assert.Nil(t, findRestoredCondition(h.live(waiting)))

	t.Log("Allow the list and observe the first GroupPending report")
	allowed.Store(true)
	// The allowed list and subsequent report drive this step. The bound
	// only detects a reflector that never recovers.
	require.Eventually(t, func() bool {
		live, err := h.savedPod(waiting)
		if err != nil {
			return false
		}
		condition := findRestoredCondition(live)
		return condition != nil && condition.Reason == podcontract.RestoreReasonGroupPending
	}, 30*time.Second, time.Millisecond)
	h.stop()
	assert.Empty(t, h.stops.list())
	assert.Empty(t, h.markers.written)
}

// TestRunServesStandaloneWhileGroupsAreUnavailable covers r4813896327.
func TestRunServesStandaloneWhileGroupsAreUnavailable(t *testing.T) {
	for _, row := range []struct {
		name   string
		groups bool
	}{
		{name: "500 then group CRD absent", groups: true},
		{name: "pod groups disabled"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Start the controller without a usable group informer")
			h := newGroupHarness(t, withPodGroups(row.groups))
			pod := prepareStandaloneForRun(t, h)
			var lists atomic.Int32
			h.dynamic.PrependReactor("list", "podgrouprestores", func(clientgotesting.Action) (bool, runtime.Object, error) {
				if lists.Add(1) == 1 {
					return true, nil, apierrors.NewInternalError(errors.New("API server starting"))
				}
				return true, nil, apierrors.NewNotFound(podGroupRestoreGVR.GroupResource(), "")
			})
			h.start()
			if row.groups {
				t.Log("Observe the reflector retry after the 500 and find that the group CRD is absent")
				// This bound detects a hung reflector. The list calls drive the test.
				require.Eventually(t, func() bool { return lists.Load() >= 2 }, 30*time.Second, time.Millisecond)
			}
			t.Log("Create a standalone Pod and observe its restore succeed")
			h.apply(pod)
			requireStartedStandalone(t, h, pod)
			if !row.groups {
				t.Log("Check that the disabled group informer made no list request")
				assert.Zero(t, lists.Load())
			}
			h.stop()
		})
	}
}

func prepareStandaloneForRun(t *testing.T, h *groupHarness) *corev1.Pod {
	t.Helper()
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	h.apply(snapshot, content)
	prepareStandaloneArtifact(t, h, content)
	return pod
}

func prepareStandaloneArtifact(t *testing.T, h *groupHarness, content *snapshotv1alpha1.PodSnapshotContent) {
	t.Helper()
	base, err := nsmount.ResolveArtifactPath(h.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(base, 0o700))
	h.setup().standalonePublish = true
	h.setup().restore = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 7, RestoredPID: 42}, nil
	}
}

func requireStartedStandalone(t *testing.T, h *groupHarness, pod *corev1.Pod) {
	t.Helper()
	require.Eventually(t, func() bool {
		live, err := h.savedPod(pod)
		return err == nil && isRestoreSucceeded(live)
	}, 5*time.Second, time.Millisecond, "standalone restore should complete")
}

// See SNEP-324, Group restore.
func TestEnqueueGroupTargets(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleted=%t", deleted), func(t *testing.T) {
			t.Log("Wait for the claimed Pod to report an unformed attempt")
			rg := newRestoreGroup(t)
			rg.unform()
			pod := rg.pods[0]
			remote := rg.pods[1]
			remote.Spec.NodeName = "another-node"
			h := newRestoreHarness(t, rg)
			h.start()
			h.observed(pod, func(current *corev1.Pod) bool {
				c := findRestoredCondition(current)
				return c != nil && c.Reason == podcontract.RestoreReasonGroupPending
			})

			t.Log("Deliver the attempt update or deletion through the informer")
			if deleted {
				require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
			} else {
				failRestoreAttempt(rg)
				h.apply(rg.restore)
			}
			h.observed(pod, isRestoreTerminal)
			assert.Equal(t, []string{firstDestination}, h.stops.list())
			assert.Nil(t, findRestoredCondition(h.live(remote)))
		})
	}

	t.Run("delete tombstone unwraps the attempt", func(t *testing.T) {
		rg := newRestoreGroup(t)
		t.Log("Decode the watch's missed deletion record")
		decoded, ok := podGroupRestoreFromInformerObj(cache.DeletedFinalStateUnknown{
			Key: client.ObjectKeyFromObject(rg.restore).String(), Obj: mustUnstructured(t, rg.restore),
		})
		require.True(t, ok)
		assert.Equal(t, rg.restore.UID, decoded.UID)
	})
}

// See SNEP-324, Group restore.
func TestRestoreAttemptWakeupSkipsAnUndeclaredUnclaimedPod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Log("Wait for the claimed peer while the unrelated Pod has no declaration or claim")
		rg := newRestoreGroup(t)
		rg.unform()
		pod, claimed := rg.pods[0], rg.pods[1]
		delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
		delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
		h := newRestoreHarness(t, rg)
		h.restoreEnqueues = &queueAdds[client.ObjectKey]{}
		h.start()
		h.observed(claimed, func(current *corev1.Pod) bool {
			c := findRestoredCondition(current)
			return c != nil && c.Reason == podcontract.RestoreReasonGroupPending
		})
		synctest.Wait()

		t.Log("Fail the attempt and observe cleanup of the claimed peer")
		key := client.ObjectKeyFromObject(pod)
		peerKey := client.ObjectKeyFromObject(claimed)
		enqueues := h.restoreEnqueues.count(key)
		peerEnqueues := h.restoreEnqueues.count(peerKey)
		failRestoreAttempt(rg)
		h.apply(rg.restore)
		require.Eventually(t, func() bool { return h.restoreEnqueues.count(peerKey) > peerEnqueues }, 5*time.Second, time.Millisecond)
		h.observed(claimed, isRestoreTerminal)
		synctest.Wait()
		assert.Equal(t, enqueues, h.restoreEnqueues.count(key), "the attempt event did not enqueue the unrelated Pod")
		assert.Nil(t, findRestoredCondition(h.live(pod)))
		assert.Equal(t, []string{"target-1-engine"}, h.stops.list())
	})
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

func TestGroupPostRestoreWarnsOnceWhenTheActionFails(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stopping     bool // the agent stops during the first attempt
		notRunning   bool // the Pod status shows the container running only after the first wait
		wantRequests int
		wantEvents   int
	}{
		{name: "a later attempt succeeds", wantRequests: 3, wantEvents: 1},
		{name: "the container is not confirmed at first", notRunning: true, wantRequests: 3, wantEvents: 1},
		{name: "the agent stops", stopping: true, wantRequests: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			withPostRestore(rg, intstr.FromInt32(8000))
			running := pod.Status.ContainerStatuses[0].State
			if tc.notRunning {
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{}
			}
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			requests := 0
			h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				requests++
				if tc.stopping {
					h.cancel()
				}
				code := http.StatusServiceUnavailable
				if requests == 3 {
					code = http.StatusOK
				}
				return &http.Response{StatusCode: code, Body: http.NoBody}, nil
			})}
			h.setup().postWait = func(ctx context.Context, _ time.Duration) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				live := h.live(pod)
				live.Status.ContainerStatuses[0].State = running
				_, err := h.pods.CoreV1().Pods(pod.Namespace).UpdateStatus(ctx, live, metav1.UpdateOptions{})
				return err
			}

			h.step()
			h.reconcile(pod)

			assert.Equal(t, tc.wantRequests, requests)
			events := eventsForReason(h.pods, postRestoreActionFailedReason)
			require.Len(t, events, tc.wantEvents)
			if tc.stopping {
				return
			}
			restored := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, corev1.ConditionTrue, restored.Status)
			assert.Equal(t, corev1.EventTypeWarning, events[0].Type)
			assert.Equal(t, pod.UID, events[0].InvolvedObject.UID)
			assert.Contains(t, events[0].Message, `container "engine"`)
			assert.Contains(t, events[0].Message, "503")
		})
	}
}

func successfulGroupNotification(calls *atomic.Int32) *http.Client {
	return &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreRecoveryTrustsOnlyThePinnedContainer(t *testing.T) {
	rg := newRestoreGroup(t)
	markStarted(rg.pods[0])
	cached := rg.pods[0].DeepCopy()
	// The kubelet restarted the container after the release. The control
	// volume is an emptyDir, so the old restore-complete is still there.
	rg.pods[0].Status.ContainerStatuses[0].ContainerID = "containerd://replacement-container"
	restoreFn := &memberRestore{}
	t.Log("Recover a released Pod whose current container can differ from the pin")
	h := newRestoreHarness(t, rg)
	h.setup().restore = restoreFn.fn
	h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)

	h.step()
	assert.False(t, h.reconcile(cached))

	restored := h.condition("target-0", podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, corev1.ConditionFalse, restored.Status, "an old restore-complete in a new container proves nothing")
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Nil(t, h.condition("target-0", podcontract.GroupRestoreFailedCondition), "a reason of the member's own")
	assert.Empty(t, restoreFn.steps(), "CRIU never runs again into a started Pod")
	assert.Empty(t, h.stops.list(), "nothing restored runs in the replacement")
}

// See SNEP-411, Restore and release.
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
			t.Log("Recover a released member using the selected saved notification settings")
			h := newRestoreHarness(t, rg)
			h.setup().restore = (&memberRestore{}).fn
			h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
			calls := &atomic.Int32{}
			h.setup().hookHTTP = successfulGroupNotification(calls)
			stopped := h.stops.list
			if tc.reads != nil {
				h.setSnapshotClient(withFailedReads(h.snapshots, tc.reads))
			}

			h.step()
			assert.False(t, h.reconcile(rg.pods[0]))

			restored := h.condition("target-0", podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, corev1.ConditionFalse, restored.Status, "a notification that never ran is not a success")
			if tc.reads != nil {
				assert.Equal(t, podcontract.RestoreReasonInProgress, restored.Reason)
				assert.Contains(t, restored.Message, "original post-restore settings are unavailable")
				assert.Empty(t, stopped())
			} else {
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "post-restore action")
				assert.Equal(t, []string{"target-0-engine"}, stopped())
			}
			assert.Nil(t, h.condition("target-0", podcontract.GroupRestoreFailedCondition))
			assert.Zero(t, calls.Load())
			assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile), "the destination was already released")
		})
	}

	t.Run("an action that can be read runs", func(t *testing.T) {
		rg := newRestoreGroup(t)
		markStarted(rg.pods[0])
		withPostRestore(rg, intstr.FromInt32(8000))
		t.Log("Recover a released member using the selected saved notification settings")
		h := newRestoreHarness(t, rg)
		h.setup().restore = (&memberRestore{}).fn
		h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
		calls := &atomic.Int32{}
		h.setup().hookHTTP = successfulGroupNotification(calls)

		h.step()
		assert.False(t, h.reconcile(rg.pods[0]))
		assert.Equal(t, int32(1), calls.Load())
		assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition("target-0", podcontract.RestoredCondition).Reason)
		assert.Empty(t, h.stops.list())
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
	// Record the ID the backend would send to CRI.
	k.ids = append(k.ids, snapshotruntime.StripCRIScheme(id))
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

// See SNEP-411, Restore and release.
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
		{name: "IP changed between requests", changedIP: true, wantRequests: 1, wantStops: 1},
		{name: "IP changed and container status is missing", changedIP: true, missingContainerStatus: true, wantRequests: 1, wantStops: 1},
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
			t.Log("Run the notification with an identity change at the selected boundary")
			h := newRestoreHarness(t, rg)
			h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
			h.stops.failFirst = tc.stopFailures
			var requests atomic.Int32
			h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				requests.Add(1)
				code := http.StatusOK
				if tc.deadline || tc.replaced || tc.replacedInNRI || tc.changedIP {
					code = http.StatusServiceUnavailable
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(""))}, nil
			})}
			if tc.firstReadErr {
				checking, failed := false, false
				h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
						checking = true
					}
					return nil
				}))
				h.prependPodReactor("get", func(clientgotesting.Action) (bool, runtime.Object, error) {
					if checking && !failed {
						checking, failed = false, true
						return true, nil, errors.New("Pod read failed")
					}
					return false, nil, nil
				})
			}
			var waits int
			var requestsAtFirstWait int32
			h.setup().postWait = func(ctx context.Context, _ time.Duration) error {
				waits++
				if waits > 1 {
					return context.DeadlineExceeded
				}
				requestsAtFirstWait = requests.Load()
				if tc.deadline {
					if tc.unresolved {
						h.runtime.resolveContainerPID = 0
					}
					return context.DeadlineExceeded
				}
				live, err := h.pods.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil {
					return err
				}
				live.Status.ContainerStatuses[0].ContainerID = pin
				live.Status.PodIP = pinnedIP
				if tc.replacedInNRI {
					h.observeStart(pod, "engine", "replacement")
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
				_, err = h.pods.CoreV1().Pods(pod.Namespace).UpdateStatus(ctx, live, metav1.UpdateOptions{})
				return err
			}
			hostWrites := 0
			h.markers.write = func(context.Context, string, string, string, []byte) error {
				hostWrites++
				return nil
			}

			h.step()
			if tc.firstReadErr {
				assert.True(t, h.reconcile(pod), "unknown ownership requeues before notification")
				assert.Zero(t, requests.Load())
			}
			assert.Equal(t, tc.stopFailures == wantContainerOperationAttempts, h.reconcile(pod))

			if tc.firstReadErr {
				assert.Zero(t, waits, "a failed Pod read retries through reconciliation")
			} else {
				assert.Equal(t, 1, waits, "the notification retry hook ran once")
			}
			if tc.empty || tc.emptyIP {
				assert.Zero(t, requestsAtFirstWait, "an unconfirmed destination gets no request")
			}
			assert.Equal(t, tc.wantRequests, requests.Load())
			assert.Len(t, h.stops.list(), tc.wantStops)
			for _, id := range h.stops.list() {
				assert.Equal(t, "target-0-engine", id)
			}
			assert.Zero(t, hostWrites, "cleanup cannot write into a replacement's shared control directory")
			restored := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, restored)
			switch {
			case tc.replacedInNRI:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "NRI saw")
				assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.replaced:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "containerd://replacement")
				assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.changedIP:
				assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				assert.Contains(t, restored.Message, "the pinned restore Pod IP changed")
				groupFailure := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
				require.NotNil(t, groupFailure)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, groupFailure.Reason)
				assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
			case tc.deadline:
				if tc.stopFailures == wantContainerOperationAttempts {
					assert.Equal(t, podcontract.RestoreReasonPostRestoreCleanupPending, restored.Reason)
				} else {
					assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
				}
				assert.Empty(t, h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile), "a released member does not need a failure marker")
			default:
				assert.Equal(t, podcontract.RestoreReasonSucceeded, restored.Reason)
			}
		})
	}
}

// See SNEP-411, Restore and release.
func TestGroupPostRestoreFailureRetriesOnlyItsFinalReport(t *testing.T) {
	for _, subresource := range []string{"status", ""} {
		name := "status write"
		if subresource == "" {
			name = "finalizer removal"
		}
		t.Run(name, func(t *testing.T) {
			t.Log("A timed-out notification already ended the pinned destination")
			rg := newRestoreGroup(t)
			rg.restore.Status.FormedTime = ptr.To(metav1.NewTime(time.Now().Add(-time.Hour)))
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			withPostRestore(rg, intstr.FromInt32(8000))
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			failure := &finalReportFailure{subresource: subresource}
			h.prependPodReactor("patch", failure.patch)

			h.step()
			assert.True(t, h.reconcile(pod))
			require.Equal(t, 1, failure.refused)
			assert.Equal(t, []string{firstDestination}, h.stops.list())

			t.Log("Retry only the final report and finalizer, without touching the container again")
			assert.False(t, h.reconcile(pod))
			live := h.live(pod)
			require.NotNil(t, findRestoredCondition(live))
			assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(live).Reason)
			assert.NotContains(t, live.Finalizers, restorePodFinalizer)
			assert.Equal(t, []string{firstDestination}, h.stops.list())
			assert.Empty(t, h.markers.written)
		})
	}
}

type finalReportFailure struct {
	subresource string
	refused     int
}

func (f *finalReportFailure) patch(action clientgotesting.Action) (bool, runtime.Object, error) {
	if f.refused != 0 || action.GetSubresource() != f.subresource {
		return false, nil, nil
	}
	if f.subresource == "status" && !bytes.Contains(action.(clientgotesting.PatchAction).GetPatch(), []byte(`"reason":"RestoreFailed"`)) {
		return false, nil, nil
	}
	f.refused++
	return true, nil, errors.New("final report write failed")
}

// See SNEP-324, Deadlines.
func TestGroupRestoreRecoveryKeepsTheAttemptsDeadline(t *testing.T) {
	for name, tc := range map[string]struct {
		created    time.Duration
		wantCalls  int32
		wantReason string
		wantStops  []string
	}{
		"past the deadline":   {created: -20 * time.Minute, wantReason: podcontract.RestoreReasonFailed, wantStops: []string{firstDestination}},
		"within the deadline": {created: -time.Minute, wantCalls: 1, wantReason: podcontract.RestoreReasonSucceeded},
	} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			formed := metav1.NewTime(time.Now().Add(tc.created))
			rg.restore.Status.FormedTime = &formed // a 10-minute deadline
			markStarted(rg.pods[0])
			withPostRestore(rg, intstr.FromInt32(8000))
			t.Log("Recover a released member using the attempt’s original deadline")
			h := newRestoreHarness(t, rg)
			h.setup().restore = (&memberRestore{}).fn
			h.markers.release(t, string(rg.pods[0].UID), "engine", restoreGroupUID)
			calls := &atomic.Int32{}
			h.setup().hookHTTP = successfulGroupNotification(calls)

			h.step()
			assert.False(t, h.reconcile(rg.pods[0]))

			assert.Equal(t, tc.wantCalls, calls.Load(), "a restart never renews the attempt's budget for the notification")
			restored := h.condition("target-0", podcontract.RestoredCondition)
			require.NotNil(t, restored)
			assert.Equal(t, tc.wantReason, restored.Reason)
			assert.Equal(t, tc.wantStops, h.stops.list())
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreRecoveryFailsAnUnreleasedMemberWithoutReadingItsSnapshot(t *testing.T) {
	rg := newRestoreGroup(t)
	markStarted(rg.pods[0])
	withPostRestore(rg, intstr.FromInt32(8000))
	t.Log("Recover a started member with no release marker or readable artifact")
	h := newRestoreHarness(t, rg)
	restorer := &memberRestore{}
	h.setup().restore = restorer.fn
	fault := &failedGroupContentRead{active: true}
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{Get: fault.get}))

	h.step()
	assert.False(t, h.reconcile(rg.pods[0]), "restore-complete decides; nothing waits for the API server")

	restored := h.condition("target-0", podcontract.RestoredCondition)
	require.NotNil(t, restored)
	assert.Equal(t, podcontract.RestoreReasonFailed, restored.Reason)
	assert.Contains(t, restored.Message, "before its release")
	assert.Zero(t, fault.calls, "an unreleased member's snapshot is never read")
	assert.Empty(t, restorer.steps())
	assert.True(t, restoreStarted(h.live(rg.pods[0])))
	assert.Equal(t, []string{"target-0-engine"}, h.stops.list(), "the partly restored workload ends")
	assert.Equal(t, string(restoreFailedSentinelContents), h.markers.get("target-0-uid/engine/"+podcontract.RestoreFailedFile))
}

// TestGroupRestorePublicationRequiresTheOriginalContainer checks the
// identity and liveness gates after reconstruction and before publishing.
// See SNEP-324, Failure handling and recovery.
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
			t.Log("Let the executor return and check the observed container before release")
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				if err := req.RecordMemberStarted(ctx); err != nil {
					return executor.RestoreResult{}, err
				}
				return executor.RestoreResult{RestoredPID: 42}, nil
			}
			now := time.Now()
			h.at(now)
			reads := 0
			h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				assert.Equal(t, "target-0-engine", id)
				reads++
				if reads <= tc.failReads {
					if tc.state == runtimeapi.ContainerState_CONTAINER_UNKNOWN && reads == tc.failReads {
						h.at(rg.restore.Status.FormedTime.Add(10 * time.Minute))
					}
					return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("CRI state read unavailable")
				}
				return tc.state, nil
			}

			h.step()
			assert.False(t, h.reconcile(pod))

			completion := h.markers.get("target-0-uid/engine/" + podcontract.RestoreCompleteFile)
			failure := h.markers.get("target-0-uid/engine/" + podcontract.RestoreFailedFile)
			switch tc.state {
			case runtimeapi.ContainerState_CONTAINER_EXITED:
				assert.Empty(t, completion)
				assert.NotEmpty(t, failure)
				assert.Empty(t, h.stops.list())
				assert.Equal(t, podcontract.RestoreReasonFailed, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
			case runtimeapi.ContainerState_CONTAINER_UNKNOWN:
				assert.Empty(t, completion)
				assert.NotEmpty(t, failure)
				assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
				assert.Equal(t, podcontract.RestoreReasonFailed, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
			default:
				assert.NotEmpty(t, completion)
				assert.Empty(t, failure)
				assert.Empty(t, h.stops.list())
				assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
			}
			condition := h.condition(pod.Name, podcontract.RestoredCondition)
			stopped := h.stops.list()
			assert.False(t, h.reconcile(pod))
			assert.Equal(t, condition, h.condition(pod.Name, podcontract.RestoredCondition))
			assert.Equal(t, stopped, h.stops.list())
		})
	}
}

// TestGroupRecoveryLookupFailurePreservesRelease keeps a started member
// pending until CRI makes its host control volume readable again.
// See SNEP-324, Failure handling and recovery.
func TestGroupRecoveryLookupFailurePreservesRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rg := newRestoreGroup(t)
		pod := rg.pods[0]
		markStarted(pod)
		restore := &memberRestore{}
		t.Log("Retry the original settings read after a transient failure")
		h := newRestoreHarness(t, rg)
		h.setup().restore = restore.fn
		h.markers.release(t, "node-pod-uid", "engine", restoreGroupUID)
		unavailable := true
		h.runtime.podUIDFn = func(context.Context, string) (string, error) {
			if unavailable {
				return "", status.Error(codes.Unavailable, "CRI status unavailable")
			}
			return "node-pod-uid", nil
		}

		h.step()
		assert.True(t, h.reconcile(pod))
		assert.Equal(t, podcontract.RestoreReasonInProgress, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
		unavailable = false
		assert.False(t, h.reconcile(pod))
		assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
		assert.False(t, h.reconcile(pod))
		assert.Equal(t, podcontract.RestoreReasonSucceeded, h.condition(pod.Name, podcontract.RestoredCondition).Reason)
		assert.Empty(t, h.stops.list())
		assert.Empty(t, restore.steps())
		assert.Empty(t, h.markers.written)
	})
}

type releaseBoundaryCase struct {
	name                string
	expiry, replacement string
	readFailure         bool
}

type releaseBoundaryFault struct {
	h                             *groupHarness
	pod                           *corev1.Pod
	deadline                      time.Time
	row                           releaseBoundaryCase
	reconstructed, apiUnavailable bool
}

func (f *releaseBoundaryFault) expire() { f.h.at(f.deadline) }

func (f *releaseBoundaryFault) readPod(clientgotesting.Action) (bool, runtime.Object, error) {
	if f.reconstructed && f.apiUnavailable {
		f.expire()
		return true, nil, errors.New("Pod lookup unavailable")
	}
	return false, nil, nil
}

func (f *releaseBoundaryFault) restore(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
	if err := req.Group.Barrier(ctx, group.Admitted); err != nil {
		return executor.RestoreResult{}, err
	}
	if err := req.RecordMemberStarted(ctx); err != nil {
		return executor.RestoreResult{}, err
	}
	switch f.row.replacement {
	case "NRI":
		f.h.observeStart(f.pod, "engine", "replacement")
	case "kubelet":
		api := f.h.pods.CoreV1().Pods(f.pod.Namespace)
		live, err := api.Get(ctx, f.pod.Name, metav1.GetOptions{})
		if err != nil {
			return executor.RestoreResult{}, err
		}
		live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		if _, err := api.UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			return executor.RestoreResult{}, err
		}
	}
	f.reconstructed = true
	if f.row.expiry == "after reconstruction" {
		f.expire()
	}
	return executor.RestoreResult{RestoredPID: 42}, nil
}

func (f *releaseBoundaryFault) containerState(context.Context, string) (runtimeapi.ContainerState, error) {
	if f.row.expiry == "runtime read" {
		f.expire()
	}
	if f.row.readFailure {
		return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("CRI state read unavailable")
	}
	return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
}

// TestGroupPublicationChecksDeadlineAndIdentity covers the SNEP's release
// deadline and the post-reconstruction replacement in r4808161343.
func TestGroupPublicationChecksDeadlineAndIdentity(t *testing.T) {
	for _, row := range []releaseBoundaryCase{
		{name: "deadline before release", expiry: "after reconstruction"},
		{name: "deadline before release and NRI replacement", expiry: "after reconstruction", replacement: "NRI"},
		{name: "deadline during the host Pod UID lookup", expiry: "volume lookup"},
		{name: "deadline during the runtime read and a kubelet replacement", expiry: "runtime read", replacement: "kubelet"},
		{name: "runtime outage with a kubelet replacement", replacement: "kubelet", readFailure: true},
		{name: "API unavailable through the deadline with an NRI replacement", expiry: "API read", replacement: "NRI"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Pass the admitted barrier and reconstruct before the deadline or identity changes")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			peer, err := coordinator.Connect(within(t), h.coordinator.Config(restoreGroupUID, "worker"))
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, peer.Close()) })
			admitted := make(chan error, 1)
			peerCtx := within(t)
			go func() { admitted <- peer.Barrier(peerCtx, group.Admitted) }()
			fault := &releaseBoundaryFault{h: h, pod: pod, deadline: rg.restore.Status.FormedTime.Add(10 * time.Minute), row: row,
				apiUnavailable: row.expiry == "API read"}
			h.prependPodReactor("get", fault.readPod)
			h.setup().restore = fault.restore
			if row.expiry == "volume lookup" {
				h.beforePodUID(fault.expire)
			}
			h.runtime.containerStateFn = fault.containerState
			h.step()
			h.observeStart(pod, "engine", firstDestination)
			retry := h.reconcile(pod)
			require.True(t, fault.reconstructed)
			require.NoError(t, <-admitted)
			if fault.apiUnavailable {
				t.Log("Keep the reconstruction failure while live ownership is unknown, then retry cleanup")
				assert.True(t, retry)
				assert.Empty(t, h.stops.list())
				fault.apiUnavailable = false
				assert.False(t, h.reconcile(pod))
			} else {
				assert.False(t, retry)
			}

			t.Log("Observe a failure marker and the original destination's exact cleanup outcome")
			outcome := h.condition(pod.Name, podcontract.RestoredCondition)
			require.NotNil(t, outcome)
			assert.Equal(t, podcontract.RestoreReasonFailed, outcome.Reason)
			complete, err := h.marker(pod, podcontract.RestoreCompleteFile)
			require.NoError(t, err)
			assert.Empty(t, complete)
			failedMarker, err := h.marker(pod, podcontract.RestoreFailedFile)
			require.NoError(t, err)
			assert.NotEmpty(t, failedMarker)
			if row.replacement == "" {
				assert.Equal(t, []string{firstDestination}, h.stops.list())
			} else {
				assert.Empty(t, h.stops.list())
				if row.replacement == "NRI" {
					assert.Contains(t, outcome.Message, "NRI saw")
				}
			}
			groupFailure := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
			if row.expiry != "" {
				require.NotNil(t, groupFailure)
				assert.Equal(t, session.ReasonDeadlineExceeded, groupFailure.Reason)
			} else {
				t.Log("The peer observes the failed session after the admitted barrier")
				select {
				case <-peer.Done():
					var failure *session.AbortError
					require.ErrorAs(t, peer.Err(), &failure)
					assert.Equal(t, session.ReasonMemberFailed, failure.Reason)
				case <-time.After(5 * time.Second):
					t.Fatal("the coordinator did not record the member failure")
				}
				assert.Nil(t, groupFailure, "the local report does not attribute failure to a peer")
			}
		})
	}
}
