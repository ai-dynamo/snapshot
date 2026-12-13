//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package targetstatus

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// The suite runs against the envtest release that KUBEBUILDER_ASSETS names.
// Each invocation of make test-integration selects one Kubernetes version.
func TestApplyAgainstAnAPIServer(t *testing.T) {
	env := &envtest.Environment{}
	restConfig, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	client, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err)
	version, err := client.Discovery().ServerVersion()
	require.NoError(t, err)
	t.Logf("API server %s", version.GitVersion)

	t.Run("keeps the kubelet's conditions", func(t *testing.T) {
		pod := createPod(t, client)
		kubelet(t, client, pod, corev1.ConditionFalse)

		pod = mustApply(t, client, read(t, client, pod), pod.UID, startedFieldManager, started())
		pod = mustApply(t, client, pod, pod.UID, RestoreFieldManager, restored(corev1.ConditionFalse, podcontract.RestoreReasonInProgress))
		kubelet(t, client, pod, corev1.ConditionTrue)
		mustApply(t, client, pod, pod.UID, RestoreFieldManager, restored(corev1.ConditionTrue, podcontract.RestoreReasonSucceeded))

		got := read(t, client, pod)
		for _, kubeletType := range []corev1.PodConditionType{corev1.PodScheduled, corev1.PodReady, corev1.ContainersReady} {
			c := condition(got, kubeletType)
			require.NotNil(t, c, "the kubelet's %s is gone", kubeletType)
			if kubeletType != corev1.PodScheduled {
				assert.Equal(t, corev1.ConditionTrue, c.Status, "the kubelet's last write of %s is kept", kubeletType)
			}
		}
		assert.Equal(t, corev1.ConditionTrue, condition(got, podcontract.RestoredCondition).Status)
		assert.NotNil(t, condition(got, podcontract.RestoreStartedCondition))
		assert.Equal(t, []string{"kubelet"}, owners(t, got, corev1.PodReady))
	})

	t.Run("retries a write that conflicts", func(t *testing.T) {
		pod := createPod(t, client)
		stale := read(t, client, pod)
		kubelet(t, client, pod, corev1.ConditionFalse)

		// The fence is the API server's: the stale resourceVersion alone is
		// refused.
		_, err := client.CoreV1().Pods(stale.Namespace).ApplyStatus(context.Background(),
			configuration(stale, []corev1.PodCondition{pending()}),
			metav1.ApplyOptions{FieldManager: RestoreFieldManager, Force: true})
		require.True(t, apierrors.IsConflict(err), "a stale resourceVersion must conflict, got %v", err)

		counting := &countingClient{Interface: client}
		written := mustApply(t, counting, stale, stale.UID, RestoreFieldManager, pending())
		assert.Equal(t, int32(1), counting.gets.Load(), "the conflict is followed by one read")
		assert.NotEqual(t, stale.ResourceVersion, written.ResourceVersion)
		assert.Equal(t, "GroupPending", condition(read(t, client, pod), podcontract.RestoredCondition).Reason)
	})

	t.Run("checks the destination again after a conflict", func(t *testing.T) {
		pod := createPod(t, client)
		pods := client.CoreV1().Pods(pod.Namespace)
		pod.Annotations = map[string]string{podcontract.RestoreGroupUIDAnnotation: "attempt"}
		pod, err := pods.Update(t.Context(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", ContainerID: "containerd://pinned"}}
		stale, err := pods.UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		replacement := stale.DeepCopy()
		replacement.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		live, err := pods.UpdateStatus(t.Context(), replacement, metav1.UpdateOptions{})
		require.NoError(t, err)

		pin := &snapshotv1alpha1.PodGroupRestoreContainerStatus{Name: "main", ContainerID: "containerd://pinned"}
		counting := &countingClient{Interface: client}
		_, err = applyTestConditions(t.Context(), counting, stale, stale.UID, "attempt", startedFieldManager, pin, started())
		require.ErrorIs(t, err, ErrContainerChanged)
		assert.Equal(t, int32(1), counting.gets.Load())
		_, err = applyTestConditions(t.Context(), client, live, live.UID, "attempt", RestoreFieldManager, pin,
			restored(corev1.ConditionTrue, podcontract.RestoreReasonSucceeded))
		require.ErrorIs(t, err, ErrContainerChanged)
		assert.Nil(t, condition(read(t, client, pod), podcontract.RestoredCondition))
		assert.Nil(t, condition(read(t, client, pod), podcontract.RestoreStartedCondition))

		written, err := applyTestConditions(t.Context(), client, stale, stale.UID, "attempt", RestoreFieldManager, nil, pending())
		require.NoError(t, err)
		assert.Equal(t, "GroupPending", condition(written, podcontract.RestoredCondition).Reason)
	})

	t.Run("refuses a claim changed during a conflict", func(t *testing.T) {
		pod := createPod(t, client)
		pods := client.CoreV1().Pods(pod.Namespace)
		pod.Annotations = map[string]string{podcontract.RestoreGroupUIDAnnotation: "old-attempt"}
		stale, err := pods.Update(t.Context(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		newClaim := stale.DeepCopy()
		newClaim.Annotations[podcontract.RestoreGroupUIDAnnotation] = "new-attempt"
		_, err = pods.Update(t.Context(), newClaim, metav1.UpdateOptions{})
		require.NoError(t, err)

		counting := &countingClient{Interface: client}
		_, err = applyTestConditions(t.Context(), counting, stale, stale.UID, "old-attempt", startedFieldManager, nil, started())
		require.ErrorIs(t, err, ErrClaimChanged)
		assert.Equal(t, int32(1), counting.gets.Load())
		assert.Nil(t, condition(read(t, client, pod), podcontract.RestoreStartedCondition))
	})

	t.Run("refuses an unclaimed report after the operator claims the Pod", func(t *testing.T) {
		pod := createPod(t, client)
		stale := read(t, client, pod)
		claimed := stale.DeepCopy()
		claimed.Annotations = map[string]string{podcontract.RestoreGroupUIDAnnotation: "attempt"}
		_, err := client.CoreV1().Pods(pod.Namespace).Update(t.Context(), claimed, metav1.UpdateOptions{})
		require.NoError(t, err)

		counting := &countingClient{Interface: client}
		_, err = applyTestConditions(t.Context(), counting, stale, stale.UID, "", RestoreFieldManager, nil,
			restored(corev1.ConditionFalse, podcontract.RestoreReasonIncompatible))
		require.ErrorIs(t, err, ErrClaimChanged)
		assert.Equal(t, int32(1), counting.gets.Load())
		assert.Nil(t, condition(read(t, client, pod), podcontract.RestoredCondition))
	})

	t.Run("refuses a stale report after an unclaimed Pod changes its declaration", func(t *testing.T) {
		pod := createPod(t, client)
		stale := read(t, client, pod)
		updated := stale.DeepCopy()
		updated.Labels = map[string]string{"workload.example.com/member": "leader"}
		_, err := client.CoreV1().Pods(pod.Namespace).Update(t.Context(), updated, metav1.UpdateOptions{})
		require.NoError(t, err)

		_, err = applyTestConditions(t.Context(), client, stale, stale.UID, "", RestoreFieldManager, nil,
			restored(corev1.ConditionFalse, podcontract.RestoreReasonIncompatible))
		require.ErrorContains(t, err, "changed its restore declaration")
		assert.Nil(t, condition(read(t, client, pod), podcontract.RestoredCondition))
	})

	t.Run("checks the pinned IP at both commit writes", func(t *testing.T) {
		for _, tc := range []struct {
			manager string
			cond    corev1.PodCondition
		}{
			{startedFieldManager, started()},
			{RestoreFieldManager, restored(corev1.ConditionFalse, podcontract.RestoreReasonInProgress)},
		} {
			t.Run(tc.manager, func(t *testing.T) {
				for _, retry := range []bool{false, true} {
					name := "changed before the first write"
					if retry {
						name = "changed before a conflict retry"
					}
					t.Run(name, func(t *testing.T) {
						pod := createPod(t, client)
						pods := client.CoreV1().Pods(pod.Namespace)
						const pinned = "10.0.0.1"
						pod.Status.PodIP = pinned
						stale, err := pods.UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
						require.NoError(t, err)
						changed := stale.DeepCopy()
						changed.Status.PodIP = "10.0.0.2"
						live, err := pods.UpdateStatus(t.Context(), changed, metav1.UpdateOptions{})
						require.NoError(t, err)
						observed := live
						var reads int32
						if retry {
							observed = stale
							reads = 1
						}
						counting := &countingClient{Interface: client}
						_, err = writeTestConditions(t.Context(), counting, observed, Fence{UID: pod.UID, PodIP: pinned}, tc.manager, tc.cond)
						require.ErrorIs(t, err, ErrPodIPChanged)
						assert.Contains(t, err.Error(), live.Status.PodIP)
						assert.Equal(t, reads, counting.gets.Load())
						assert.Nil(t, condition(read(t, client, pod), tc.cond.Type))
						// A terminal message is still writable after the pin changes.
						mustApply(t, client, live, pod.UID, RestoreFieldManager,
							restored(corev1.ConditionFalse, podcontract.RestoreReasonFailed))
					})
				}
			})
		}
	})

	t.Run("refuses a Pod replaced while a write is outstanding", func(t *testing.T) {
		original := read(t, client, createPod(t, client))
		replacement := replace(t, client, original)

		// The fence is the API server's too: the old UID at the new
		// resourceVersion is refused.
		fenced := replacement.DeepCopy()
		fenced.UID = original.UID
		_, err := client.CoreV1().Pods(fenced.Namespace).ApplyStatus(context.Background(),
			configuration(fenced, []corev1.PodCondition{started()}),
			metav1.ApplyOptions{FieldManager: startedFieldManager, Force: true})
		require.Error(t, err, "the old UID must not land on the replacement")
		t.Logf("an apply with the old UID is refused: %v (conflict %t, invalid %t)", err, apierrors.IsConflict(err), apierrors.IsInvalid(err))

		_, err = applyTestConditions(context.Background(), client, original, original.UID, "", startedFieldManager, nil, started())
		require.ErrorIs(t, err, ErrReplaced)
		_, err = applyTestConditions(context.Background(), client, replacement, original.UID, "", RestoreFieldManager, nil, pending())
		require.ErrorIs(t, err, ErrReplaced)
		got := read(t, client, replacement)
		assert.Nil(t, condition(got, podcontract.RestoreStartedCondition), "the replacement got the old Pod's record")
		assert.Nil(t, condition(got, podcontract.RestoredCondition), "the replacement got the old Pod's report")

		require.NoError(t, client.CoreV1().Pods(got.Namespace).Delete(context.Background(), got.Name,
			metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)}))
		_, err = applyTestConditions(context.Background(), client, original, original.UID, "", RestoreFieldManager, nil, pending())
		require.True(t, apierrors.IsNotFound(err), "a deleted Pod reports NotFound, got %v", err)
	})

	t.Run("never removes RestoreStarted", func(t *testing.T) {
		pod := createPod(t, client)
		start := started()
		start.LastTransitionTime = metav1.NewTime(time.Unix(1_700_000_000, 0))
		pod, err := client.CoreV1().Pods(pod.Namespace).ApplyStatus(t.Context(),
			configuration(read(t, client, pod), []corev1.PodCondition{start}),
			metav1.ApplyOptions{FieldManager: startedFieldManager, Force: true})
		require.NoError(t, err)
		assert.True(t, start.LastTransitionTime.Equal(&condition(pod, podcontract.RestoreStartedCondition).LastTransitionTime))

		pod = mustApply(t, client, pod, pod.UID, RestoreFieldManager, restored(corev1.ConditionFalse, podcontract.RestoreReasonInProgress))
		pod = mustApply(t, client, pod, pod.UID, RestoreFieldManager,
			restored(corev1.ConditionFalse, podcontract.RestoreReasonFailed), groupFailed("MemberFailed"))
		_, err = NewWriter(client).RecordStarted(t.Context(), pod, Fence{UID: pod.UID})
		require.ErrorContains(t, err, "already recorded RestoreStarted")

		got := condition(read(t, client, pod), podcontract.RestoreStartedCondition)
		require.NotNil(t, got)
		assert.Equal(t, corev1.ConditionTrue, got.Status)
		assert.True(t, start.LastTransitionTime.Equal(&got.LastTransitionTime), "the record keeps its time")
		assert.Equal(t, []string{startedFieldManager}, owners(t, read(t, client, pod), podcontract.RestoreStartedCondition))

	})

	t.Run("records a true start over an old false condition", func(t *testing.T) {
		pod := createPod(t, client)
		pod.Status.Conditions = []corev1.PodCondition{{
			Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionFalse,
			Reason: "NotStarted", Message: "no start had been recorded", LastTransitionTime: metav1.Now(),
		}}
		pod, err := client.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		written, err := NewWriter(client).RecordStarted(t.Context(), pod, Fence{UID: pod.UID})
		require.NoError(t, err)
		got := condition(written, podcontract.RestoreStartedCondition)
		require.NotNil(t, got)
		assert.Equal(t, corev1.ConditionTrue, got.Status)
	})

	t.Run("keeps the group's reason", func(t *testing.T) {
		pod := createPod(t, client)
		pod = mustApply(t, client, read(t, client, pod), pod.UID, RestoreFieldManager,
			restored(corev1.ConditionFalse, podcontract.RestoreReasonFailed), groupFailed("PodIPChanged"))
		pod = mustApply(t, client, pod, pod.UID, RestoreFieldManager, restored(corev1.ConditionFalse, podcontract.RestoreReasonFailed))
		got := condition(read(t, client, pod), podcontract.GroupRestoreFailedCondition)
		require.NotNil(t, got, "a later report dropped the group's reason")
		assert.Equal(t, "PodIPChanged", got.Reason)
	})
}

var podCount atomic.Int32

func createPod(t *testing.T, client kubernetes.Interface) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("target-%d", podCount.Add(1)), Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{
			Containers:                   []corev1.Container{{Name: "main", Image: "registry.example/workload:1"}},
			AutomountServiceAccountToken: ptr.To(false),
		},
	}
	created, err := client.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	return created
}

// replace deletes pod and creates another Pod under its name.
func replace(t *testing.T, client kubernetes.Interface, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	require.NoError(t, client.CoreV1().Pods(pod.Namespace).Delete(context.Background(), pod.Name,
		metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)}))
	require.Eventually(t, func() bool {
		_, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	}, 10*time.Second, 50*time.Millisecond)
	again := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}, Spec: pod.Spec}
	created, err := client.CoreV1().Pods(pod.Namespace).Create(context.Background(), again, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NotEqual(t, pod.UID, created.UID)
	return created
}

// kubelet writes the conditions the kubelet owns, as the kubelet does: a
// strategic merge patch of the status, which keeps the conditions of others.
func kubelet(t *testing.T, client kubernetes.Interface, pod *corev1.Pod, ready corev1.ConditionStatus) {
	t.Helper()
	now := metav1.Now()
	patch, err := json.Marshal(map[string]any{"status": map[string]any{"conditions": []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: now},
		{Type: corev1.PodReady, Status: ready, LastTransitionTime: now},
		{Type: corev1.ContainersReady, Status: ready, LastTransitionTime: now},
	}}})
	require.NoError(t, err)
	_, err = client.CoreV1().Pods(pod.Namespace).Patch(context.Background(), pod.Name, types.StrategicMergePatchType, patch,
		metav1.PatchOptions{FieldManager: "kubelet"}, "status")
	require.NoError(t, err)
}

func mustApply(t *testing.T, client kubernetes.Interface, pod *corev1.Pod, uid types.UID, manager string, conditions ...corev1.PodCondition) *corev1.Pod {
	t.Helper()
	written, err := applyTestConditions(context.Background(), client, pod, uid, "", manager, nil, conditions...)
	require.NoError(t, err)
	return written
}

func read(t *testing.T, client kubernetes.Interface, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	got, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return got
}

func condition(pod *corev1.Pod, conditionType corev1.PodConditionType) *corev1.PodCondition {
	return find(pod, conditionType)
}

// owners returns the field managers that own the condition of a type.
func owners(t *testing.T, pod *corev1.Pod, conditionType corev1.PodConditionType) []string {
	t.Helper()
	key := fmt.Sprintf(`k:{"type":%q}`, conditionType)
	var managers []string
	for _, entry := range pod.ManagedFields {
		if entry.Subresource != "status" || entry.FieldsV1 == nil {
			continue
		}
		var fields struct {
			Status struct {
				Conditions map[string]json.RawMessage `json:"f:conditions"`
			} `json:"f:status"`
		}
		require.NoError(t, json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields))
		if _, ok := fields.Status.Conditions[key]; ok {
			managers = append(managers, entry.Manager)
		}
	}
	return managers
}

func started() corev1.PodCondition {
	return corev1.PodCondition{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, Reason: "RestoreStarted"}
}

func pending() corev1.PodCondition {
	return restored(corev1.ConditionFalse, "GroupPending")
}

func restored(status corev1.ConditionStatus, reason string) corev1.PodCondition {
	return corev1.PodCondition{Type: podcontract.RestoredCondition, Status: status, Reason: reason, Message: reason}
}

func groupFailed(reason string) corev1.PodCondition {
	return corev1.PodCondition{Type: podcontract.GroupRestoreFailedCondition, Status: corev1.ConditionTrue, Reason: reason, Message: reason}
}

// countingClient counts the Pod reads of an Apply.
type countingClient struct {
	kubernetes.Interface
	gets atomic.Int32
}

func (c *countingClient) CoreV1() typedcorev1.CoreV1Interface {
	return countingCoreV1{CoreV1Interface: c.Interface.CoreV1(), gets: &c.gets}
}

type countingCoreV1 struct {
	typedcorev1.CoreV1Interface
	gets *atomic.Int32
}

func (c countingCoreV1) Pods(namespace string) typedcorev1.PodInterface {
	return countingPods{PodInterface: c.CoreV1Interface.Pods(namespace), gets: c.gets}
}

type countingPods struct {
	typedcorev1.PodInterface
	gets *atomic.Int32
}

func (p countingPods) Get(ctx context.Context, name string, options metav1.GetOptions) (*corev1.Pod, error) {
	p.gets.Add(1)
	return p.PodInterface.Get(ctx, name, options)
}
