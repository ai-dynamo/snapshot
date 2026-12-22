//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	controllerconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

const groupFlowNode = "node-a"

// startPodGroupManager runs the production controller setup against a real API server.
func startPodGroupManager(t *testing.T, formationTimeout time.Duration, prepare func(client.Client)) client.Client {
	t.Helper()
	env := &envtest.Environment{}
	for _, manifest := range crds.All() {
		definition := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, yaml.Unmarshal([]byte(manifest), definition))
		env.CRDs = append(env.CRDs, definition)
	}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme, Cache: operatorCacheOptions(), Metrics: metricsserver.Options{BindAddress: "0"},
		// Each test starts a separate manager in this process.
		Controller: controllerconfig.Controller{SkipNameValidation: ptr.To(true)},
	})
	require.NoError(t, err)
	agentLabels := labels.Set{"app": "snapshot-agent"}
	require.NoError(t, setupPodGroupControllers(mgr, &podGroupConfig{
		enabled: true, agentNamespace: metav1.NamespaceDefault,
		formationTimeout: formationTimeout, restoreDeadline: time.Minute,
	}, labels.SelectorFromSet(agentLabels)))

	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	if prepare != nil {
		prepare(cl)
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Start(t.Context()) }()
	t.Cleanup(func() { assert.NoError(t, <-done) })
	syncCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	require.True(t, mgr.GetCache().WaitForCacheSync(syncCtx))

	agent := groupFlowPod("snapshot-agent")
	agent.Labels = agentLabels
	agent.Annotations = map[string]string{v1alpha1.PodGroupProtocolsAnnotation: v1alpha1.PodGroupProtocolVersion}
	require.NoError(t, cl.Create(t.Context(), agent))
	agent.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, cl.Status().Update(t.Context(), agent))
	return cl
}

// groupFlowPod builds a scheduled Pod whose status the test reports as the kubelet.
func groupFlowPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: name},
		Spec: corev1.PodSpec{
			NodeName:      groupFlowNode,
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "main", Image: "workload", Command: []string{"sleep", "infinity"}}},
		},
	}
}

// waitForGroupObject checks persisted state through the API independently of the manager cache.
func waitForGroupObject(t *testing.T, cl client.Client, key client.ObjectKey, obj client.Object, check func(*assert.CollectT)) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		if assert.NoError(c, cl.Get(t.Context(), key, obj)) {
			check(c)
		}
	}, 15*time.Second, 25*time.Millisecond, "%T %s", obj, key)
}

// waitForGroupObjectDeletion waits for the original object to disappear.
func waitForGroupObjectDeletion(t *testing.T, cl client.Client, obj client.Object) {
	t.Helper()
	key := client.ObjectKeyFromObject(obj)
	uid := obj.GetUID()
	live := obj.DeepCopyObject().(client.Object)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		err := cl.Get(t.Context(), key, live)
		if !apierrors.IsNotFound(err) && assert.NoError(c, err) {
			assert.True(c, uid != "" && live.GetUID() != uid, "%T %s with UID %s should be gone", obj, key, uid)
		}
	}, 15*time.Second, 25*time.Millisecond)
}

// checkpointGroup creates a request and reports progress as the PodSnapshot controller and agent.
func checkpointGroup(t *testing.T, cl client.Client, name string) (*v1alpha1.PodGroupSnapshot, []*v1alpha1.PodSnapshotContent) {
	t.Helper()
	group := &v1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: name},
		Spec:       v1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 60},
	}
	t.Log("Create the group and wait for the record and both source pins")
	for _, id := range []string{"a", "b"} {
		pod := groupFlowPod(name + "-source-" + id)
		require.NoError(t, cl.Create(t.Context(), pod))
		group.Spec.Members = append(group.Spec.Members, v1alpha1.PodGroupSnapshotMember{
			ID: id, Source: v1alpha1.PodSnapshotSource{PodRef: &v1alpha1.PodReference{
				Name: pod.Name, UID: pod.UID, Containers: []string{"main"},
			}},
		})
	}
	require.NoError(t, cl.Create(t.Context(), group))
	key := client.ObjectKeyFromObject(group)
	waitForGroupObject(t, cl, key, group, func(c *assert.CollectT) {
		if assert.NotNil(c, group.Status.BoundGroupContentRef) && assert.Len(c, group.Status.Members, 2) {
			for i, member := range group.Status.Members {
				if assert.NotNil(c, member.SourcePod) {
					assert.Equal(c, group.Spec.Members[i].Source.PodRef.UID, member.SourcePod.UID)
					assert.Equal(c, groupFlowNode, member.SourcePod.NodeName)
				}
			}
		}
	})

	t.Log("Bind the child PodSnapshots to their member contents")
	var contents []*v1alpha1.PodSnapshotContent
	for _, member := range group.Spec.Members {
		snap := &v1alpha1.PodSnapshot{}
		snapKey := client.ObjectKey{Namespace: group.Namespace, Name: group.Name + "." + member.ID}
		waitForGroupObject(t, cl, snapKey, snap, func(c *assert.CollectT) {
			assert.True(c, metav1.IsControlledBy(snap, group))
			assert.Equal(c, member.Source.PodRef.UID, snap.Spec.Source.PodRef.UID)
		})
		content := &v1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: group.Name + "-member-" + member.ID},
			Spec: v1alpha1.PodSnapshotContentSpec{
				PodSnapshotRef: &v1alpha1.PodSnapshotReference{Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID},
				Source:         &v1alpha1.PodSnapshotContentSource{PodRef: *snap.Spec.Source.PodRef, NodeName: groupFlowNode},
				PodGroup:       snap.Spec.PodGroup,
			},
		}
		require.NoError(t, cl.Create(t.Context(), content))
		snap.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
		require.NoError(t, cl.Status().Update(t.Context(), snap))
		contents = append(contents, content)
	}
	record := &v1alpha1.PodGroupSnapshotContent{}
	recordKey := client.ObjectKey{Name: group.Status.BoundGroupContentRef.Name}
	waitForGroupObject(t, cl, recordKey, record, func(c *assert.CollectT) {
		assert.Equal(c, group.Status.BoundGroupContentRef.UID, record.UID)
		assert.Len(c, record.Status.Members, len(contents))
	})

	t.Log("Report that checkpoint work started and wait for admission")
	for _, content := range contents {
		reportCheckpointCondition(t, cl, content, v1alpha1.PodSnapshotConditionStarted, "Started")
	}
	waitForGroupObject(t, cl, key, group, func(c *assert.CollectT) {
		assert.True(c, meta.IsStatusConditionTrue(group.Status.Conditions, v1alpha1.PodGroupConditionAdmitted))
	})

	t.Log("Report success and wait for both the record and request to become Ready")
	for _, content := range contents {
		reportCheckpointCondition(t, cl, content, v1alpha1.PodSnapshotConditionReady, "Checkpointed")
	}
	waitForGroupObject(t, cl, recordKey, record, func(c *assert.CollectT) {
		assert.True(c, meta.IsStatusConditionTrue(record.Status.Conditions, v1alpha1.PodGroupConditionReady))
	})
	waitForGroupObject(t, cl, key, group, func(c *assert.CollectT) {
		assert.True(c, meta.IsStatusConditionTrue(group.Status.Conditions, v1alpha1.PodGroupConditionReady))
		if assert.Len(c, group.Status.Members, len(contents)) {
			for _, member := range group.Status.Members {
				assert.Equal(c, v1alpha1.CheckpointPhaseCheckpointed, member.Phase)
			}
		}
	})
	return group, contents
}

// reportCheckpointCondition updates a member content as the node agent would.
func reportCheckpointCondition(t *testing.T, cl client.Client, content *v1alpha1.PodSnapshotContent, kind, reason string) {
	t.Helper()
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{Type: kind, Status: metav1.ConditionTrue, Reason: reason})
	require.NoError(t, cl.Status().Update(t.Context(), content))
}

// TestPodGroupControllerFlows runs the capture and restore lifecycles through
// the operator's watches and the API server's CRD validation.
func TestPodGroupControllerFlows(t *testing.T) {
	abandoned := &v1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  metav1.NamespaceDefault,
			Name:       "manually-deleted-abandoned",
			Finalizers: []string{v1alpha1.PodGroupInUseFinalizer},
		},
		Spec: v1alpha1.PodGroupRestoreSpec{
			SnapshotRef:             v1alpha1.ObjectIdentity{Name: "source", UID: "source-uid"},
			Selector:                metav1.LabelSelector{MatchLabels: map[string]string{"replica": "abandoned"}},
			FormationTimeoutSeconds: 60,
			DeadlineSeconds:         60,
		},
	}
	cl := startPodGroupManager(t, time.Minute, func(cl client.Client) {
		// Delete manually before the controller can see the empty attempt.
		require.NoError(t, cl.Create(t.Context(), abandoned))
		require.NoError(t, cl.Delete(t.Context(), abandoned))
		require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(abandoned), abandoned))
		require.False(t, abandoned.DeletionTimestamp.IsZero())
		require.Contains(t, abandoned.Finalizers, v1alpha1.PodGroupInUseFinalizer)
	})
	t.Run("capture", func(t *testing.T) { testPodGroupSnapshotFlow(t, cl) })
	t.Run("restore", func(t *testing.T) {
		t.Run("automatic cleanup", func(t *testing.T) { testPodGroupRestoreFlow(t, cl, "restore-auto", false) })
		t.Run("delete after start", func(t *testing.T) { testPodGroupRestoreFlow(t, cl, "restore-started", true) })
		t.Run("delete before formation", func(t *testing.T) { testDeleteFormingRestore(t, cl) })
		t.Run("delete abandoned attempt", func(t *testing.T) {
			t.Log("Wait for the manager to release the manually deleted attempt")
			waitForGroupObjectDeletion(t, cl, abandoned)
		})
		t.Run("replace abandoned attempt", func(t *testing.T) { testReplaceAbandonedRestore(t, cl) })
	})
}

func testPodGroupSnapshotFlow(t *testing.T, cl client.Client) {

	t.Run("delete bound record", func(t *testing.T) {
		group, contents := checkpointGroup(t, cl, "normal")
		t.Log("Delete a member content and wait for ArtifactUnavailable")
		require.NoError(t, cl.Delete(t.Context(), contents[0]))
		waitForGroupObject(t, cl, client.ObjectKeyFromObject(group), group, func(c *assert.CollectT) {
			ready := meta.FindStatusCondition(group.Status.Conditions, v1alpha1.PodGroupConditionReady)
			if assert.NotNil(c, ready) {
				assert.Equal(c, metav1.ConditionFalse, ready.Status)
				assert.Equal(c, v1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
			}
		})

		t.Log("Delete the group and verify its bound record is gone")
		record := &v1alpha1.PodGroupSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: group.Status.BoundGroupContentRef.Name}}
		require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(record), record))
		require.NoError(t, cl.Delete(t.Context(), group))
		waitForGroupObjectDeletion(t, cl, group)
		waitForGroupObjectDeletion(t, cl, record)
	})

	t.Run("preserve replacement record", func(t *testing.T) {
		group, _ := checkpointGroup(t, cl, "replaced")
		t.Log("Replace the bound record under its original name")
		key := client.ObjectKey{Name: group.Status.BoundGroupContentRef.Name}
		record := &v1alpha1.PodGroupSnapshotContent{}
		require.NoError(t, cl.Get(t.Context(), key, record))
		replacement := &v1alpha1.PodGroupSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: record.Name}, Spec: record.Spec}
		require.NoError(t, cl.Delete(t.Context(), record))
		waitForGroupObjectDeletion(t, cl, record)
		require.NoError(t, cl.Create(t.Context(), replacement))
		require.NotEqual(t, group.Status.BoundGroupContentRef.UID, replacement.UID)

		t.Log("Delete the request and verify the replacement is preserved")
		require.NoError(t, cl.Delete(t.Context(), group))
		waitForGroupObjectDeletion(t, cl, group)
		require.NoError(t, cl.Get(t.Context(), key, record))
		assert.Equal(t, replacement.UID, record.UID)
	})
}

// restoreFlowPod creates and shapes a destination for one member of the replica.
func restoreFlowPod(t *testing.T, cl client.Client, snapshot, id string) *corev1.Pod {
	t.Helper()
	pod := newRestoreFlowPod(t, snapshot, id)
	require.NoError(t, cl.Create(t.Context(), pod))
	return pod
}

func newRestoreFlowPod(t *testing.T, snapshot, id string) *corev1.Pod {
	t.Helper()
	pod := groupFlowPod(snapshot + "-restore-" + id)
	pod.Labels = map[string]string{"replica": snapshot, "member": id}
	pod, err := podcontract.BuildGroupTarget(pod, podcontract.GroupTargetRequest{
		SnapshotName: snapshot, GroupLabelKeys: []string{"replica"}, MemberLabelKey: "member", DestinationContainer: "main",
	}, podcontract.Options{})
	require.NoError(t, err)
	return pod
}

// waitForRestoreAttempt follows the live Pod's claim and checks the attempt that owns it.
func waitForRestoreAttempt(t *testing.T, cl client.Client, pod *corev1.Pod) *v1alpha1.PodGroupRestore {
	t.Helper()
	var attempt *v1alpha1.PodGroupRestore
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var attempts v1alpha1.PodGroupRestoreList
		if assert.NoError(c, cl.Get(t.Context(), client.ObjectKeyFromObject(pod), pod)) &&
			assert.NoError(c, cl.List(t.Context(), &attempts, client.InNamespace(pod.Namespace))) {
			for i := range attempts.Items {
				if string(attempts.Items[i].UID) == pod.Annotations[podcontract.RestoreGroupUIDAnnotation] {
					attempt = &attempts.Items[i]
					return
				}
			}
			c.Errorf("waiting for a restore claim on %s", pod.Name)
		}
	}, 15*time.Second, 25*time.Millisecond)
	return attempt
}

func testPodGroupRestoreFlow(t *testing.T, cl client.Client, name string, deleteStarted bool) {
	group, _ := checkpointGroup(t, cl, name)

	t.Log("Create two restore Pods and wait for them to be recorded and claimed")
	pods := []*corev1.Pod{restoreFlowPod(t, cl, group.Name, "a"), restoreFlowPod(t, cl, group.Name, "b")}
	attempt := waitForRestoreAttempt(t, cl, pods[0])
	assert.Equal(t, attempt.UID, waitForRestoreAttempt(t, cl, pods[1]).UID)
	key := client.ObjectKeyFromObject(attempt)
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		assert.NotNil(c, attempt.Status.FormationStartTime)
		assert.Len(c, attempt.Status.Pods, len(pods))
		assert.Nil(c, attempt.Status.FormedTime)
	})

	t.Log("Report running destinations and wait for membership and runtime pins")
	for i, pod := range pods {
		pod.Status.PodIP = fmt.Sprintf("192.0.2.%d", i+1)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "main", Image: "workload", ImageID: "workload", ContainerID: "containerd://" + pod.Name,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}}
		require.NoError(t, cl.Status().Update(t.Context(), pod))
	}
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		assert.True(c, meta.IsStatusConditionTrue(attempt.Status.Conditions, v1alpha1.PodGroupConditionFormed))
		assert.Equal(c, group.Status.BoundGroupContentRef, attempt.Status.GroupContentRef)
		if assert.Len(c, attempt.Status.Members, 2) {
			for i, member := range attempt.Status.Members {
				assert.Equal(c, pods[i].UID, member.Pod.UID)
				assert.Equal(c, groupFlowNode, member.NodeName)
				assert.Equal(c, pods[i].Status.PodIP, member.TargetPodIP)
				if assert.Len(c, member.Containers, 1) {
					assert.Equal(c, pods[i].Status.ContainerStatuses[0].ContainerID, member.Containers[0].ContainerID)
				}
			}
		}
	})

	t.Log("Report RestoreStarted and wait for the attempt to commit")
	for _, pod := range pods {
		pod.Status.Conditions = []corev1.PodCondition{{
			Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}}
		require.NoError(t, cl.Status().Update(t.Context(), pod))
	}
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		assert.True(c, meta.IsStatusConditionTrue(attempt.Status.Conditions, v1alpha1.PodGroupConditionAdmitted))
	})

	if deleteStarted {
		t.Log("Delete the attempt while the members are restoring")
		require.NoError(t, cl.Delete(t.Context(), attempt))
		waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
			assert.False(c, attempt.DeletionTimestamp.IsZero())
			assert.Contains(c, attempt.Finalizers, v1alpha1.PodGroupInUseFinalizer)
			assert.False(c, meta.IsStatusConditionTrue(attempt.Status.Conditions, v1alpha1.PodGroupConditionFailed))
		})
	}

	t.Log("Report one release and one member failure")
	pods[0].Status.Conditions = append(pods[0].Status.Conditions, corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded,
	})
	pods[1].Status.Conditions = append(pods[1].Status.Conditions, corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonFailed,
	})
	for _, pod := range pods {
		require.NoError(t, cl.Status().Update(t.Context(), pod))
	}
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		failed := meta.FindStatusCondition(attempt.Status.Conditions, v1alpha1.PodGroupConditionFailed)
		if assert.NotNil(c, failed) {
			assert.Equal(c, v1alpha1.PodGroupReasonMemberFailed, failed.Reason)
			assert.Equal(c, v1alpha1.RestorePhaseReleased, attempt.Status.Members[0].Phase)
			assert.Equal(c, v1alpha1.RestorePhaseFailed, attempt.Status.Members[1].Phase)
			assert.Contains(c, attempt.Finalizers, v1alpha1.PodGroupInUseFinalizer)
		}
	})

	t.Log("Retire the failed Pod and verify the released Pod still holds the attempt")
	require.NoError(t, cl.Delete(t.Context(), pods[1], client.GracePeriodSeconds(0)))
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		if assert.Len(c, attempt.Status.Pods, 1) {
			assert.Equal(c, pods[0].UID, attempt.Status.Pods[0].UID)
		}
		assert.Contains(c, attempt.Finalizers, v1alpha1.PodGroupInUseFinalizer)
	})
	require.NoError(t, cl.Delete(t.Context(), pods[0], client.GracePeriodSeconds(0)))
	waitForGroupObjectDeletion(t, cl, attempt)
}

// testDeleteFormingRestore checks that a cancelled attempt stays visible while
// its claimed Pod exists and that deletion wakes the waiting Pod's creator.
func testDeleteFormingRestore(t *testing.T, cl client.Client) {
	group, _ := checkpointGroup(t, cl, "restore-forming")
	pod := restoreFlowPod(t, cl, group.Name, "a")
	attempt := waitForRestoreAttempt(t, cl, pod)
	waiting := newRestoreFlowPod(t, group.Name, "b")
	waiting.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main,main=extra"
	require.NoError(t, cl.Create(t.Context(), waiting))
	waitForGroupObject(t, cl, client.ObjectKeyFromObject(attempt), attempt, func(c *assert.CollectT) {
		assert.Len(c, attempt.Status.Pods, 2)
	})

	t.Log("Delete the attempt and wait for cancellation with the claim still present")
	require.NoError(t, cl.Delete(t.Context(), attempt))
	waitForGroupObject(t, cl, client.ObjectKeyFromObject(attempt), attempt, func(c *assert.CollectT) {
		failed := meta.FindStatusCondition(attempt.Status.Conditions, v1alpha1.PodGroupConditionFailed)
		if assert.NotNil(c, failed) {
			assert.Equal(c, metav1.ConditionTrue, failed.Status)
			assert.Equal(c, v1alpha1.PodGroupReasonCancelled, failed.Reason)
			assert.Contains(c, attempt.Finalizers, v1alpha1.PodGroupInUseFinalizer)
			assert.False(c, attempt.DeletionTimestamp.IsZero())
		}
	})
	waitForRestorePendingEvent(t, cl, waiting, attempt.Name)

	t.Log("Delete the claimed Pod and wait for finalization")
	require.NoError(t, cl.Delete(t.Context(), pod, client.GracePeriodSeconds(0)))
	waitForGroupObjectDeletion(t, cl, attempt)
}

// TestRestoreDeletionWithUnclaimedDuplicate checks that an unclaimed stray
// cannot hold an explicitly deleted attempt's name.
func TestRestoreDeletionWithUnclaimedDuplicate(t *testing.T) {
	cl := startPodGroupManager(t, 2*time.Second, nil)
	group, _ := checkpointGroup(t, cl, "restore-duplicate")
	pod := newRestoreFlowPod(t, group.Name, "a")
	pod.Spec.NodeName = ""
	require.NoError(t, cl.Create(t.Context(), pod))
	attempt := waitForRestoreAttempt(t, cl, pod)
	key, previousUID := client.ObjectKeyFromObject(attempt), attempt.UID

	stray := newRestoreFlowPod(t, group.Name, "a")
	stray.Name += "-stray"
	stray.Spec.NodeName = ""
	stray.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main,main=extra"
	require.NoError(t, cl.Create(t.Context(), stray))
	assertDuplicate := func(c *assert.CollectT) {
		formed := meta.FindStatusCondition(attempt.Status.Conditions, v1alpha1.PodGroupConditionFormed)
		if assert.NotNil(c, formed) {
			assert.Equal(c, metav1.ConditionFalse, formed.Status)
			assert.Equal(c, v1alpha1.PodGroupReasonDuplicateMember, formed.Reason)
			assert.Contains(c, formed.Message, stray.Name)
		}
	}
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		assertDuplicate(c)
		assert.Nil(c, attempt.Status.FormationStartTime)
	})

	t.Log("Schedule the claimed Pod to start the formation clock")
	require.NoError(t, cl.SubResource("binding").Create(t.Context(), pod, &corev1.Binding{
		ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID},
		Target:     corev1.ObjectReference{Kind: "Node", Name: groupFlowNode},
	}))
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		failed := meta.FindStatusCondition(attempt.Status.Conditions, v1alpha1.PodGroupConditionFailed)
		if assert.NotNil(c, failed) {
			assert.Equal(c, metav1.ConditionTrue, failed.Status)
			assert.Equal(c, v1alpha1.PodGroupReasonFormationTimeout, failed.Reason)
		}
		assertDuplicate(c)
	})
	waitForRestorePendingEvent(t, cl, stray, attempt.Name)

	t.Log("Retire the claimed Pod and delete the attempt while the stray remains")
	require.NoError(t, cl.Delete(t.Context(), pod, client.GracePeriodSeconds(0)))
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		if assert.Len(c, attempt.Status.Pods, 1) {
			assert.Equal(c, stray.UID, attempt.Status.Pods[0].UID)
			assert.False(c, attempt.Status.Pods[0].Claimed)
		}
		assert.True(c, attempt.DeletionTimestamp.IsZero())
	})
	require.NoError(t, cl.Delete(t.Context(), attempt, client.Preconditions{UID: &previousUID}))
	waitForGroupObjectDeletion(t, cl, attempt)

	t.Log("Check that the successor sees the stray as a duplicate")
	replacement := newRestoreFlowPod(t, group.Name, "a")
	replacement.Spec.NodeName = ""
	require.NoError(t, cl.Create(t.Context(), replacement))
	waitForGroupObject(t, cl, key, attempt, func(c *assert.CollectT) {
		assert.NotEqual(c, previousUID, attempt.UID)
		assertDuplicate(c)
	})
	require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(stray), stray))
	assert.NotContains(t, stray.Annotations, podcontract.RestoreGroupUIDAnnotation)
}

// waitForRestorePendingEvent observes the creator's diagnostic on the API server.
func waitForRestorePendingEvent(t *testing.T, cl client.Client, pod *corev1.Pod, attempt string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var events corev1.EventList
		err := cl.List(t.Context(), &events, client.InNamespace(pod.Namespace), client.MatchingFields{
			"involvedObject.uid": string(pod.UID), "reason": podcontract.RestoreReasonGroupPending,
		})
		if assert.NoError(c, err) && assert.NotEmpty(c, events.Items) {
			assert.Equal(c, corev1.EventTypeNormal, events.Items[0].Type)
			assert.Contains(c, events.Items[0].Message, attempt)
		}
	}, 15*time.Second, 25*time.Millisecond)
}

// testReplaceAbandonedRestore proves that watch events register a late Pod in
// a new attempt after the manager deletes the empty one under the same name.
func testReplaceAbandonedRestore(t *testing.T, cl client.Client) {
	group, _ := checkpointGroup(t, cl, "restore-abandoned")

	t.Log("Create an unscheduled Pod and observe its attempt before formation starts")
	first := newRestoreFlowPod(t, group.Name, "a")
	first.Spec.NodeName = ""
	require.NoError(t, cl.Create(t.Context(), first))
	attempt := waitForRestoreAttempt(t, cl, first)
	require.NotEmpty(t, attempt.UID)
	require.Nil(t, attempt.Status.FormationStartTime)
	previousUID := attempt.UID

	t.Log("Remove the unscheduled Pod and wait for automatic attempt deletion")
	require.NoError(t, cl.Delete(t.Context(), first, client.GracePeriodSeconds(0)))
	waitForGroupObjectDeletion(t, cl, first)
	waitForGroupObjectDeletion(t, cl, attempt)

	t.Log("Create a late Pod and verify it was recorded by the successor")
	pod := restoreFlowPod(t, cl, group.Name, "a")
	next := waitForRestoreAttempt(t, cl, pod)
	assert.Equal(t, attempt.Name, next.Name)
	assert.NotEqual(t, previousUID, next.UID)
	require.Len(t, next.Status.Pods, 1)
	assert.Equal(t, pod.UID, next.Status.Pods[0].UID)
}
