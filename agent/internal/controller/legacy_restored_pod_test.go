// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"path"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

var legacyRestoreEndedAt = metav1.NewTime(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))

// legacyRestoredPod returns a Pod whose restore an older agent ended at
// legacyRestoreEndedAt, with no RestoreContainerIDsAnnotation, and whose main
// container started at startedAt and has gate as its startup probe.
func legacyRestoredPod(status corev1.ConditionStatus, reason, message string, startedAt time.Time, gate string) *corev1.Pod {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: status, Reason: reason, Message: message,
		LastTransitionTime: legacyRestoreEndedAt,
	})
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(startedAt)
	pod.Spec.Containers[0].StartupProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
		Command: []string{"cat", gate},
	}}}
	return pod
}

const legacyRestoreGate = podcontract.SnapshotControlMountPath + "/" + podcontract.RestoreCompleteFile

var restoreGate = path.Join(podcontract.RestoreSentinelDirPath, podcontract.RestoreCompleteFile)

type legacyRestoredPodRun struct {
	failed   []int
	restores int
}

func runLegacyRestoredPod(t *testing.T, pod *corev1.Pod) (*NodeController, *legacyRestoredPodRun) {
	t.Helper()
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	run := &legacyRestoredPodRun{}
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		if name == podcontract.RestoreFailedFile {
			run.failed = append(run.failed, pid)
		}
		return nil
	}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		run.restores++
		return executor.RestoreResult{}, nil
	}
	processQueuedRestorePod(t, w, pod)
	return w, run
}

// See SNEP-999, Temporary checks for upgrades.
func TestAPodAnOlderAgentRestoredIsLeftAlone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status corev1.ConditionStatus
		reason string
	}{
		{name: "restored", status: corev1.ConditionTrue, reason: podcontract.RestoreReasonSucceeded},
		{name: "failed", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := legacyRestoredPod(tc.status, tc.reason, "", legacyRestoreEndedAt.Add(-time.Minute), legacyRestoreGate)

			w, run := runLegacyRestoredPod(t, pod)

			condition := restoredPodCondition(livePod(t, w, pod))
			require.NotNil(t, condition)
			assert.Equal(t, tc.reason, condition.Reason)
			assert.Zero(t, run.restores)
			assert.Empty(t, run.failed)
			assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Nil(t, eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
		})
	}
}

// See SNEP-999, Temporary checks for upgrades.
func TestAPodAnOlderAgentRestoredFailsWhenItCannotContinue(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       corev1.ConditionStatus
		reason, gate string
		startedAfter bool
		wantFailed   []int
	}{
		{name: "container started after the restore", status: corev1.ConditionTrue, reason: podcontract.RestoreReasonSucceeded,
			gate: legacyRestoreGate, startedAfter: true, wantFailed: []int{4242}},
		{name: "container started after the failed restore", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed,
			gate: legacyRestoreGate, startedAfter: true, wantFailed: []int{4242}},
		{name: "gate reads the new path", status: corev1.ConditionTrue, reason: podcontract.RestoreReasonSucceeded,
			gate: restoreGate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startedAt := legacyRestoreEndedAt.Add(-time.Minute)
			if tc.startedAfter {
				startedAt = legacyRestoreEndedAt.Add(time.Minute)
			}
			pod := legacyRestoredPod(tc.status, tc.reason, "", startedAt, tc.gate)

			w, run := runLegacyRestoredPod(t, pod)

			condition := restoredPodCondition(livePod(t, w, pod))
			require.NotNil(t, condition)
			assert.Equal(t, corev1.ConditionFalse, condition.Status)
			assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
			assert.Equal(t, legacyRestoredPodMessage, condition.Message)
			assert.Equal(t, tc.wantFailed, run.failed)
			assert.Zero(t, run.restores)
			event := eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed)
			require.NotNil(t, event)
			assert.Equal(t, corev1.EventTypeWarning, event.Type)
			assert.Contains(t, event.Message, "container(s) main")
		})
	}
}

// See SNEP-999, Temporary checks for upgrades.
func TestAFailedPodAnOlderAgentRestoredEndsEachContainerThatStartsAgain(t *testing.T) {
	pod := legacyRestoredPod(corev1.ConditionFalse, podcontract.RestoreReasonFailed, legacyRestoredPodMessage,
		legacyRestoreEndedAt.Add(time.Hour), legacyRestoreGate)

	w, run := runLegacyRestoredPod(t, pod)

	assert.Equal(t, []int{4242}, run.failed)
	assert.False(t, hasPodStatusApply(w), "the condition already says to delete the Pod")
	assert.Nil(t, eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
}

// See SNEP-999, Temporary checks for upgrades.
func TestAPodAnOlderAgentRestoredFailsOnlyOnceEachContainerThatStartedAgainIsEnded(t *testing.T) {
	pod := legacyRestoredPod(corev1.ConditionTrue, podcontract.RestoreReasonSucceeded, "",
		legacyRestoreEndedAt.Add(time.Minute), legacyRestoreGate)
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	writeErr := errors.New("the container's filesystem is unavailable")
	var failed []int
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		if writeErr != nil {
			return writeErr
		}
		if name == podcontract.RestoreFailedFile {
			failed = append(failed, pid)
		}
		return nil
	}

	assert.True(t, w.failLegacyRestoredPod(context.Background(), pod))
	assert.False(t, hasPodStatusApply(w), "a condition write would hide the container from the next run")

	writeErr = nil
	assert.False(t, w.failLegacyRestoredPod(context.Background(), livePod(t, w, pod)))

	assert.Equal(t, []int{4242}, failed)
	condition := restoredPodCondition(livePod(t, w, pod))
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, legacyRestoredPodMessage, condition.Message)
}

// See SNEP-999, Finding a container that started again.
func TestAGroupRestorePodWhoseContainerStartsAgainIsLeftAlone(t *testing.T) {
	pod := legacyRestoredPod(corev1.ConditionTrue, podcontract.RestoreReasonSucceeded, "",
		legacyRestoreEndedAt.Add(time.Minute), restoreGate)
	delete(pod.Annotations, podcontract.RestoreFromAnnotation)
	pod.Annotations[podcontract.RestoreFromGroupAnnotation] = "pair"
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=first"

	w, run := runLegacyRestoredPod(t, pod)

	condition := restoredPodCondition(livePod(t, w, pod))
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
	assert.Zero(t, run.restores)
	assert.Empty(t, run.failed)
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
}

// See SNEP-999, Temporary checks for upgrades.
func TestAPodRefusedAsAGroupMemberIsNotTakenForOneAnOlderAgentRestored(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	snapshot.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{
		ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "captured-pair", UID: "group-content-uid"},
		MemberID:       "leader",
	}
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	var written []string
	w.writeRestoreSentinelFn = func(_ int, name string, _ []byte) error {
		written = append(written, name)
		return nil
	}
	require.False(t, w.reconcileRestorePod(t.Context(), pod))
	live := livePod(t, w, pod)
	refused := restoredPodCondition(live)
	require.NotNil(t, refused)
	require.Equal(t, podcontract.RestoreReasonIncompatible, refused.Reason)
	live.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(refused.LastTransitionTime.Add(time.Minute))
	live, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{})
	require.NoError(t, err)

	processQueuedRestorePod(t, w, live)

	condition := restoredPodCondition(livePod(t, w, pod))
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason)
	assert.Equal(t, refused.Message, condition.Message)
	assert.Empty(t, written)
	assert.Nil(t, eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
}
