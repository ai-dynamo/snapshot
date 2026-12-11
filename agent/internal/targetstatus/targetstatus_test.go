// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package targetstatus

import (
	"context"
	"testing"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func targetPod(conditions ...corev1.PodCondition) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "target", Namespace: "inference", UID: "pod-uid", ResourceVersion: "41"},
		Status:     corev1.PodStatus{Conditions: conditions},
	}
}

func TestConfigurationIsFencedOnTheReadPod(t *testing.T) {
	cfg := configuration(targetPod(), []corev1.PodCondition{
		{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: "GroupPending", Message: "waiting"},
	})
	assert.Equal(t, "pod-uid", string(*cfg.UID))
	assert.Equal(t, "41", *cfg.ResourceVersion)
	require.Len(t, cfg.Status.Conditions, 1)
	assert.Equal(t, "GroupPending", *cfg.Status.Conditions[0].Reason)
	assert.False(t, cfg.Status.Conditions[0].LastTransitionTime.IsZero())
}

func TestConfigurationKeepsTheTransitionTimeOfAnUnchangedStatus(t *testing.T) {
	then := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	pod := targetPod(corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: "GroupPending", LastTransitionTime: then})

	same := configuration(pod, []corev1.PodCondition{
		{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress},
	})
	assert.True(t, then.Equal(same.Status.Conditions[0].LastTransitionTime), "a new reason keeps the status's time")

	changed := configuration(pod, []corev1.PodCondition{
		{Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded},
	})
	assert.True(t, changed.Status.Conditions[0].LastTransitionTime.After(then.Time), "a new status moves the time")
}

func TestConfigurationCarriesTheGroupsReasonForward(t *testing.T) {
	groupFailed := corev1.PodCondition{Type: podcontract.GroupRestoreFailedCondition, Status: corev1.ConditionTrue,
		Reason: "PodIPChanged", LastTransitionTime: metav1.Now()}
	restored := corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonFailed}

	cfg := configuration(targetPod(groupFailed), reportConditions(targetPod(groupFailed), restored, ""))
	require.Len(t, cfg.Status.Conditions, 2)
	assert.Equal(t, "PodIPChanged", *cfg.Status.Conditions[1].Reason)

	cfg = configuration(targetPod(groupFailed), []corev1.PodCondition{
		{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue},
	})
	assert.Len(t, cfg.Status.Conditions, 1, "only the restore field manager owns the group's reason")
}

func TestRecordStartedRejectsAnAlreadyStartedPod(t *testing.T) {
	client := fake.NewClientset()
	pod := targetPod(corev1.PodCondition{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue})
	_, err := NewWriter(client).RecordStarted(t.Context(), pod, Fence{UID: pod.UID})
	require.ErrorContains(t, err, "already recorded RestoreStarted")
	assert.Empty(t, client.Actions(), "a refused write reaches no API server")
}

func TestApplyRefusesAnotherPod(t *testing.T) {
	client := fake.NewClientset()
	pod := targetPod()
	_, err := applyTestConditions(context.Background(), client, pod, "pinned-uid", "", RestoreFieldManager, nil,
		corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse})
	require.ErrorIs(t, err, ErrReplaced)
	assert.Empty(t, client.Actions())
}

func applyTestConditions(ctx context.Context, client kubernetes.Interface, pod *corev1.Pod, uid, attempt types.UID, manager string,
	pin *snapshotv1alpha1.PodGroupRestoreContainerStatus, conditions ...corev1.PodCondition) (*corev1.Pod, error) {
	return writeTestConditions(ctx, client, pod, Fence{UID: uid, Attempt: attempt, Container: pin}, manager, conditions...)
}

func writeTestConditions(ctx context.Context, client kubernetes.Interface, pod *corev1.Pod, fence Fence, manager string, conditions ...corev1.PodCondition) (*corev1.Pod, error) {
	writer := NewWriter(client)
	if manager == startedFieldManager {
		return writer.RecordStarted(ctx, pod, fence)
	}
	groupReason := ""
	if len(conditions) > 1 {
		groupReason = conditions[1].Reason
	}
	written, _, err := writer.Report(ctx, pod, fence, conditions[0], groupReason)
	return written, err
}

// TestReportSkipsTerminalPod checks the transition evidence used by Events.
func TestReportSkipsTerminalPod(t *testing.T) {
	succeeded := corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded,
	}
	for _, tc := range []struct {
		name   string
		report corev1.PodCondition
	}{
		{name: "duplicate success", report: succeeded},
		{name: "late failure", report: corev1.PodCondition{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonFailed,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewClientset()
			pod := targetPod(succeeded)
			before := pod.DeepCopy()
			current, applied, err := NewWriter(client).Report(t.Context(), pod, Fence{UID: pod.UID}, tc.report, "")
			require.NoError(t, err)
			assert.Equal(t, before, current)
			assert.False(t, applied)
			assert.Empty(t, client.Actions())
		})
	}
}
