// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package retrystatus

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const testFieldManager = "snapshot-agent-restore"

func TestRoundTrip(t *testing.T) {
	deadline := time.Date(2026, time.November, 17, 12, 0, 0, 0, time.UTC)
	status := types.RestoreRetryStatus{
		"worker": {
			Attempt:    2,
			RetryLimit: 3,
			LastFailure: &types.FailureSummary{
				Step:  "preparing PageBroker restore",
				Cause: "PageBroker UNAVAILABLE: too many GPU connections",
			},
			RetryAt:     deadline.Add(-time.Hour),
			Deadline:    deadline,
			ContainerID: "containerd://worker",
			PodUID:      "pod-uid",
		},
		"sidecar": {
			Attempt:     1,
			RetryLimit:  0,
			LastFailure: &types.FailureSummary{Step: "staging artifact", Cause: "corrupt", SnapshotUnusable: true},
		},
		"loader": {Attempt: 1, RetryLimit: 2, Deadline: deadline, ContainerID: "containerd://loader", PodUID: "pod-uid"},
	}

	value, err := format(status)

	require.NoError(t, err)
	const want = `{"loader":{"attempt":1,"retryLimit":2,"deadline":"2026-11-17T12:00:00Z",` +
		`"containerID":"containerd://loader","podUID":"pod-uid"},` +
		`"sidecar":{"attempt":1,"retryLimit":0,` +
		`"lastFailure":{"step":"staging artifact","cause":"corrupt","snapshotUnusable":true}},` +
		`"worker":{"attempt":2,"retryLimit":3,` +
		`"lastFailure":{"step":"preparing PageBroker restore","cause":"PageBroker UNAVAILABLE: too many GPU connections"},` +
		`"retryAt":"2026-11-17T11:00:00Z","deadline":"2026-11-17T12:00:00Z",` +
		`"containerID":"containerd://worker","podUID":"pod-uid"}}`
	assert.Equal(t, want, value)
	parsed, err := parse(value)
	require.NoError(t, err)
	assert.Equal(t, status, parsed)
}

func TestParse(t *testing.T) {
	for name, tc := range map[string]struct {
		value   string
		wantErr string
	}{
		"an empty object":                {value: "{}"},
		"unknown fields are ignored":     {value: `{"main":{"attempt":1,"retryLimit":2,"lastFailure":{"step":"s","cause":"c"},"future":true}}`},
		"an attempt that has not failed": {value: `{"main":{"attempt":1,"retryLimit":2,"deadline":"2026-11-17T12:00:00Z","containerID":"c"}}`},
		"not JSON":                       {value: "attempt 2", wantErr: "parse " + Annotation},
		"a deadline that is not a time":  {value: `{"main":{"attempt":1,"retryLimit":2,"deadline":"soon"}}`, wantErr: "parse " + Annotation},
		"the wrong shape":                {value: `["main"]`, wantErr: "parse " + Annotation},
		"attempt 0":                      {value: `{"main":{"attempt":0,"retryLimit":2}}`, wantErr: "has attempt 0"},
		"a negative limit":               {value: `{"main":{"attempt":1,"retryLimit":-1}}`, wantErr: "retry limit -1"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parse(tc.value)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func newStorePod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace:   "test-ns",
		Name:        "restore",
		UID:         "restore-pod-uid",
		Annotations: map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"},
	}}
}

func newTestStore(pod *corev1.Pod) (*AnnotationStore, *fake.Clientset) {
	clientset := fake.NewClientset(pod.DeepCopy())
	return NewAnnotationStore(clientset, testFieldManager), clientset
}

func podRef(pod *corev1.Pod) PodRef {
	return PodRef{Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
}

// leaveStatus sets the Annotation an earlier agent left on the Pod.
func leaveStatus(t *testing.T, pod *corev1.Pod, status types.RestoreRetryStatus) {
	t.Helper()
	value, err := json.Marshal(status)
	require.NoError(t, err)
	pod.Annotations[Annotation] = string(value)
}

// applies returns the server-side applies to the Pod itself, not its status.
func applies(clientset *fake.Clientset) []clientgotesting.PatchAction {
	var applies []clientgotesting.PatchAction
	for _, action := range clientset.Actions() {
		patch, ok := action.(clientgotesting.PatchAction)
		if ok && patch.GetSubresource() == "" && patch.GetPatchType() == ktypes.ApplyPatchType {
			applies = append(applies, patch)
		}
	}
	return applies
}

func fieldManager(t *testing.T, action clientgotesting.PatchAction) string {
	t.Helper()
	withOptions, ok := action.(interface{ GetPatchOptions() metav1.PatchOptions })
	require.True(t, ok, "%T carries no patch options", action)
	return withOptions.GetPatchOptions().FieldManager
}

// appliedMetadata returns the metadata one apply sets.
func appliedMetadata(t *testing.T, action clientgotesting.PatchAction) metav1.ObjectMeta {
	t.Helper()
	var patch struct {
		Metadata metav1.ObjectMeta `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(action.GetPatch(), &patch))
	return patch.Metadata
}

// liveStatus returns the Annotation on the Pod in the API, and false when it
// has none.
func liveStatus(t *testing.T, clientset *fake.Clientset, pod *corev1.Pod) (types.RestoreRetryStatus, bool) {
	t.Helper()
	live, err := clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "snapshot-a", live.Annotations[podcontract.RestoreFromAnnotation], "the apply dropped another annotation")
	value, found := live.Annotations[Annotation]
	if !found {
		return nil, false
	}
	status, err := parse(value)
	require.NoError(t, err)
	return status, true
}

func TestLoad(t *testing.T) {
	pod := newStorePod()
	own := types.ContainerRetryStatus{Attempt: 2, RetryLimit: 3, ContainerID: "ctr-main", PodUID: pod.UID}
	for name, tc := range map[string]struct {
		value   *types.RestoreRetryStatus
		raw     string
		want    types.RestoreRetryStatus
		wantErr string
	}{
		"no annotation":      {},
		"this Pod's entries": {value: &types.RestoreRetryStatus{"main": own}, want: types.RestoreRetryStatus{"main": own}},
		"another Pod's entry is skipped": {
			value: &types.RestoreRetryStatus{"main": own, "sidecar": {Attempt: 3, RetryLimit: 2, ContainerID: "ctr-other", PodUID: "another-pod-uid"}},
			want:  types.RestoreRetryStatus{"main": own},
		},
		"a value it cannot parse": {raw: "attempt=1", wantErr: "parse " + Annotation},
		"an entry with no container ID": {
			value:   &types.RestoreRetryStatus{"main": {Attempt: 1, RetryLimit: 2, PodUID: pod.UID}},
			wantErr: `entry for container "main" has no container ID`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := newStorePod()
			if tc.value != nil {
				leaveStatus(t, pod, *tc.value)
			}
			if tc.raw != "" {
				pod.Annotations[Annotation] = tc.raw
			}
			store, _ := newTestStore(pod)

			got, err := store.Load(pod)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSaveAppliesOnlyTheAnnotation(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	status := types.RestoreRetryStatus{
		"engine-0": {Attempt: 2, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID},
		"engine-1": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-1-id", PodUID: pod.UID},
	}

	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	applied := applies(clientset)
	require.Len(t, applied, 1)
	assert.Equal(t, testFieldManager, fieldManager(t, applied[0]))
	metadata := appliedMetadata(t, applied[0])
	assert.Equal(t, pod.UID, metadata.UID, "the apply could land on a new Pod of the same name")
	assert.Len(t, metadata.Annotations, 1, "the apply owns more than the retry status")
	live, found := liveStatus(t, clientset, pod)
	require.True(t, found)
	assert.Equal(t, status, live)
}

func TestSaveSkipsAValueAlreadyWritten(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	status := types.RestoreRetryStatus{"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID}}
	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	assert.Len(t, applies(clientset), 1)
}

func TestSaveRemovesTheAnnotationWithNoEntries(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	status := types.RestoreRetryStatus{"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID}}
	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	require.NoError(t, store.Save(context.Background(), podRef(pod), types.RestoreRetryStatus{}))

	applied := applies(clientset)
	require.Len(t, applied, 2)
	assert.Empty(t, appliedMetadata(t, applied[1]).Annotations)
	_, found := liveStatus(t, clientset, pod)
	assert.False(t, found)
}

// A restarted agent removes an entry an earlier agent wrote once it forgets
// the record, as after a refusal.
func TestSaveRemovesAnEntryAnEarlierAgentWrote(t *testing.T) {
	pod := newStorePod()
	leaveStatus(t, pod, types.RestoreRetryStatus{
		"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID},
	})
	store, clientset := newTestStore(pod)
	_, err := store.Load(pod)
	require.NoError(t, err)

	require.NoError(t, store.Save(context.Background(), podRef(pod), types.RestoreRetryStatus{}))

	applied := applies(clientset)
	require.Len(t, applied, 1)
	assert.Empty(t, appliedMetadata(t, applied[0]).Annotations)
}

func TestSaveWritesNothingForAPodWithNoStatus(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)

	require.NoError(t, store.Save(context.Background(), podRef(pod), types.RestoreRetryStatus{}))

	assert.Empty(t, applies(clientset))
}

func TestSaveDropsAPodThatIsGone(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	clientset.PrependReactor("patch", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, pod.Name)
	})
	status := types.RestoreRetryStatus{"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID}}

	assert.NoError(t, store.Save(context.Background(), podRef(pod), status))
}

// A Pod the store forgot is written again, as for a new agent.
func TestForgetDropsWhatTheStoreWrote(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	status := types.RestoreRetryStatus{"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID}}
	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	store.Forget(pod.UID)
	require.NoError(t, store.Save(context.Background(), podRef(pod), status))

	assert.Len(t, applies(clientset), 2)
}
