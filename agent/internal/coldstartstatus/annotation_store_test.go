// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coldstartstatus

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

const testFieldManager = "snapshot-agent-restore-cold-start"

func newStorePod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace:   "test-ns",
		Name:        "restore",
		UID:         "restore-pod-uid",
		Annotations: map[string]string{},
	}}
}

func newTestStore(pod *corev1.Pod) (*AnnotationStore, *fake.Clientset) {
	clientset := fake.NewClientset(pod.DeepCopy())
	return NewAnnotationStore(clientset, testFieldManager), clientset
}

func heldEntry(pod *corev1.Pod, containerID string) types.ColdStartEntry {
	return types.ColdStartEntry{State: types.ColdStartHeld, ContainerID: containerID, PodUID: pod.UID}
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

// appliedStatus returns the status one apply writes.
func appliedStatus(t *testing.T, action clientgotesting.PatchAction) (ktypes.UID, types.ColdStartStatus) {
	t.Helper()
	var applied struct {
		Metadata struct {
			UID         ktypes.UID        `json:"uid"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(action.GetPatch(), &applied))
	var status types.ColdStartStatus
	require.NoError(t, json.Unmarshal([]byte(applied.Metadata.Annotations[Annotation]), &status))
	return applied.Metadata.UID, status
}

func TestParseKeepsOnlyTheEntriesOfThePod(t *testing.T) {
	pod := newStorePod()
	pod.Annotations[Annotation] = `{"a":{"state":"held","containerID":"c","podUID":"restore-pod-uid"},` +
		`"b":{"state":"held","containerID":"d","podUID":"another-pod-uid"}}`

	status, err := Parse(pod)

	require.NoError(t, err)
	assert.Equal(t, types.ColdStartStatus{"a": heldEntry(pod, "c")}, status)
}

func TestParseRejectsWhatItCannotRead(t *testing.T) {
	for name, value := range map[string]string{
		"not JSON":                 "held",
		"the wrong shape":          `["a"]`,
		"an entry with no ID":      `{"a":{"state":"held","podUID":"restore-pod-uid"}}`,
		"an entry of another type": `{"a":"held"}`,
	} {
		t.Run(name, func(t *testing.T) {
			pod := newStorePod()
			pod.Annotations[Annotation] = value

			_, err := Parse(pod)

			require.Error(t, err)
		})
	}
}

func TestParseOfAPodWithoutTheAnnotation(t *testing.T) {
	status, err := Parse(newStorePod())

	require.NoError(t, err)
	assert.Empty(t, status)
}

func TestRecordWritesEntriesFencedToThePod(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)

	err := store.Record(context.Background(), pod, types.ColdStartStatus{"a": heldEntry(pod, "c")})

	require.NoError(t, err)
	written := applies(clientset)
	require.Len(t, written, 1)
	uid, status := appliedStatus(t, written[0])
	assert.Equal(t, pod.UID, uid, "the write lands only on this Pod")
	assert.Equal(t, types.ColdStartStatus{"a": heldEntry(pod, "c")}, status)
	withOptions, ok := written[0].(interface{ GetPatchOptions() metav1.PatchOptions })
	require.True(t, ok)
	assert.Equal(t, testFieldManager, withOptions.GetPatchOptions().FieldManager)
}

func TestRecordKeepsTheEntryThatExists(t *testing.T) {
	pod := newStorePod()
	store, _ := newTestStore(pod)
	ctx := context.Background()
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c")}))
	require.NoError(t, store.Mark(ctx, pod, types.ColdStartEnded, "a"))

	// A later pass records the same destination again, with the old state.
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c"), "b": heldEntry(pod, "d")}))

	status, err := store.Load(pod)
	require.NoError(t, err)
	assert.Equal(t, types.ColdStartEnded, status["a"].State)
	assert.Equal(t, types.ColdStartHeld, status["b"].State)
}

func TestRecordReplacesTheEntryOfAnotherContainer(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	ctx := context.Background()
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c")}))
	require.NoError(t, store.Mark(ctx, pod, types.ColdStartStarted, "a"))

	// Kubelet started the destination again, and a later pass holds the new container.
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c2")}))

	written := applies(clientset)
	require.Len(t, written, 3)
	_, status := appliedStatus(t, written[2])
	assert.Equal(t, types.ColdStartStatus{"a": heldEntry(pod, "c2")}, status)
}

func TestMarkWritesOnlyWhatChanged(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	ctx := context.Background()
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c")}))

	require.NoError(t, store.Mark(ctx, pod, types.ColdStartHeld, "a"), "a destination that is already held")
	require.NoError(t, store.Mark(ctx, pod, types.ColdStartEnded, "unknown"), "a destination that has no entry")

	assert.Len(t, applies(clientset), 1)
	require.NoError(t, store.Mark(ctx, pod, types.ColdStartStarted, "a"))
	written := applies(clientset)
	require.Len(t, written, 2)
	_, status := appliedStatus(t, written[1])
	assert.Equal(t, types.ColdStartStarted, status["a"].State)
}

func TestMarkWithNothingRecordedWritesNothing(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)

	require.NoError(t, store.Mark(context.Background(), pod, types.ColdStartEnded, "a"))

	assert.Empty(t, applies(clientset))
}

func TestAStoreThatRestartedAddsToTheStatusOnThePod(t *testing.T) {
	pod := newStorePod()
	pod.Annotations[Annotation] = `{"a":{"state":"held","containerID":"c","podUID":"restore-pod-uid"}}`
	store, clientset := newTestStore(pod)

	require.NoError(t, store.Mark(context.Background(), pod, types.ColdStartStarted, "a"))

	written := applies(clientset)
	require.Len(t, written, 1)
	_, status := appliedStatus(t, written[0])
	assert.Equal(t, types.ColdStartStarted, status["a"].State)
}

func TestLoadReturnsACopy(t *testing.T) {
	pod := newStorePod()
	store, _ := newTestStore(pod)
	require.NoError(t, store.Record(context.Background(), pod, types.ColdStartStatus{"a": heldEntry(pod, "c")}))

	status, err := store.Load(pod)
	require.NoError(t, err)
	status["a"] = types.ColdStartEntry{State: types.ColdStartEnded, ContainerID: "c", PodUID: pod.UID}

	again, err := store.Load(pod)
	require.NoError(t, err)
	assert.Equal(t, types.ColdStartHeld, again["a"].State)
}

func TestForgetDropsWhatTheStoreKeeps(t *testing.T) {
	pod := newStorePod()
	store, clientset := newTestStore(pod)
	ctx := context.Background()
	require.NoError(t, store.Record(ctx, pod, types.ColdStartStatus{"a": heldEntry(pod, "c")}))

	store.Forget(pod.UID)
	status, err := store.Load(pod)

	require.NoError(t, err)
	assert.Empty(t, status, "the Pod object in this test has no annotation to read back")
	assert.Len(t, applies(clientset), 1)
}

// A write holds the lock of its Pod while it calls the API. The fake clientset
// serializes its own calls, so the test holds that lock itself, as a stuck write
// does.
func TestAWriteInFlightForOnePodDoesNotBlockAnotherPod(t *testing.T) {
	stuck, other := newStorePod(), newStorePod()
	other.Name, other.UID = "other", "other-pod-uid"
	clientset := fake.NewClientset(stuck.DeepCopy(), other.DeepCopy())
	store := NewAnnotationStore(clientset, testFieldManager)
	ctx := context.Background()

	state := store.stateOf(stuck.UID)
	state.mu.Lock()
	stuckDone := make(chan error, 1)
	go func() {
		stuckDone <- store.Record(ctx, stuck, types.ColdStartStatus{"a": heldEntry(stuck, "c")})
	}()

	otherDone := make(chan error, 1)
	go func() {
		otherDone <- store.Record(ctx, other, types.ColdStartStatus{"a": heldEntry(other, "d")})
	}()
	select {
	case err := <-otherDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the write of another Pod waits for a write that is stuck")
	}
	select {
	case <-stuckDone:
		t.Fatal("the write of the Pod did not wait for its own lock")
	default:
	}

	state.mu.Unlock()
	require.NoError(t, <-stuckDone)
}
