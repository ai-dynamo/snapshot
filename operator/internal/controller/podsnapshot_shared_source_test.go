// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// sharedUser returns a PodSnapshot in namespace inference that names the
// SharedSnapshot llama.
func sharedUser() *snapshotv1alpha1.PodSnapshot {
	snap := makeSnapshotForReconcile()
	snap.Spec.Source = snapshotv1alpha1.PodSnapshotSource{
		SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "llama"},
	}
	return snap
}

// readyShared returns the SharedSnapshot llama. It is Ready, resolves to
// sharedContentName and allows the namespaces.
func readyShared(namespaces ...string) *snapshotv1alpha1.SharedSnapshot {
	return &snapshotv1alpha1.SharedSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", UID: "llama-uid"},
		Spec: snapshotv1alpha1.SharedSnapshotSpec{
			AllowedNamespaces: snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromList, Names: namespaces},
		},
		Status: snapshotv1alpha1.SharedSnapshotStatus{
			ContentName: sharedContentName,
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonSnapshotReady,
			}},
		},
	}
}

// sharedContent returns imported content that is Ready and lists the
// SharedSnapshot llama.
func sharedContent(listed ...*snapshotv1alpha1.PodSnapshot) *snapshotv1alpha1.PodSnapshotContent {
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: sharedContentName, UID: "content-uid"},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			SharedSnapshots: []snapshotv1alpha1.BoundSharedSnapshot{{Name: "llama", UID: "llama-uid"}},
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
				Reason: ReasonArtifactFound, Message: "the store holds the snapshot at each artifact handle",
			}},
		},
	}
	for _, snap := range listed {
		content.Status.BoundPodSnapshots = append(content.Status.BoundPodSnapshots, boundEntry(snap))
	}
	return content
}

func boundTo(snap *snapshotv1alpha1.PodSnapshot, contentName string) *snapshotv1alpha1.PodSnapshot {
	snap.Status.BoundPodSnapshotContentName = ptr.To(contentName)
	return snap
}

func storedSnapshot(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot) *snapshotv1alpha1.PodSnapshot {
	t.Helper()
	stored := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), stored))
	return stored
}

func assertSharedUserReady(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot) {
	t.Helper()
	stored := storedSnapshot(t, r, snap)
	ready := meta.FindStatusCondition(stored.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status, ready.Message)
	assert.Equal(t, ReasonArtifactFound, ready.Reason, "the PodSnapshot mirrors the reason of the content")
	assert.Equal(t, sharedContentName, ptr.Deref(stored.Status.BoundPodSnapshotContentName, ""))
}

func assertSharedUserWaits(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot, reason string) metav1.Condition {
	t.Helper()
	stored := storedSnapshot(t, r, snap)
	ready := meta.FindStatusCondition(stored.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, reason, ready.Reason, ready.Message)
	assert.Nil(t, meta.FindStatusCondition(stored.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed),
		"a PodSnapshot that names a SharedSnapshot does not fail for good")
	return *ready
}

func TestSharedPodSnapshotBindsToTheContentOfItsSharedSnapshot(t *testing.T) {
	snap := sharedUser()
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("inference"), sharedContent())

	result := reconcileSnapshot(t, r, snap.Name)

	assert.Zero(t, result)
	assertSharedUserReady(t, r, snap)
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(snap)}, storedContent(t, r).Status.BoundPodSnapshots)
	select {
	case event := <-r.Recorder.(*record.FakeRecorder).Events:
		assert.Contains(t, event, ReasonSharedSnapshotBound)
		assert.Contains(t, event, `SharedSnapshot "llama"`)
	default:
		t.Fatal("the bind sends no Event")
	}

	// A second pass changes nothing and sends no second Event.
	reconcileSnapshot(t, r, snap.Name)
	assert.Len(t, storedContent(t, r).Status.BoundPodSnapshots, 1)
	assert.Empty(t, r.Recorder.(*record.FakeRecorder).Events)
}

func TestSharedPodSnapshotWaitsUntilItCanBeAdmitted(t *testing.T) {
	notReady := readyShared("inference")
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	unresolved := readyShared("inference")
	unresolved.Status.ContentName = ""
	leaving := readyShared("inference")
	leaving.Finalizers = []string{sharedSnapshotFinalizer}
	leaving.DeletionTimestamp = ptr.To(metav1.Now())
	contentNotReady := sharedContent()
	contentNotReady.Status.Conditions[0].Status = metav1.ConditionFalse
	contentLeaving := sharedContent()
	contentLeaving.Finalizers = []string{"example.com/hold"}
	contentLeaving.DeletionTimestamp = ptr.To(metav1.Now())
	full := sharedContent()
	for i := range maxBoundPodSnapshots {
		full.Status.BoundPodSnapshots = append(full.Status.BoundPodSnapshots, snapshotv1alpha1.BoundPodSnapshot{
			Namespace: "inference", Name: fmt.Sprintf("user-%d", i), UID: types.UID(fmt.Sprintf("user-uid-%d", i)),
		})
	}

	cases := map[string]struct {
		objects []client.Object
		reason  string
		message string
	}{
		"the SharedSnapshot does not exist":       {reason: ReasonSharedSnapshotNotFound, message: "does not exist"},
		"the SharedSnapshot is not Ready":         {objects: []client.Object{notReady, sharedContent()}, reason: ReasonSharedSnapshotNotReady},
		"the SharedSnapshot names no content yet": {objects: []client.Object{unresolved}, reason: ReasonSharedSnapshotNotReady},
		"the SharedSnapshot is being deleted": {
			objects: []client.Object{leaving, sharedContent()}, reason: ReasonSharedSnapshotNotReady, message: "is being deleted",
		},
		"the namespace is not allowed": {
			objects: []client.Object{readyShared("training"), sharedContent()}, reason: ReasonNamespaceNotAllowed,
			message: `does not allow namespace "inference"`,
		},
		"the list of namespaces is empty": {objects: []client.Object{readyShared(), sharedContent()}, reason: ReasonNamespaceNotAllowed},
		"the content does not exist":      {objects: []client.Object{readyShared("inference")}, reason: ReasonContentNotReady},
		"the content is not Ready":        {objects: []client.Object{readyShared("inference"), contentNotReady}, reason: ReasonContentNotReady},
		"the content is being deleted": {
			objects: []client.Object{readyShared("inference"), contentLeaving}, reason: ReasonContentNotReady, message: "is being deleted",
		},
		"the content lists 64 PodSnapshots": {
			objects: []client.Object{readyShared("inference"), full}, reason: ReasonPodSnapshotLimitReached, message: "already lists 64",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			snap := sharedUser()
			r := makeSnapshotReconciler(snapshotReconcilerScheme(), append(tc.objects, snap)...)

			result := reconcileSnapshot(t, r, snap.Name)

			assert.Zero(t, result, "a change of the SharedSnapshot or of the content starts the next attempt")
			cond := assertSharedUserWaits(t, r, snap, tc.reason)
			assert.Contains(t, cond.Message, tc.message)
			assert.Nil(t, storedSnapshot(t, r, snap).Status.BoundPodSnapshotContentName)
			var contents snapshotv1alpha1.PodSnapshotContentList
			require.NoError(t, r.List(context.Background(), &contents))
			for _, content := range contents.Items {
				assert.False(t, content.ListsPodSnapshot(snap), "a PodSnapshot that waits is not listed")
			}
			assert.Empty(t, r.Recorder.(*record.FakeRecorder).Events)
		})
	}
}

// The list on the content is the record of the admission. A PodSnapshot that
// the content lists is not checked against the SharedSnapshot again.
func TestSharedPodSnapshotKeepsItsBindingWhenTheSharedSnapshotChanges(t *testing.T) {
	failSharedRead := interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SharedSnapshot); ok {
				return errors.New("the SharedSnapshot must not be read")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
	cases := map[string][]client.Object{
		"the namespace is no longer allowed": {readyShared("training")},
		"the SharedSnapshot is gone":         nil,
	}
	for name, objects := range cases {
		t.Run(name, func(t *testing.T) {
			snap := boundTo(sharedUser(), sharedContentName)
			objects = append(objects, snap, sharedContent(snap))
			r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), failSharedRead, objects...)

			reconcileSnapshot(t, r, snap.Name)

			assertSharedUserReady(t, r, snap)
		})
	}
}

// The content is written before the PodSnapshot. A pass that stopped between
// the two writes left a content that lists a PodSnapshot with no bound name.
func TestSharedPodSnapshotCompletesABindingThatStoppedAfterTheListWrite(t *testing.T) {
	snap := sharedUser()
	// The SharedSnapshot is gone. The list alone completes the binding.
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, sharedContent(snap))

	reconcileSnapshot(t, r, snap.Name)

	assertSharedUserReady(t, r, snap)
	assert.Len(t, storedContent(t, r).Status.BoundPodSnapshots, 1)
}

func TestSharedPodSnapshotIsNotBoundWhenTheListWriteFails(t *testing.T) {
	snap := sharedUser()
	failListWrite := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
				return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), obj.GetName(), errors.New("changed"))
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}
	r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), failListWrite, snap, readyShared("inference"), sharedContent())

	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)})

	require.Error(t, err)
	assert.Nil(t, storedSnapshot(t, r, snap).Status.BoundPodSnapshotContentName,
		"the PodSnapshot names no content that does not list it")
}

// Content that lost its status does not list the PodSnapshot. The operator
// admits the PodSnapshot again, with the SharedSnapshot as it is now.
func TestSharedPodSnapshotIsAdmittedAgainWhenTheContentLostItsList(t *testing.T) {
	t.Run("the namespace is still allowed", func(t *testing.T) {
		snap := boundTo(sharedUser(), sharedContentName)
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("inference"), sharedContent())

		reconcileSnapshot(t, r, snap.Name)

		assertSharedUserReady(t, r, snap)
		assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(snap)}, storedContent(t, r).Status.BoundPodSnapshots)
	})

	t.Run("the namespace is no longer allowed", func(t *testing.T) {
		snap := boundTo(sharedUser(), sharedContentName)
		snap.Status.Conditions = []metav1.Condition{{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonArtifactFound,
		}}
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("training"), sharedContent())

		reconcileSnapshot(t, r, snap.Name)

		assertSharedUserWaits(t, r, snap, ReasonNamespaceNotAllowed)
		assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
		assert.Equal(t, sharedContentName, ptr.Deref(storedSnapshot(t, r, snap).Status.BoundPodSnapshotContentName, ""))
	})

	t.Run("the SharedSnapshot resolves to other content now", func(t *testing.T) {
		snap := boundTo(sharedUser(), sharedContentName)
		other := readyShared("inference")
		other.Status.ContentName = "podsnapshotcontent-import-other"
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, other, sharedContent())

		reconcileSnapshot(t, r, snap.Name)

		cond := assertSharedUserWaits(t, r, snap, ReasonContentNotUsable)
		assert.Contains(t, cond.Message, "create it again")
		assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
	})
}

func TestSharedPodSnapshotIsNotReadyWhenItsContentIsGoneOrNotReady(t *testing.T) {
	t.Run("the bound content does not exist", func(t *testing.T) {
		snap := boundTo(sharedUser(), sharedContentName)
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("inference"))

		reconcileSnapshot(t, r, snap.Name)

		cond := assertSharedUserWaits(t, r, snap, ReasonContentNotReady)
		assert.Contains(t, cond.Message, "does not exist")
	})

	t.Run("the bound content is not Ready", func(t *testing.T) {
		snap := boundTo(sharedUser(), sharedContentName)
		content := sharedContent(snap)
		content.Status.Conditions[0].Status = metav1.ConditionFalse
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, content)

		reconcileSnapshot(t, r, snap.Name)

		assertSharedUserWaits(t, r, snap, ReasonContentNotReady)
	})
}

func TestSharedPodSnapshotDeleteRetriesAfterInterruptedBinding(t *testing.T) {
	for _, operation := range []string{"list", "delete"} {
		t.Run(operation, func(t *testing.T) {
			// The content lists its last user, but the operator stopped before
			// it recorded the content name on the PodSnapshot.
			snap := deleting(sharedUser())
			content := sharedContent(snap)
			content.Status.SharedSnapshots = nil
			failure := errors.New("temporary API error")
			firstPass := true
			r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*snapshotv1alpha1.SharedSnapshotList); ok && firstPass && operation == "list" {
						return failure
					}
					return c.List(ctx, list, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && firstPass && operation == "delete" {
						return failure
					}
					return c.Delete(ctx, obj, opts...)
				},
			}, snap, content)

			_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)})
			require.ErrorIs(t, err, failure)
			assertNotReleased(t, r, snap)
			require.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)

			firstPass = false
			reconcileDelete(t, r, snap)
			assertReleased(t, r, snap)
			assert.Nil(t, storedContent(t, r))
		})
	}
}

func TestSharedPodSnapshotDeleteReleasesTheContent(t *testing.T) {
	t.Run("the SharedSnapshot keeps the content", func(t *testing.T) {
		snap := deleting(boundTo(sharedUser(), sharedContentName))
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("inference"), sharedContent(snap))

		reconcileDelete(t, r, snap)

		assertReleased(t, r, snap)
		assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
	})

	t.Run("the last user deletes the content", func(t *testing.T) {
		snap := deleting(boundTo(sharedUser(), sharedContentName))
		content := sharedContent(snap)
		content.Status.SharedSnapshots = nil
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, content)

		reconcileDelete(t, r, snap)

		assertReleased(t, r, snap)
		err := r.Get(context.Background(), client.ObjectKey{Name: sharedContentName}, &snapshotv1alpha1.PodSnapshotContent{})
		assert.True(t, apierrors.IsNotFound(err), "content with no user is deleted")
	})

	// The PodSnapshot is deleted after the list write and before its status
	// names the content.
	t.Run("a PodSnapshot that is listed and not bound leaves the list", func(t *testing.T) {
		snap := deleting(sharedUser())
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("inference"), sharedContent(snap))

		reconcileDelete(t, r, snap)

		assertReleased(t, r, snap)
		assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
	})

	// The cache does not show the list write yet, so the index finds nothing.
	t.Run("a listed PodSnapshot leaves the list when the cache is behind", func(t *testing.T) {
		snap := deleting(sharedUser())
		staleIndex := interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				listOpts := &client.ListOptions{}
				listOpts.ApplyOptions(opts)
				if _, ok := list.(*snapshotv1alpha1.PodSnapshotContentList); ok && listOpts.FieldSelector != nil {
					return nil
				}
				return c.List(ctx, list, opts...)
			},
		}
		r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), staleIndex,
			snap, readyShared("inference"), sharedContent(snap))

		reconcileDelete(t, r, snap)

		assertReleased(t, r, snap)
		assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
	})

	t.Run("a PodSnapshot that never was admitted", func(t *testing.T) {
		snap := deleting(sharedUser())
		r := makeSnapshotReconciler(snapshotReconcilerScheme(), snap, readyShared("training"), sharedContent())

		reconcileDelete(t, r, snap)

		assertReleased(t, r, snap)
		assert.NotNil(t, storedContent(t, r))
	})
}

func TestSharedPodSnapshotWatchesMapToThePodSnapshotsOfTheObject(t *testing.T) {
	waiting := sharedUser()
	other := sharedUser()
	other.Name, other.Namespace, other.UID = "other", "training", "other-uid"
	other.Spec.Source.SharedSnapshotRef.Name = "mistral"
	checkpoint := makeSnapshotForReconcile()
	checkpoint.Name, checkpoint.UID = "checkpoint", "checkpoint-uid"
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), waiting, other, checkpoint)
	request := func(snap *snapshotv1alpha1.PodSnapshot) reconcile.Request {
		return reconcile.Request{NamespacedName: client.ObjectKeyFromObject(snap)}
	}

	assert.Equal(t, []reconcile.Request{request(waiting)},
		r.sharedSnapshotToPodSnapshots(context.Background(), readyShared("inference")))

	// The content lists one PodSnapshot and names the SharedSnapshot llama. A
	// PodSnapshot that waits for llama is not in the list and wakes too.
	assert.ElementsMatch(t, []reconcile.Request{request(checkpoint), request(waiting)},
		r.contentToPodSnapshots(context.Background(), sharedContent(checkpoint)))
}
