// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// shareOf returns a SharedSnapshot that shares the PodSnapshot team-a/owner.
func shareOf(name string) *snapshotv1alpha1.SharedSnapshot {
	return importOf(name, func(shared *snapshotv1alpha1.SharedSnapshot) {
		shared.Spec.Source = snapshotv1alpha1.SharedSnapshotSource{
			PodSnapshotRef: &snapshotv1alpha1.SharedPodSnapshotReference{Namespace: "team-a", Name: "owner"},
		}
	})
}

// ownerSnapshot returns the PodSnapshot that checkpointContent names. It is
// Ready and bound to that content.
func ownerSnapshot(mutate ...func(*snapshotv1alpha1.PodSnapshot)) *snapshotv1alpha1.PodSnapshot {
	snap := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "owner", UID: "owner-uid"},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: "worker-0"}},
		},
		Status: snapshotv1alpha1.PodSnapshotStatus{
			BoundPodSnapshotContentName: ptr.To(checkpointContent(true).Name),
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "CheckpointSucceeded",
			}},
		},
	}
	for _, m := range mutate {
		m(snap)
	}
	return snap
}

func TestSharedSnapshotOfAPodSnapshotUsesItsContent(t *testing.T) {
	content := checkpointContent(true)
	f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)

	result := f.reconcile(t, "llama")

	assert.Zero(t, result)
	assertSharedReady(t, f, "llama")
	assert.Equal(t, content.Name, f.shared(t, "llama").Status.ContentName)
	assert.Equal(t, []snapshotv1alpha1.BoundSharedSnapshot{{Name: "llama", UID: "llama-uid"}},
		f.content(t, content.Name).Status.SharedSnapshots)
	assert.Len(t, f.contents(t), 1, "sharing creates no content")
	assert.Empty(t, f.inStore.calls, "sharing reads no store")
}

func TestSharedSnapshotOfAPodSnapshotWaitsUntilItCanUseTheContent(t *testing.T) {
	notReady := func(snap *snapshotv1alpha1.PodSnapshot) { snap.Status.Conditions = nil }
	cases := []struct {
		name    string
		objects []client.Object
		reason  string
		message string
		// retry is the delay of the next attempt. Without it, a change of the
		// PodSnapshot starts the next attempt.
		retry time.Duration
	}{
		{
			name:    "the PodSnapshot does not exist",
			objects: []client.Object{checkpointContent(true)},
			reason:  ReasonPodSnapshotNotFound,
			message: `PodSnapshot "team-a/owner" does not exist`,
		},
		{
			name: "the PodSnapshot is being deleted",
			objects: []client.Object{checkpointContent(true), ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
				snap.DeletionTimestamp = ptr.To(metav1.Now())
				snap.Finalizers = []string{podSnapshotFinalizer}
			})},
			reason:  ReasonPodSnapshotNotReady,
			message: `PodSnapshot "team-a/owner" is being deleted`,
		},
		{
			name:    "the PodSnapshot is not Ready",
			objects: []client.Object{checkpointContent(false), ownerSnapshot(notReady)},
			reason:  ReasonPodSnapshotNotReady,
			message: `PodSnapshot "team-a/owner" is not Ready`,
		},
		{
			name: "the PodSnapshot is not bound",
			objects: []client.Object{checkpointContent(true), ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
				snap.Status.BoundPodSnapshotContentName = nil
			})},
			reason:  ReasonPodSnapshotNotReady,
			message: `PodSnapshot "team-a/owner" is not Ready`,
		},
		{
			name: "the PodSnapshot failed",
			objects: []client.Object{ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
				snap.Status.BoundPodSnapshotContentName = nil
				snap.Status.Conditions = []metav1.Condition{{
					Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "CheckpointFailed",
				}}
			})},
			reason:  ReasonPodSnapshotNotReady,
			message: `PodSnapshot "team-a/owner" failed`,
		},
		{
			name: "the PodSnapshot is a member of a pod group",
			objects: []client.Object{checkpointContent(true), ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
				snap.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{}
			})},
			reason:  ReasonContentNotUsable,
			message: `PodSnapshot "team-a/owner" is a member of a pod group, which cannot be shared`,
		},
		{
			name:    "the bound content does not exist",
			objects: []client.Object{ownerSnapshot()},
			reason:  ReasonPodSnapshotNotReady,
			message: `PodSnapshotContent "podsnapshotcontent-owner-uid" of PodSnapshot "team-a/owner" does not exist`,
		},
		{
			// The status of the PodSnapshot names content of another PodSnapshot.
			name: "the content does not list the PodSnapshot",
			objects: []client.Object{checkpointContent(true), ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
				snap.UID = "other-uid"
			})},
			reason:  ReasonContentNotUsable,
			message: `PodSnapshotContent "podsnapshotcontent-owner-uid" does not list PodSnapshot "team-a/owner"`,
		},
		{
			name: "the content is being deleted",
			objects: []client.Object{ownerSnapshot(), func() client.Object {
				content := checkpointContent(true)
				content.DeletionTimestamp = ptr.To(metav1.Now())
				return content
			}()},
			reason:  ReasonContentNotReady,
			message: `PodSnapshotContent "podsnapshotcontent-owner-uid" is being deleted`,
			retry:   storeRetryBase,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSharedFixture(t, append(tc.objects, shareOf("llama"))...)

			result := f.reconcile(t, "llama")

			assert.Equal(t, tc.retry, result.RequeueAfter)
			cond := assertSharedNotReady(t, f, "llama", tc.reason)
			assert.Equal(t, tc.message, cond.Message)
			assert.Empty(t, f.shared(t, "llama").Status.ContentName,
				"the name is write-once, so content that cannot be used is not recorded")
			for _, content := range f.contents(t) {
				assert.Empty(t, content.Status.SharedSnapshots)
			}
		})
	}
}

// The reference is resolved one time. A PodSnapshot that is created later with
// the same name has other content, and the SharedSnapshot keeps the first.
func TestSharedSnapshotOfAPodSnapshotResolvesTheReferenceOnce(t *testing.T) {
	failPodSnapshotReads := false
	funcs := interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok && failPodSnapshotReads {
				return errors.New("the PodSnapshot must not be read again")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
	first := checkpointContent(true)
	f := newSharedFixtureWithInterceptor(t, funcs, shareOf("llama"), ownerSnapshot(), first)
	f.reconcile(t, "llama")
	assertSharedReady(t, f, "llama")

	require.NoError(t, f.c.Delete(t.Context(), ownerSnapshot()))
	second := checkpointContent(true)
	second.Name, second.UID = "podsnapshotcontent-second-uid", "second-content-uid"
	second.Spec.PodSnapshotRef.UID = "second-uid"
	require.NoError(t, f.c.Create(t.Context(), second))
	require.NoError(t, f.c.Create(t.Context(), ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
		snap.UID = "second-uid"
		snap.Status.BoundPodSnapshotContentName = ptr.To(second.Name)
	})))
	failPodSnapshotReads = true

	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
	assert.Equal(t, first.Name, f.shared(t, "llama").Status.ContentName)
	assert.Empty(t, f.content(t, second.Name).Status.SharedSnapshots)
}

func TestSharedSnapshotsOfOnePodSnapshotShareItsContent(t *testing.T) {
	content := checkpointContent(true)
	f := newSharedFixture(t, shareOf("llama"), shareOf("llama-b"), ownerSnapshot(), content)

	f.reconcile(t, "llama")
	f.reconcile(t, "llama-b")

	assertSharedReady(t, f, "llama")
	assertSharedReady(t, f, "llama-b")
	assert.ElementsMatch(t, []snapshotv1alpha1.BoundSharedSnapshot{
		{Name: "llama", UID: "llama-uid"}, {Name: "llama-b", UID: "llama-b-uid"},
	}, f.content(t, content.Name).Status.SharedSnapshots)
}

// The PodSnapshot took no checkpoint: it is bound through another
// SharedSnapshot, to imported content that lists it.
func TestSharedSnapshotOfAPodSnapshotThatIsBoundThroughASharedSnapshot(t *testing.T) {
	imported := importedContent(importOf("origin"), importedName(), importStore(importStoreName, importStoreID))
	imported.UID = "imported-uid"
	imported.Status = snapshotv1alpha1.PodSnapshotContentStatus{
		BoundPodSnapshots: []snapshotv1alpha1.BoundPodSnapshot{{Namespace: "team-a", Name: "owner", UID: "owner-uid"}},
		Conditions: []metav1.Condition{{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonArtifactFound,
		}},
	}
	user := ownerSnapshot(func(snap *snapshotv1alpha1.PodSnapshot) {
		snap.Spec.Source = snapshotv1alpha1.PodSnapshotSource{
			SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "origin"},
		}
		snap.Status.BoundPodSnapshotContentName = ptr.To(imported.Name)
	})
	f := newSharedFixture(t, shareOf("llama"), user, imported)

	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
	assert.Equal(t, imported.Name, f.shared(t, "llama").Status.ContentName)
}

// Content from before stores has no spec.storage. It can be shared.
func TestSharedSnapshotOfAPodSnapshotUsesContentWithNoStore(t *testing.T) {
	content := checkpointContent(true)
	content.Spec.Storage, content.Status.Storage = nil, nil
	f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)

	f.reconcile(t, "llama")

	assertSharedReady(t, f, "llama")
}

func TestSharedSnapshotOfAPodSnapshotReportsContentThatIsGone(t *testing.T) {
	content := checkpointContent(true)
	content.Finalizers = nil
	f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)
	f.reconcile(t, "llama")
	assertSharedReady(t, f, "llama")
	require.NoError(t, f.c.Delete(t.Context(), content))

	f.reconcile(t, "llama")

	cond := assertSharedNotReady(t, f, "llama", ReasonContentNotUsable)
	assert.Contains(t, cond.Message, "delete this SharedSnapshot and create it again")
	assert.Empty(t, f.contents(t), "the operator creates no content that takes a checkpoint")
}

func TestSharedSnapshotOfAPodSnapshotWaitsForAPlaceInTheList(t *testing.T) {
	content := checkpointContent(true)
	for i := range maxBoundSharedSnapshots {
		content.Status.SharedSnapshots = append(content.Status.SharedSnapshots,
			snapshotv1alpha1.BoundSharedSnapshot{Name: fmt.Sprintf("other-%d", i), UID: types.UID(fmt.Sprintf("other-uid-%d", i))})
	}
	f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)

	f.reconcile(t, "llama")

	assertSharedNotReady(t, f, "llama", ReasonSharedSnapshotLimitReached)
	// The content does not list the SharedSnapshot, and the SharedSnapshot
	// names no artifact handle. The recorded content name finds it when an
	// entry leaves the list.
	assert.Contains(t, f.r.contentToSharedSnapshots(t.Context(), f.content(t, content.Name)),
		reconcile.Request{NamespacedName: types.NamespacedName{Name: "llama"}})
}

func TestSharedSnapshotOfAPodSnapshotReportsContentThatFailed(t *testing.T) {
	content := checkpointContent(true)
	f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)
	f.reconcile(t, "llama")
	assertSharedReady(t, f, "llama")
	stored := f.content(t, content.Name)
	stored.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "CheckpointFailed",
		LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, f.c.Status().Update(t.Context(), stored))

	f.reconcile(t, "llama")

	cond := assertSharedNotReady(t, f, "llama", ReasonContentNotReady)
	assert.Equal(t, `PodSnapshotContent "podsnapshotcontent-owner-uid" failed`, cond.Message)
}

func TestSharedSnapshotOfAPodSnapshotDeleteReleasesTheContent(t *testing.T) {
	t.Run("the PodSnapshot keeps the content", func(t *testing.T) {
		content := checkpointContent(true)
		f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)
		f.reconcile(t, "llama")

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		assert.Empty(t, f.content(t, content.Name).Status.SharedSnapshots)
	})

	// The PodSnapshot was deleted first. The SharedSnapshot was the last user,
	// so its delete starts the delete of the content.
	t.Run("the last user deletes the content", func(t *testing.T) {
		content := checkpointContent(true)
		content.Finalizers = nil
		f := newSharedFixture(t, shareOf("llama"), ownerSnapshot(), content)
		f.reconcile(t, "llama")
		require.NoError(t, f.c.Delete(t.Context(), ownerSnapshot()))

		f.delete(t, "llama")

		f.assertGone(t, "llama")
		err := f.c.Get(t.Context(), client.ObjectKey{Name: content.Name}, &snapshotv1alpha1.PodSnapshotContent{})
		assert.True(t, apierrors.IsNotFound(err), "content with no user is deleted")
	})

	t.Run("a SharedSnapshot that recorded no content", func(t *testing.T) {
		f := newSharedFixture(t, shareOf("llama"))
		f.reconcile(t, "llama")
		assertSharedNotReady(t, f, "llama", ReasonPodSnapshotNotFound)

		f.delete(t, "llama")

		f.assertGone(t, "llama")
	})
}

func TestPodSnapshotWatchMapsToTheSharedSnapshotsThatWaitForIt(t *testing.T) {
	resolved := shareOf("resolved")
	resolved.Status.ContentName = "podsnapshotcontent-owner-uid"
	other := shareOf("other")
	other.Spec.Source.PodSnapshotRef.Namespace = "team-b"
	f := newSharedFixture(t, shareOf("waiting"), resolved, other, importOf("import"))

	requests := f.r.podSnapshotToSharedSnapshots(t.Context(), ownerSnapshot())

	assert.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: "waiting"}}}, requests)
}
