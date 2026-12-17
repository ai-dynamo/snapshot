// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const sharedContentName = "podsnapshotcontent-snap-uid"

// contentUser returns a PodSnapshot in another namespace whose status names
// the shared content. It stands for a user that a later change adds.
func contentUser(name, uid string) *snapshotv1alpha1.PodSnapshot {
	return &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "team-b", UID: types.UID(uid), Finalizers: []string{podSnapshotFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "shared"}},
		},
		Status: snapshotv1alpha1.PodSnapshotStatus{BoundPodSnapshotContentName: ptr.To(sharedContentName)},
	}
}

func boundEntry(snap *snapshotv1alpha1.PodSnapshot) snapshotv1alpha1.BoundPodSnapshot {
	return snapshotv1alpha1.BoundPodSnapshot{Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID}
}

// boundOwner returns the PodSnapshot that asked for the checkpoint, bound to
// the shared content, and that content with the given list.
func boundOwner(listed ...*snapshotv1alpha1.PodSnapshot) (*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshotContent) {
	owner := makeSnapshotForReconcile()
	owner.Status.BoundPodSnapshotContentName = ptr.To(sharedContentName)
	content := boundContentFor(owner)
	for _, snap := range listed {
		content.Status.BoundPodSnapshots = append(content.Status.BoundPodSnapshots, boundEntry(snap))
	}
	return owner, content
}

func deleting(snap *snapshotv1alpha1.PodSnapshot) *snapshotv1alpha1.PodSnapshot {
	snap.DeletionTimestamp = ptr.To(metav1.Now())
	return snap
}

func reconcileDelete(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(snap)})
	require.NoError(t, err)
	return result
}

func assertReleased(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot) {
	t.Helper()
	stored := &snapshotv1alpha1.PodSnapshot{}
	err := r.Get(context.Background(), client.ObjectKeyFromObject(snap), stored)
	if err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(stored, podSnapshotFinalizer), "the PodSnapshot is released")
		return
	}
	assert.True(t, apierrors.IsNotFound(err))
}

func assertNotReleased(t *testing.T, r *PodSnapshotReconciler, snap *snapshotv1alpha1.PodSnapshot) {
	t.Helper()
	stored := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), stored))
	assert.True(t, controllerutil.ContainsFinalizer(stored, podSnapshotFinalizer), "the PodSnapshot waits")
}

// storedContent returns the shared content, or nil when it is gone.
func storedContent(t *testing.T, r *PodSnapshotReconciler) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := r.Get(context.Background(), types.NamespacedName{Name: sharedContentName}, content)
	if apierrors.IsNotFound(err) {
		return nil
	}
	require.NoError(t, err)
	return content
}

// The content stays while it has another user, in each order of removal. The
// last user deletes it.
func TestSnapshotReconciler_DeletesContentWithItsLastUser(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ownerFirst bool
	}{
		{name: "the owner leaves first", ownerFirst: true},
		{name: "the other user leaves first"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			user := contentUser("user", "uid-2")
			owner, content := boundOwner()
			content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner), boundEntry(user)}
			first, second := user, owner
			if tc.ownerFirst {
				first, second = owner, user
			}
			deleting(first)
			r := makeSnapshotReconciler(snapshotReconcilerScheme(), owner, user, content)

			result := reconcileDelete(t, r, first)

			assert.Zero(t, result.RequeueAfter, "a user that is not the last one does not wait")
			assertReleased(t, r, first)
			kept := storedContent(t, r)
			require.NotNil(t, kept, "the content stays for its other user")
			assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(second)}, kept.Status.BoundPodSnapshots)

			stored := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(second), stored))
			require.NoError(t, r.Delete(context.Background(), stored))
			reconcileDelete(t, r, second)

			assert.Nil(t, storedContent(t, r), "the last user deletes the content")
			assertReleased(t, r, second)
		})
	}
}

// Entries of the stored list count only while their PodSnapshot exists, has
// the same UID and is not being deleted.
func TestSnapshotReconciler_ListEntriesThatAreNotLiveDoNotKeepContent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		other func() *snapshotv1alpha1.PodSnapshot
	}{
		{name: "the PodSnapshot is gone", other: func() *snapshotv1alpha1.PodSnapshot { return nil }},
		{name: "the PodSnapshot was created again", other: func() *snapshotv1alpha1.PodSnapshot {
			recreated := contentUser("user", "uid-new")
			recreated.Status.BoundPodSnapshotContentName = nil
			return recreated
		}},
		{name: "the PodSnapshot is being deleted", other: func() *snapshotv1alpha1.PodSnapshot {
			return deleting(contentUser("user", "uid-2"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner, content := boundOwner()
			content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
				boundEntry(owner), boundEntry(contentUser("user", "uid-2")),
			}
			objs := []client.Object{deleting(owner), content}
			if other := tc.other(); other != nil {
				objs = append(objs, other)
			}
			r := makeSnapshotReconciler(snapshotReconcilerScheme(), objs...)

			reconcileDelete(t, r, owner)

			assert.Nil(t, storedContent(t, r))
			assertReleased(t, r, owner)
		})
	}
}

// Empty lists alone are not a reason to delete. Content from before the lists
// existed, or content that lost its status, stays while a PodSnapshot that is
// not being deleted names it. That PodSnapshot is not added to the list.
func TestSnapshotReconciler_KeepsContentThatAPodSnapshotNamesWithoutAnEntry(t *testing.T) {
	user := contentUser("user", "uid-2")
	owner, content := boundOwner()
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), deleting(owner), user, content)

	reconcileDelete(t, r, owner)

	assertReleased(t, r, owner)
	kept := storedContent(t, r)
	require.NotNil(t, kept)
	assert.Empty(t, kept.Status.BoundPodSnapshots, "a reference in a status only blocks the delete")

	stored := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(user), stored))
	require.NoError(t, r.Delete(context.Background(), stored))
	reconcileDelete(t, r, user)

	assert.Nil(t, storedContent(t, r), "the content goes with the PodSnapshot that kept it")
	assertReleased(t, r, user)
}

// A SharedSnapshot keeps its content while it is not being deleted. It counts
// when the content lists it, and when its status names the content before the
// content lists it. An entry of an object that is gone does not count.
func TestSnapshotReconciler_ASharedSnapshotKeepsContentWhileItIsLive(t *testing.T) {
	sharedSnapshot := func(uid string, mutate func(*snapshotv1alpha1.SharedSnapshot)) *snapshotv1alpha1.SharedSnapshot {
		shared := &snapshotv1alpha1.SharedSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "shared", UID: types.UID(uid), Finalizers: []string{sharedSnapshotFinalizer}},
		}
		if mutate != nil {
			mutate(shared)
		}
		return shared
	}
	cases := map[string]struct {
		shared *snapshotv1alpha1.SharedSnapshot
		listed bool
		kept   bool
	}{
		"the content lists it": {shared: sharedSnapshot("shared-uid", nil), listed: true, kept: true},
		"its status names the content, which does not list it yet": {
			shared: sharedSnapshot("shared-uid", func(shared *snapshotv1alpha1.SharedSnapshot) {
				shared.Status.ContentName = sharedContentName
			}),
			kept: true,
		},
		"its status names other content": {
			shared: sharedSnapshot("shared-uid", func(shared *snapshotv1alpha1.SharedSnapshot) {
				shared.Status.ContentName = "podsnapshotcontent-other"
			}),
		},
		"the content lists it and the object is gone":      {listed: true},
		"the content lists an object that has another UID": {shared: sharedSnapshot("new-uid", nil), listed: true},
		"the content lists it and the object is being deleted": {
			shared: sharedSnapshot("shared-uid", func(shared *snapshotv1alpha1.SharedSnapshot) {
				shared.DeletionTimestamp = ptr.To(metav1.Now())
			}),
			listed: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			owner, content := boundOwner()
			content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}
			if tc.listed {
				content.Status.SharedSnapshots = []snapshotv1alpha1.BoundSharedSnapshot{{Name: "shared", UID: "shared-uid"}}
			}
			objects := []client.Object{deleting(owner), content}
			if tc.shared != nil {
				objects = append(objects, tc.shared)
			}
			r := makeSnapshotReconciler(snapshotReconcilerScheme(), objects...)

			reconcileDelete(t, r, owner)

			assertReleased(t, r, owner)
			kept := storedContent(t, r)
			if !tc.kept {
				assert.Nil(t, kept, "the content goes with its last user")
				return
			}
			require.NotNil(t, kept)
			assert.Empty(t, kept.Status.BoundPodSnapshots)
		})
	}
}

// A user that is added between the check and the delete changes the content,
// so the delete fails on its precondition. The next pass finds the new user.
func TestSnapshotReconciler_AUserThatIsAddedDuringTheDeleteKeepsContent(t *testing.T) {
	user := contentUser("user", "uid-2")
	user.Status.BoundPodSnapshotContentName = nil
	owner, content := boundOwner()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}
	added := false
	r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent && !added {
				added = true
				current := &snapshotv1alpha1.PodSnapshotContent{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
					return err
				}
				current.Status.BoundPodSnapshots = append(current.Status.BoundPodSnapshots, boundEntry(user))
				if err := c.Status().Update(ctx, current); err != nil {
					return err
				}
			}
			return c.Delete(ctx, obj, opts...)
		},
	}, deleting(owner), user, content)

	result := reconcileDelete(t, r, owner)

	assert.Equal(t, snapshotContentDeleteRequeue, result.RequeueAfter)
	assertNotReleased(t, r, owner)
	require.NotNil(t, storedContent(t, r), "the delete with a stale resource version is refused")

	reconcileDelete(t, r, owner)

	assertReleased(t, r, owner)
	kept := storedContent(t, r)
	require.NotNil(t, kept)
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(user)}, kept.Status.BoundPodSnapshots)
}

// A failed write of the list keeps the PodSnapshot and the content. The
// reconcile runs again.
func TestSnapshotReconciler_DeleteWaitsWhenTheListWriteFails(t *testing.T) {
	owner, content := boundOwner()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}
	r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent {
				return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), obj.GetName(), nil)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}, deleting(owner), content)

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(owner)})

	require.Error(t, err)
	assertNotReleased(t, r, owner)
	kept := storedContent(t, r)
	require.NotNil(t, kept)
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}, kept.Status.BoundPodSnapshots)
}

// Content that is being deleted can wait for its artifact cleanup. The
// PodSnapshot waits with it and writes nothing to it.
func TestSnapshotReconciler_DeleteWaitsForContentThatIsBeingDeleted(t *testing.T) {
	owner, content := boundOwner()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}
	content.Finalizers = []string{"example.com/hold"}
	content.DeletionTimestamp = ptr.To(metav1.Now())
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), deleting(owner), content)

	result := reconcileDelete(t, r, owner)

	assert.Equal(t, snapshotContentDeleteRequeue, result.RequeueAfter)
	assertNotReleased(t, r, owner)
	kept := storedContent(t, r)
	require.NotNil(t, kept)
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}, kept.Status.BoundPodSnapshots)
}

// The cache of the content can be behind. A cache that does not have the
// content yet must not release the PodSnapshot without the delete.
func TestSnapshotReconciler_DeletesContentThatTheCacheDoesNotHaveYet(t *testing.T) {
	owner, content := boundOwner()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner)}
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), deleting(owner), content)
	apiServer, isWatch := r.Client.(client.WithWatch)
	require.True(t, isWatch)
	r.Client = interceptor.NewClient(apiServer, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent {
				return apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	reconcileDelete(t, r, owner)

	err := apiServer.Get(context.Background(), types.NamespacedName{Name: sharedContentName}, &snapshotv1alpha1.PodSnapshotContent{})
	assert.True(t, apierrors.IsNotFound(err), "the content is deleted")
	stored := &snapshotv1alpha1.PodSnapshot{}
	if err := apiServer.Get(context.Background(), client.ObjectKeyFromObject(owner), stored); err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(stored, podSnapshotFinalizer))
	} else {
		assert.True(t, apierrors.IsNotFound(err))
	}
}

// A check that cannot read the users keeps the PodSnapshot and the content.
func TestSnapshotReconciler_DeleteWaitsWhenTheUsersCannotBeRead(t *testing.T) {
	owner, content := boundOwner()
	r := makeSnapshotReconcilerWithInterceptor(snapshotReconcilerScheme(), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, isSnapshots := list.(*snapshotv1alpha1.PodSnapshotList); isSnapshots {
				return apierrors.NewServiceUnavailable("try again")
			}
			return c.List(ctx, list, opts...)
		},
	}, deleting(owner), content)

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(owner)})

	require.Error(t, err)
	assertNotReleased(t, r, owner)
	assert.NotNil(t, storedContent(t, r))
}

// Content that lost its last user does not get a new one.
func TestAddBoundPodSnapshotRefusesContentThatIsBeingDeleted(t *testing.T) {
	owner, content := boundOwner()
	content.Finalizers = []string{"example.com/hold"}
	content.DeletionTimestamp = ptr.To(metav1.Now())
	r := makeSnapshotReconciler(snapshotReconcilerScheme(), owner, content)

	err := r.addBoundPodSnapshot(context.Background(), owner, content)

	require.ErrorContains(t, err, "is being deleted")
	assert.Empty(t, storedContent(t, r).Status.BoundPodSnapshots)
}

// A content event reaches the PodSnapshot of the checkpoint and each listed
// PodSnapshot. The owner is in both places: controller-runtime adds equal
// requests to the queue one time.
func TestSnapshotContentToSnapshot_EnqueuesEachUser(t *testing.T) {
	user := contentUser("user", "uid-2")
	owner, content := boundOwner()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{boundEntry(owner), boundEntry(user)}

	assert.Equal(t, []reconcile.Request{
		{NamespacedName: client.ObjectKeyFromObject(owner)},
		{NamespacedName: client.ObjectKeyFromObject(owner)},
		{NamespacedName: client.ObjectKeyFromObject(user)},
	}, podSnapshotContentToPodSnapshot(context.Background(), content))

	// Imported content has no PodSnapshot of a checkpoint.
	imported := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "imported"},
		Status:     snapshotv1alpha1.PodSnapshotContentStatus{BoundPodSnapshots: []snapshotv1alpha1.BoundPodSnapshot{boundEntry(user)}},
	}
	assert.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(user)}},
		podSnapshotContentToPodSnapshot(context.Background(), imported))

	// Content with no user, and an object of another kind, wake nothing.
	unused := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "unused"}}
	assert.Empty(t, podSnapshotContentToPodSnapshot(context.Background(), unused))
	assert.Empty(t, podSnapshotContentToPodSnapshot(context.Background(), owner))
}
