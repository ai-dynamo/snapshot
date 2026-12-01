// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// TestReconcileFailsWhatItEnsures covers an attempt whose member failed before
// its session opened: the reconcile that ensures the session also fails it.
func TestReconcileFailsWhatItEnsures(t *testing.T) {
	const node = "node-0"
	g := newSnapshot("snapshot-uid", "a", "b")
	g.CreationTimestamp = metav1.Now()
	g.Status.Members = []v1alpha1.PodGroupSnapshotMemberStatus{
		{ID: "a", SourcePod: newSourcePod("a", node),
			PodSnapshot: &v1alpha1.ObjectIdentity{Name: "group-a", UID: "podsnapshot-a"}},
		{ID: "b", Rank: 1, SourcePod: newSourcePod("b", node), Phase: v1alpha1.CheckpointPhaseFailed,
			Reason: v1alpha1.ReasonPodSnapshotDeleted},
	}
	coord := coordinatortest.Start(t)
	r := &reconciler{attempts: fakeAttempts(t, g), server: coord.Server, node: node, clock: clock.RealClock{}}
	result, err := r.Reconcile(context.Background(), requestFor(snapshotKind, g))
	require.NoError(t, err)
	assert.Zero(t, result.RequeueAfter, "nothing is left to look at again")
	ended, held := coord.Ended(g.UID)
	assert.True(t, held, "the session must be ensured")
	assert.True(t, ended, "the session must fail in the same reconcile")
}

// TestReconcileWaitsForRestorePrerequisites checks that session creation
// requires formation, runtime pins, and matching group content.
func TestReconcileWaitsForRestorePrerequisites(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*v1alpha1.PodGroupRestore)
	}{
		{"unformed with a recorded Pod", func(r *v1alpha1.PodGroupRestore) {
			member := r.Status.Members[0]
			r.Status = v1alpha1.PodGroupRestoreStatus{Pods: []v1alpha1.PodGroupRestorePod{{
				Name: member.Pod.Name, UID: member.Pod.UID, MemberID: member.ID, Claimed: true,
			}}}
		}},
		{"formed but unpinned", func(r *v1alpha1.PodGroupRestore) {
			for i := range r.Status.Members {
				r.Status.Members[i].NodeName = ""
			}
		}},
		{"content is missing", func(r *v1alpha1.PodGroupRestore) { r.Status.GroupContentRef.Name = "missing" }},
		{"content has another UID", func(r *v1alpha1.PodGroupRestore) { r.Status.GroupContentRef.UID = "old-uid" }},
		{"only rank zero is present", func(r *v1alpha1.PodGroupRestore) { r.Status.Members = r.Status.Members[:1] }},
		{"a formed member is not in the content", func(r *v1alpha1.PodGroupRestore) { r.Status.Members[1].ID = "other" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			content := newGroupContent("content-uid", "a", "b")
			restore := newRestore(content, "a", "b")
			for i := range restore.Status.Members {
				restore.Status.Members[i].NodeName = "node"
			}
			tt.change(restore)
			coord := coordinatortest.Start(t)
			r := &reconciler{
				attempts: fakeAttempts(t, restore, content), server: coord.Server, node: "node", clock: clock.RealClock{},
			}
			result, err := r.Reconcile(t.Context(), requestFor(restoreKind, restore))
			require.NoError(t, err)
			assert.Zero(t, result.RequeueAfter)
			_, held := coord.Ended(restore.UID)
			assert.False(t, held)
		})
	}
}

// TestReconcileRestoreWhenContentReadFails checks that a content read error
// blocks creation while member-node lookup and held-session cleanup work.
func TestReconcileRestoreWhenContentReadFails(t *testing.T) {
	for _, tt := range []struct {
		name  string
		act   action
		ended bool
		held  bool
	}{
		{"creation returns the read error", ensure, false, false},
		{"cancel a held session", cancel, true, true},
		{"fail a held session", fail, true, true},
		{"remove a final held session at its deadline", remove, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const node = "node"
			content := newGroupContent("content-uid", "a", "b")
			restore := newRestore(content, "b", "a")
			now := metav1.Now()
			restore.Status.FormedTime = &now
			for i := range restore.Status.Members {
				restore.Status.Members[i].NodeName = node
			}
			a := restoreAttempt(restore)
			a.rankRestore(content)
			coord := coordinatortest.Start(t)
			if tt.act != ensure {
				require.NoError(t, coord.Ensure(t.Context(), a.spec))
				ended, held := coord.Ended(restore.UID)
				require.True(t, held)
				require.False(t, ended)
			}
			clock := clocktesting.NewFakePassiveClock(now.Time)
			switch tt.act {
			case cancel:
				restore.DeletionTimestamp = &now
				restore.Finalizers = []string{v1alpha1.PodGroupInUseFinalizer}
			case fail:
				restore.Status.Members[0].Phase = v1alpha1.RestorePhaseFailed
				restore.Status.Members[0].Reason = v1alpha1.PodGroupReasonTargetPodDeleted
			case remove:
				restore.Status.Conditions = failed
				clock.SetTime(a.spec.Deadline)
			}
			readErr := errors.New("content read failed")
			reads := 0
			as := &Attempts{reader: fakeReader(t, restore, content).WithInterceptorFuncs(interceptor.Funcs{
				Get: func(
					ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
				) error {
					if _, ok := obj.(*v1alpha1.PodGroupSnapshotContent); ok {
						reads++
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()}
			nodes, err := as.MemberNodes(t.Context(), restore.UID)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"a": node, "b": node}, nodes)
			assert.Zero(t, reads, "authorization reads the restore alone")

			r := &reconciler{attempts: as, server: coord.Server, node: node, clock: clock}
			_, err = r.Reconcile(t.Context(), requestFor(restoreKind, restore))
			if tt.act == ensure {
				require.ErrorIs(t, err, readErr)
				assert.Equal(t, 1, reads)
			} else {
				require.NoError(t, err)
				assert.Zero(t, reads, "a held session does not read the content")
			}
			ended, held := coord.Ended(restore.UID)
			assert.Equal(t, tt.held, held)
			assert.Equal(t, tt.ended, ended)
		})
	}
}

// TestGroupContentEventCreatesRestoreSession reconciles a restore before its
// content is visible, then opens the session on the content event alone.
func TestGroupContentEventCreatesRestoreSession(t *testing.T) {
	ctx := t.Context()
	content := newGroupContent("content-uid", "a", "b")
	restore := newRestore(content, "b", "a")
	formed := metav1.Now()
	restore.Status.FormedTime = &formed
	restore.Status.Members[0].NodeName = "node-b"
	restore.Status.Members[1].NodeName = "node-a"
	reader := fakeReader(t, restore).Build()
	coord := coordinatortest.Start(t)
	r := &reconciler{
		attempts: &Attempts{reader: reader}, server: coord.Server, node: "node-a", clock: clock.RealClock{},
	}
	req := requestFor(restoreKind, restore)

	result, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Zero(t, result.RequeueAfter)
	_, held := coord.Ended(restore.UID)
	require.False(t, held)

	require.NoError(t, reader.Create(ctx, content))
	requests := groupContentRequests(reader, logr.Discard())(ctx, content)
	require.Equal(t, []request{req}, requests)
	_, err = r.Reconcile(ctx, requests[0])
	require.NoError(t, err)
	ended, held := coord.Ended(restore.UID)
	assert.True(t, held)
	assert.False(t, ended)
}

// TestGroupContentRequests checks that content events reach restores across
// namespaces by the recorded content UID, and that list failures are logged.
func TestGroupContentRequests(t *testing.T) {
	ctx := context.Background()
	restoreOf := func(content *v1alpha1.PodGroupSnapshotContent, namespace, name string) *v1alpha1.PodGroupRestore {
		r := newRestore(content, "a")
		r.Namespace, r.Name, r.UID = namespace, name, types.UID(name+"-uid")
		return r
	}
	twice := newGroupContent("twice-uid", "a")
	other := newGroupContent("other-uid", "a")
	other.Name = "other"
	replacement := twice.DeepCopy()
	replacement.UID = "replacement-uid"
	first := restoreOf(twice, "first-namespace", "first")
	second := restoreOf(twice, "second-namespace", "second")
	ofOther := restoreOf(other, "first-namespace", "of-other")
	unformed := restoreOf(twice, "first-namespace", "unformed")
	unformed.Status = v1alpha1.PodGroupRestoreStatus{}
	reader := fakeReader(t, first, second, ofOther, unformed).Build()
	requests := groupContentRequests(reader, logr.Discard())

	want := []request{requestFor(restoreKind, first), requestFor(restoreKind, second)}
	assert.ElementsMatch(t, want, requests(ctx, twice))
	assert.Equal(t, []request{requestFor(restoreKind, ofOther)}, requests(ctx, other))
	assert.Empty(t, requests(ctx, replacement), "a replacement has a different UID")

	t.Run("a failed List is logged", func(t *testing.T) {
		failing := fakeReader(t, first).WithInterceptorFuncs(interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errors.New("the cache is gone")
			},
		}).Build()
		var (
			mu    sync.Mutex
			lines []string
		)
		log := funcr.New(func(prefix, args string) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, args)
		}, funcr.Options{})
		assert.Empty(t, groupContentRequests(failing, log)(ctx, twice))
		require.Len(t, lines, 1)
		assert.Contains(t, lines[0], `"error"="the cache is gone"`)
	})
}
