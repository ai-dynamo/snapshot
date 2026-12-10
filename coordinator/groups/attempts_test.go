// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// fakeReader returns a client that reads objs, indexed as Setup indexes them.
func fakeReader(t *testing.T, objs ...client.Object) *fake.ClientBuilder {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&v1alpha1.PodGroupSnapshot{}, uidField, indexUID).
		WithIndex(&v1alpha1.PodGroupRestore{}, uidField, indexUID).
		WithIndex(&v1alpha1.PodGroupRestore{}, groupContentRefField, indexGroupContentRef)
}

// fakeAttempts returns Attempts that read objs, indexed as Setup indexes them.
func fakeAttempts(t *testing.T, objs ...client.Object) *Attempts {
	t.Helper()
	return &Attempts{reader: fakeReader(t, objs...).Build()}
}

// assertAttempt asserts that got is want. A client reads a creation time back
// in the local time zone, so the deadlines are compared as instants.
func assertAttempt(t *testing.T, want attempt, got *attempt) {
	t.Helper()
	require.NotNil(t, got)
	assert.True(t, want.spec.Deadline.Equal(got.spec.Deadline), "deadline %v, want %v", got.spec.Deadline,
		want.spec.Deadline)
	want.spec.Deadline = time.Time{}
	unzoned := *got
	unzoned.spec.Deadline = time.Time{}
	assert.Equal(t, want, unzoned)
}

func TestAttempts(t *testing.T) {
	ctx := context.Background()
	snapshot := newSnapshot("snapshot-uid", "a", "b")
	snapshot.Status.Members = []v1alpha1.PodGroupSnapshotMemberStatus{{ID: "a", SourcePod: newSourcePod("a", "node-a")}}
	content := newGroupContent("content-uid", "a", "b")
	restore := newRestore(content, "b", "a")
	restore.Status.Members[0].NodeName = "node-b"
	as := fakeAttempts(t, snapshot, restore)

	t.Run("get", func(t *testing.T) {
		a, err := as.get(ctx, snapshot.UID)
		require.NoError(t, err)
		assertAttempt(t, captureAttempt(snapshot), a)
		a, err = as.get(ctx, restore.UID)
		require.NoError(t, err)
		assertAttempt(t, restoreAttempt(restore), a)
		a, err = as.get(ctx, "unknown")
		require.ErrorIs(t, err, session.ErrNotFound)
		assert.Nil(t, a)
	})

	t.Run("MemberNode", func(t *testing.T) {
		for _, tt := range []struct {
			uid          types.UID
			member, node string
			found        bool
			err          error
		}{
			{snapshot.UID, "a", "node-a", true, nil},
			{snapshot.UID, "b", "", true, nil},
			{restore.UID, "a", "", true, nil},
			{restore.UID, "b", "node-b", true, nil},
			{restore.UID, "missing", "", false, nil},
			{"unknown", "a", "", false, session.ErrNotFound},
		} {
			node, found, err := as.MemberNode(ctx, tt.uid, tt.member)
			require.ErrorIs(t, err, tt.err)
			assert.Equal(t, tt.node, node)
			assert.Equal(t, tt.found, found)
		}
	})

}
