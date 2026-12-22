// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// checkpointFixture groups the request, its record and the capture source Pods.
type checkpointFixture struct {
	group   *snapshotv1alpha1.PodGroupSnapshot
	content *snapshotv1alpha1.PodGroupSnapshotContent
	sources []*corev1.Pod
	agent   *corev1.Pod
}

type checkpointFixtureOption func(*checkpointFixture)

func newCheckpointFixture(group *snapshotv1alpha1.PodGroupSnapshot, options ...checkpointFixtureOption) checkpointFixture {
	f := checkpointFixture{group: group.DeepCopy()}
	for _, option := range options {
		option(&f)
	}
	return f
}

func withCheckpointBinding(f *checkpointFixture) {
	group := f.group
	record := checkpointRecord(group)
	group.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	for rank, member := range group.Spec.Members {
		if rank == len(group.Status.Members) {
			group.Status.Members = append(group.Status.Members, checkpointMemberStatus(member.ID, int32(rank), snapshotv1alpha1.CheckpointPhasePending))
		}
		group.Status.Members[rank].SourcePod = &snapshotv1alpha1.PodGroupMemberSourcePod{
			ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: member.Source.PodRef.Name, UID: types.UID("pod-uid-" + member.ID)},
			NodeName:       "node-1",
		}
	}
	f.content = record
}

func withReadyCheckpointSources(f *checkpointFixture) {
	f.agent = testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion))
	for _, member := range f.group.Spec.Members {
		f.sources = append(f.sources, checkpointSourcePod(member.ID, "node-1"))
	}
}

func (f checkpointFixture) objects() []client.Object {
	var objects []client.Object
	if f.group != nil {
		objects = append(objects, f.group)
	}
	if f.content != nil {
		objects = append(objects, f.content)
	}
	if f.agent != nil {
		objects = append(objects, f.agent)
	}
	for _, source := range f.sources {
		objects = append(objects, source)
	}
	return objects
}

type checkpointMemberFixture struct {
	snapshot *snapshotv1alpha1.PodSnapshot
	content  *snapshotv1alpha1.PodSnapshotContent
}

func (f checkpointMemberFixture) objects() []client.Object {
	return []client.Object{f.snapshot, f.content}
}

// newCheckpointMemberFixture returns the PodSnapshot of the member at rank, as the
// controller builds it and pinned as checkpointMemberStatus pins it, and the content bound to
// it, with the given conditions. Each call returns new objects.
func newCheckpointMemberFixture(group *snapshotv1alpha1.PodGroupSnapshot, rank int, snapConditions, contentConditions []metav1.Condition) checkpointMemberFixture {
	id := group.Spec.Members[rank].ID
	snap := checkpointChild(group, rank)
	snap.UID = types.UID("snap-uid-" + id)
	snap.Status = snapshotv1alpha1.PodSnapshotStatus{
		BoundPodSnapshotContentName: ptr.To("content-" + id),
		Conditions:                  snapConditions,
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "content-" + id, UID: types.UID("content-uid-" + id)},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: snap.Name, UID: snap.UID},
			PodGroup:       snap.Spec.PodGroup.DeepCopy(),
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: *snap.Spec.Source.PodRef, NodeName: "node-1"},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{Conditions: contentConditions},
	}
	return checkpointMemberFixture{snapshot: snap, content: content}
}

// sharedCheckpointClients uses the same store for cache and API reads.
func sharedCheckpointClients(objects ...client.Object) (client.WithWatch, client.WithWatch) {
	store := checkpointStore(objects...)
	return store, store
}

// checkpointClients starts the cache and API server from independent objects.
// Group status writes reach the API and any cached copy. New records reach both stores.
func checkpointClients(cached, live []client.Object) (client.WithWatch, client.WithWatch) {
	api := checkpointStore(live...)
	cache := interceptor.NewClient(checkpointStore(cached...), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if record, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				if err := api.Create(ctx, record.DeepCopy(), opts...); err != nil {
					return err
				}
			}
			return c.Create(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if subResource == "status" {
				switch obj.(type) {
				case *snapshotv1alpha1.PodGroupSnapshot, *snapshotv1alpha1.PodGroupSnapshotContent:
					if err := api.Status().Patch(ctx, obj.DeepCopyObject().(client.Object), patch, opts...); err != nil {
						return err
					}
					return client.IgnoreNotFound(c.SubResource(subResource).Patch(ctx, obj, patch, opts...))
				}
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	return cache, api
}
