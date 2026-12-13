// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"path"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/storage"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// storeIDOf derives the store ID from the location fields of a store.
func storeIDOf(store *snapshotv1alpha1.SnapshotStore, namespace string) (string, error) {
	switch {
	case store.Spec.PVC != nil && store.Spec.S3 == nil:
		return storage.PVC{
			Namespace: namespace, ClaimName: store.Spec.PVC.ClaimName, BasePath: pvcBasePath(store.Spec.PVC),
		}.StoreID()
	case store.Spec.S3 != nil && store.Spec.PVC == nil:
		return storage.S3{
			Endpoint: store.Spec.S3.Endpoint, Region: store.Spec.S3.Region,
			Bucket: store.Spec.S3.Bucket, Prefix: store.Spec.S3.Prefix,
		}.StoreID()
	default:
		return "", fmt.Errorf("exactly one of pvc or s3 must be set")
	}
}

// artifactsDirectory is the directory of a store that holds its snapshots.
const artifactsDirectory = "artifacts"

// pvcBasePath is the subPath of a store as the absolute path in its claim.
func pvcBasePath(spec *snapshotv1alpha1.PVCStoreSpec) string {
	return storage.PVCRoot + spec.SubPath
}

// storeLocation is the backend of a store and its normalized path in that
// backend, without a leading slash.
type storeLocation struct {
	backend string
	path    string
}

func locationOf(store *snapshotv1alpha1.SnapshotStore, namespace string) (storeLocation, error) {
	switch {
	case store.Spec.PVC != nil && store.Spec.S3 == nil:
		base, err := storage.PVC{
			Namespace: namespace, ClaimName: store.Spec.PVC.ClaimName, BasePath: pvcBasePath(store.Spec.PVC),
		}.NormalizedBasePath()
		if err != nil {
			return storeLocation{}, err
		}
		return storeLocation{
			backend: "pvc\x00" + store.Spec.PVC.ClaimName,
			path:    strings.TrimPrefix(base, storage.PVCRoot),
		}, nil
	case store.Spec.S3 != nil && store.Spec.PVC == nil:
		s3 := storage.S3{
			Endpoint: store.Spec.S3.Endpoint, Region: store.Spec.S3.Region,
			Bucket: store.Spec.S3.Bucket, Prefix: store.Spec.S3.Prefix,
		}
		endpoint, err := s3.NormalizedEndpoint()
		if err != nil {
			return storeLocation{}, err
		}
		prefix, err := s3.NormalizedPrefix()
		if err != nil {
			return storeLocation{}, err
		}
		return storeLocation{
			backend: strings.Join([]string{"s3", endpoint, s3.Region, s3.Bucket}, "\x00"),
			path:    prefix,
		}, nil
	default:
		return storeLocation{}, fmt.Errorf("exactly one of pvc or s3 must be set")
	}
}

// insideArtifactsOf reports whether l lies in the artifacts directory of parent.
func (l storeLocation) insideArtifactsOf(parent storeLocation) bool {
	if l.backend != parent.backend {
		return false
	}
	artifacts := path.Join(parent.path, artifactsDirectory)
	return l.path == artifacts || strings.HasPrefix(l.path, artifacts+"/")
}

// earlierStoreThatContains returns the name of an earlier store whose
// artifacts directory holds the location of store.
func (r *SnapshotStoreReconciler) earlierStoreThatContains(ctx context.Context,
	store *snapshotv1alpha1.SnapshotStore,
) (string, error) {
	location, err := locationOf(store, r.Namespace)
	if err != nil {
		return "", err
	}
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		return "", err
	}
	for i := range stores.Items {
		other := &stores.Items[i]
		if other.Name == store.Name || !r.createdBefore(other, store) {
			continue
		}
		if parent, err := locationOf(other, r.Namespace); err == nil && location.insideArtifactsOf(parent) {
			return other.Name, nil
		}
	}
	return "", nil
}

func (r *SnapshotStoreReconciler) earlierStoreAtTheSameLocation(ctx context.Context,
	store *snapshotv1alpha1.SnapshotStore, storeID string,
) (string, error) {
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		return "", err
	}
	for i := range stores.Items {
		other := &stores.Items[i]
		if other.Name == store.Name {
			continue
		}
		otherID, err := storeIDOf(other, r.Namespace)
		if err != nil || otherID != storeID {
			continue
		}
		if r.createdBefore(other, store) {
			return other.Name, nil
		}
	}
	return "", nil
}

// createdBefore orders two stores by creation time. The default store wins a
// tie, then the name decides.
func (r *SnapshotStoreReconciler) createdBefore(a, b *snapshotv1alpha1.SnapshotStore) bool {
	if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		if a.Name == r.DefaultStoreName || b.Name == r.DefaultStoreName {
			return a.Name == r.DefaultStoreName
		}
		return a.Name < b.Name
	}
	return a.CreationTimestamp.Before(&b.CreationTimestamp)
}

// storesToRecheck names the stores at the location of the changed store and
// the stores inside its artifacts directory.
func (r *SnapshotStoreReconciler) storesToRecheck(ctx context.Context, obj client.Object) []reconcile.Request {
	changed, ok := obj.(*snapshotv1alpha1.SnapshotStore)
	if !ok {
		return nil
	}
	storeID, err := storeIDOf(changed, r.Namespace)
	if err != nil {
		return nil
	}
	location, err := locationOf(changed, r.Namespace)
	if err != nil {
		return nil
	}
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list SnapshotStores")
		return nil
	}
	var requests []reconcile.Request
	for i := range stores.Items {
		other := &stores.Items[i]
		if other.Name == changed.Name {
			continue
		}
		otherID, err := storeIDOf(other, r.Namespace)
		if err != nil {
			continue
		}
		nested := false
		if otherLocation, err := locationOf(other, r.Namespace); err == nil {
			nested = otherLocation.insideArtifactsOf(location)
		}
		if otherID == storeID || nested {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: other.Name}})
		}
	}
	return requests
}
