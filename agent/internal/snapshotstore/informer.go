// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// GVR is the cluster-scoped SnapshotStore resource.
var GVR = snapshotv1alpha1.GroupVersion.WithResource("snapshotstores")

// InformerSource reads stores from a dynamic informer.
type InformerSource struct {
	Informer cache.SharedIndexInformer
}

func (s InformerSource) Synced() bool {
	return s.Informer != nil && s.Informer.HasSynced()
}

func (s InformerSource) Get(name string) (*snapshotv1alpha1.SnapshotStore, bool) {
	obj, exists, err := s.Informer.GetIndexer().GetByKey(name)
	if err != nil || !exists {
		return nil, false
	}
	return fromInformerObject(obj)
}

func (s InformerSource) List() []*snapshotv1alpha1.SnapshotStore {
	objects := s.Informer.GetIndexer().List()
	stores := make([]*snapshotv1alpha1.SnapshotStore, 0, len(objects))
	for _, obj := range objects {
		if store, ok := fromInformerObject(obj); ok {
			stores = append(stores, store)
		}
	}
	return stores
}

func fromInformerObject(obj any) (*snapshotv1alpha1.SnapshotStore, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	store := &snapshotv1alpha1.SnapshotStore{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, store); err != nil {
		return nil, false
	}
	return store, true
}
