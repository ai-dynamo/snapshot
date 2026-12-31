// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A stale reset must never initialize a replacement object.
func (c *Controller) initialize(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) error {
	next := obj.DeepCopy()
	maxSize := c.maxSize.DeepCopy()
	stamp := metav1.NewTime(c.clock.Now())
	next.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{
		Initialized: true,
		Used:        resource.NewQuantity(0, resource.BinarySI),
		MaxSize:     &maxSize,
		UpdatedAt:   &stamp,
	}
	writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	patch := client.MergeFromWithOptions(obj, client.MergeFromWithOptimisticLock{})
	return c.client.Status().Patch(writeCtx, next, patch)
}
