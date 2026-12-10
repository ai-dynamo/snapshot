// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	ReasonStoreNotFound = "StoreNotFound"
	ReasonStoreNotReady = "StoreNotReady"
	// ReasonNamespaceNotAllowed means the store does not admit the namespace
	// of the request.
	ReasonNamespaceNotAllowed = "NamespaceNotAllowed"
)

// snapshotStoreResolution is the result of looking up the store of a request. It
// is usable when it has no reason. Its store is nil when content is not bound
// to a store.
type snapshotStoreResolution struct {
	Store   *snapshotv1alpha1.SnapshotStore
	Reason  string
	Message string
}

func (r snapshotStoreResolution) Usable() bool { return r.Reason == "" }

// resolveSnapshotStore returns the store a request in namespace names, or the
// default store. While binding is off, only the default store is usable.
// cleanupStoreID is the store ID that artifact cleanup serves; empty skips
// that check.
func resolveSnapshotStore(ctx context.Context, reader client.Reader, namespace, requested, defaultName string,
	bindingEnabled bool, cleanupStoreID string,
) (snapshotStoreResolution, error) {
	name := requested
	if name == "" {
		name = defaultName
	}
	if !bindingEnabled {
		if name != defaultName {
			return snapshotStoreResolution{
				Reason:  ReasonStoreNotReady,
				Message: fmt.Sprintf("store %q is not reconciled while new contents are not bound to a store", name),
			}, nil
		}
		return snapshotStoreResolution{}, nil
	}

	store := &snapshotv1alpha1.SnapshotStore{}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, store); err != nil {
		if apierrors.IsNotFound(err) {
			return snapshotStoreResolution{
				Reason:  ReasonStoreNotFound,
				Message: fmt.Sprintf("store %q does not exist", name),
			}, nil
		}
		return snapshotStoreResolution{}, fmt.Errorf("get SnapshotStore %q: %w", name, err)
	}
	return storeUsability(store, namespace, cleanupStoreID), nil
}

// storeUsability says whether new content of a request in namespace can be
// bound through the store.
func storeUsability(store *snapshotv1alpha1.SnapshotStore, namespace, cleanupStoreID string) snapshotStoreResolution {
	if !store.DeletionTimestamp.IsZero() {
		return snapshotStoreResolution{
			Store:   store,
			Reason:  ReasonStoreTerminating,
			Message: fmt.Sprintf("store %q is being deleted", store.Name),
		}
	}
	cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	if cond == nil || cond.Status != metav1.ConditionTrue || store.Status.StoreID == "" {
		message := fmt.Sprintf("store %q is not ready", store.Name)
		if cond != nil {
			message = fmt.Sprintf("store %q is not ready: %s: %s", store.Name, cond.Reason, cond.Message)
		}
		return snapshotStoreResolution{Store: store, Reason: ReasonStoreNotReady, Message: message}
	}
	if !store.Spec.AllowedNamespaces.Admits(namespace) {
		return snapshotStoreResolution{
			Store:   store,
			Reason:  ReasonNamespaceNotAllowed,
			Message: fmt.Sprintf("store %q does not allow namespace %q in allowedNamespaces", store.Name, namespace),
		}
	}
	// Artifact cleanup does not read the reclaim policy of content.
	if store.Spec.ReclaimPolicy == snapshotv1alpha1.ReclaimPolicyRetain {
		return snapshotStoreResolution{
			Store:   store,
			Reason:  ReasonStoreNotReady,
			Message: fmt.Sprintf("store %q has the reclaim policy Retain, which is not supported", store.Name),
		}
	}
	// Artifact cleanup serves one store.
	if cleanupStoreID != "" && store.Status.StoreID != cleanupStoreID {
		return snapshotStoreResolution{
			Store:   store,
			Reason:  ReasonStoreNotReady,
			Message: fmt.Sprintf("store %q is not the store in the storage configuration, and artifact cleanup serves only that store", store.Name),
		}
	}
	return snapshotStoreResolution{Store: store}
}
