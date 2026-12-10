// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ai-dynamo/snapshot/api/storage"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const defaultStoreRetry = 5 * time.Second

// DefaultSnapshotStoreCreator creates the default store from the storage
// configuration when the cluster has no store. If any store exists, it does
// nothing.
type DefaultSnapshotStoreCreator struct {
	Client client.Client
	// Reader reads without a cache.
	Reader client.Reader
	Name   string
	Config storage.Config
	// Recorder reports a default store that no longer matches the storage
	// values. Nil reports nothing.
	Recorder record.EventRecorder
}

// ReasonStoreValuesDiffer is the Warning Event reason on a default store that
// differs from the storage values of the operator.
const ReasonStoreValuesDiffer = "StoreValuesDiffer"

// Start checks once on the leader and retries until it succeeds or the context
// ends.
func (c *DefaultSnapshotStoreCreator) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("default-snapshot-store")
	return wait.PollUntilContextCancel(ctx, defaultStoreRetry, true, func(ctx context.Context) (bool, error) {
		if err := c.Ensure(ctx); err != nil {
			logger.Error(err, "Failed to ensure the default SnapshotStore; retrying")
			return false, nil
		}
		return true, nil
	})
}

// Ensure creates the default store when the cluster has no store.
func (c *DefaultSnapshotStoreCreator) Ensure(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("default-snapshot-store")
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := c.Reader.List(ctx, stores); err != nil {
		return fmt.Errorf("list SnapshotStores: %w", err)
	}
	if len(stores.Items) > 0 {
		for i := range stores.Items {
			if stores.Items[i].Name == c.Name {
				c.reportDifference(logger, &stores.Items[i])
				return nil
			}
		}
		logger.Info("The default SnapshotStore does not exist; PodSnapshots that name no store wait with StoreNotFound until it does",
			"store", c.Name)
		return nil
	}
	store := defaultStoreFromConfig(c.Name, c.Config)
	if store == nil {
		logger.Info("No store is configured, so no default SnapshotStore is created", "store", c.Name)
		return nil
	}
	err := c.Client.Create(ctx, store)
	switch {
	case apierrors.IsAlreadyExists(err):
		return nil
	case apierrors.IsInvalid(err):
		// The same values are refused on every try.
		logger.Error(err, "The storage configuration is not a valid SnapshotStore, so no default SnapshotStore is created; "+
			"change the storage values or create the store", "store", c.Name)
		return nil
	case err != nil:
		return fmt.Errorf("create SnapshotStore %q: %w", c.Name, err)
	}
	logger.Info("Created the default SnapshotStore from the storage configuration", "store", c.Name)
	return nil
}

// reportDifference tells the administrator that an edit of the storage values
// changed no store. Today the same edit switches the store; with stores it
// does not, because the default store exists already.
func (c *DefaultSnapshotStoreCreator) reportDifference(logger logr.Logger, store *snapshotv1alpha1.SnapshotStore) {
	want := defaultStoreFromConfig(c.Name, c.Config)
	if want == nil {
		return
	}
	field := storeSpecDifference(&want.Spec, &store.Spec)
	if field == "" {
		return
	}
	// The credentials, the CA bundle, the addressing and the HTTP setting are not part of the store
	// identity, so the administrator edits the store. A location change needs another store.
	action := "To switch, create a store and point storage.defaultStoreName at it"
	if isAccessSetting(field) {
		action = "Edit the store to match, or change the storage values back"
	}
	message := fmt.Sprintf("%s of the default store differs from the storage values of the operator; "+
		"the store is not changed. %s", field, action)
	logger.Info("The default SnapshotStore differs from the storage values", "store", store.Name, "field", field)
	if c.Recorder != nil {
		c.Recorder.Event(store, corev1.EventTypeWarning, ReasonStoreValuesDiffer, message)
	}
}

func isAccessSetting(field string) bool {
	switch field {
	case "spec.s3.addressing", "spec.s3.allowHTTP", "spec.s3.credentialsSecretRef", "spec.s3.caBundleConfigMapRef":
		return true
	}
	return false
}

// endpointOrRaw returns the normalized endpoint, or the endpoint as written when it is not valid.
func endpointOrRaw(endpoint string) string {
	if normalized, err := (storage.S3{Endpoint: endpoint}).NormalizedEndpoint(); err == nil {
		return normalized
	}
	return endpoint
}

// storeSpecDifference names the first field of the location, the credentials or
// the TLS settings that differs. It ignores the reclaim policy and the allowed
// namespaces, which an administrator edits on the store.
// The API server fills in the addressing and the keys of the references of a
// store, so an empty configured value matches the default that the stored one
// carries.
const (
	defaultAddressing = "virtual"
	defaultSecretKey  = "credentials"
	defaultCAKey      = "ca.crt"
)

func addressingOrDefault(addressing string) string {
	if addressing == "" {
		return defaultAddressing
	}
	return addressing
}

func keyOrDefault(key, fallback string) string {
	if key == "" {
		return fallback
	}
	return key
}

func secretRefsMatch(a, b *snapshotv1alpha1.SecretKeyReference) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Name == b.Name && keyOrDefault(a.Key, defaultSecretKey) == keyOrDefault(b.Key, defaultSecretKey)
}

func configMapRefsMatch(a, b *snapshotv1alpha1.ConfigMapKeyReference) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Name == b.Name && keyOrDefault(a.Key, defaultCAKey) == keyOrDefault(b.Key, defaultCAKey)
}

func storeSpecDifference(want, have *snapshotv1alpha1.SnapshotStoreSpec) string {
	switch {
	case want.PVC != nil && have.PVC == nil, want.S3 != nil && have.S3 == nil:
		return "spec.pvc or spec.s3"
	case want.PVC != nil:
		if want.PVC.ClaimName != have.PVC.ClaimName {
			return "spec.pvc.claimName"
		}
		return ""
	case want.S3 == nil:
		return ""
	}
	w, h := want.S3, have.S3
	for _, field := range []struct {
		name string
		same bool
	}{
		{"spec.s3.endpoint", endpointOrRaw(w.Endpoint) == endpointOrRaw(h.Endpoint)},
		{"spec.s3.region", w.Region == h.Region},
		{"spec.s3.bucket", w.Bucket == h.Bucket},
		{"spec.s3.prefix", w.Prefix == h.Prefix},
		{"spec.s3.addressing", addressingOrDefault(w.Addressing) == addressingOrDefault(h.Addressing)},
		{"spec.s3.allowHTTP", w.AllowHTTP == h.AllowHTTP},
		{"spec.s3.credentialsSecretRef", secretRefsMatch(w.CredentialsSecretRef, h.CredentialsSecretRef)},
		{"spec.s3.caBundleConfigMapRef", configMapRefsMatch(w.CABundleConfigMapRef, h.CABundleConfigMapRef)},
	} {
		if !field.same {
			return field.name
		}
	}
	return ""
}

// defaultStoreFromConfig describes the configured store as a store, or returns
// nil when no store is configured. Its location fields give the store ID of the
// configured store.
func defaultStoreFromConfig(name string, cfg storage.Config) *snapshotv1alpha1.SnapshotStore {
	store := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       snapshotv1alpha1.SnapshotStoreSpec{ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyDelete},
	}
	switch {
	case cfg.PVC != nil:
		store.Spec.PVC = &snapshotv1alpha1.PVCStoreSpec{ClaimName: cfg.PVC.ClaimName}
	case cfg.S3 != nil:
		// The store ID hashes the cleaned endpoint and prefix. A value that
		// cannot be cleaned is left for the API to refuse.
		endpoint, err := cfg.S3.NormalizedEndpoint()
		if err != nil {
			endpoint = cfg.S3.Endpoint
		}
		prefix, err := cfg.S3.NormalizedPrefix()
		if err != nil {
			prefix = cfg.S3.Prefix
		}
		// An empty key is left to the CRD defaults.
		s3 := &snapshotv1alpha1.S3StoreSpec{
			Endpoint: endpoint, Region: cfg.S3.Region, Bucket: cfg.S3.Bucket, Prefix: prefix,
			Addressing: cfg.S3.Addressing, AllowHTTP: cfg.S3.AllowHTTP,
		}
		if ref := cfg.S3.CredentialsSecretRef; ref != nil && ref.Name != "" {
			s3.CredentialsSecretRef = &snapshotv1alpha1.SecretKeyReference{Name: ref.Name, Key: ref.Key}
		}
		if ref := cfg.S3.CABundleConfigMapRef; ref != nil && ref.Name != "" {
			s3.CABundleConfigMapRef = &snapshotv1alpha1.ConfigMapKeyReference{Name: ref.Name, Key: ref.Key}
		}
		store.Spec.S3 = s3
	default:
		return nil
	}
	return store
}
