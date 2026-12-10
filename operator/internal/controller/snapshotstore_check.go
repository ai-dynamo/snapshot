// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/storageprobe"
)

// checkStore runs the access check. It returns the reason and message of a
// failure, or an empty reason when the store can be used.
func (r *SnapshotStoreReconciler) checkStore(ctx context.Context,
	store *snapshotv1alpha1.SnapshotStore,
) (string, string) {
	ctx, cancel := context.WithTimeout(ctx, r.checkTimeout())
	defer cancel()
	target := storageprobe.Target{ClusterID: r.ClusterID}
	switch {
	case store.Spec.PVC != nil:
		mount, ok := r.MountPath(store.Spec.PVC.ClaimName)
		if !ok {
			return ReasonClaimNotMounted, fmt.Sprintf("claim %q is not mounted by the operator", store.Spec.PVC.ClaimName)
		}
		target.PVC = &storageprobe.PVC{MountPath: mount, BasePath: pvcBasePath(store.Spec.PVC)}
	case store.Spec.S3 != nil:
		s3Spec := store.Spec.S3
		target.S3 = &storageprobe.S3{
			Endpoint:  s3Spec.Endpoint,
			Region:    s3Spec.Region,
			Bucket:    s3Spec.Bucket,
			Prefix:    s3Spec.Prefix,
			PathStyle: s3Spec.Addressing == "path",
			AllowHTTP: s3Spec.AllowHTTP,
		}
		if ref := s3Spec.CredentialsSecretRef; ref != nil {
			data, err := r.readSecretKey(ctx, ref.Name, ref.Key)
			if err != nil {
				return ReasonCredentialsUnavailable, err.Error()
			}
			target.S3.Credentials = data
		}
		if ref := s3Spec.CABundleConfigMapRef; ref != nil {
			data, err := r.readConfigMapKey(ctx, ref.Name, ref.Key)
			if err != nil {
				return ReasonStoreUnreachable, err.Error()
			}
			target.S3.CABundle = data
		}
		var startup []byte
		if r.StartupCABundle != nil {
			var err error
			if startup, err = r.StartupCABundle(); err != nil {
				return ReasonStoreUnreachable, fmt.Sprintf("the CA bundle that PageBroker started with cannot be read: %v", err)
			}
		}
		if message := restoreSettingsMismatch(target.S3.CABundle, startup); message != "" {
			return ReasonRestoreSettingsMismatch, message
		}
	default:
		return ReasonInvalidLocation, "exactly one of pvc or s3 must be set"
	}

	err := r.Prober.Check(ctx, target)
	if err == nil {
		return "", ""
	}
	var failure *storageprobe.Failure
	if errors.As(err, &failure) && failure.Credentials {
		return ReasonCredentialsUnavailable, err.Error()
	}
	return ReasonStoreUnreachable, err.Error()
}

func (r *SnapshotStoreReconciler) readSecretKey(ctx context.Context, name, key string) ([]byte, error) {
	secret := &corev1.Secret{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: name}, secret); err != nil {
		return nil, fmt.Errorf("read Secret %q: %w", name, err)
	}
	data := secret.Data[key]
	if len(data) == 0 {
		return nil, fmt.Errorf("Secret %q has no key %q", name, key)
	}
	return data, nil
}

func (r *SnapshotStoreReconciler) readConfigMapKey(ctx context.Context, name, key string) ([]byte, error) {
	configMap := &corev1.ConfigMap{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: name}, configMap); err != nil {
		return nil, fmt.Errorf("read ConfigMap %q: %w", name, err)
	}
	if value := configMap.Data[key]; value != "" {
		return []byte(value), nil
	}
	if value := configMap.BinaryData[key]; len(value) > 0 {
		return value, nil
	}
	return nil, fmt.Errorf("ConfigMap %q has no key %q", name, key)
}

// restoreSettingsMismatch compares the CA bundle of a store with the startup
// bundle of PageBroker, byte by byte, and names both when they differ. Two
// ConfigMaps with the same bundle match. An empty bundle means the system
// roots.
func restoreSettingsMismatch(store, startup []byte) string {
	if bytes.Equal(store, startup) {
		return ""
	}
	return fmt.Sprintf("the CA bundle of the store (%s) differs from the CA bundle that PageBroker started with (%s); "+
		"the native restore engine trusts only the startup bundle, so the store could not restore",
		describeBundle(store), describeBundle(startup))
}

func describeBundle(bundle []byte) string {
	if len(bundle) == 0 {
		return "the system roots"
	}
	sum := sha256.Sum256(bundle)
	return fmt.Sprintf("sha256:%x", sum[:6])
}
