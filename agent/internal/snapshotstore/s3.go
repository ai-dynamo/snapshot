// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	// defaultCredentialsKey and defaultCABundleKey are the keys that the API
	// server fills in when a store names a Secret or ConfigMap without a key.
	defaultCredentialsKey = "credentials"
	defaultCABundleKey    = "ca.crt"

	// readTimeout bounds the reads of one operation.
	readTimeout = 15 * time.Second

	// MaxS3SettingsBytes bounds the credentials and the CA bundle of one store
	// together. Both travel in every request to PageBroker, and a request must fit
	// the 64 KiB frame, so this leaves room for the rest of it.
	MaxS3SettingsBytes = 48 << 10
)

// S3Access is what an S3 store needs beyond its location: the contents of its
// Secret and CA bundle ConfigMap. Both stay in memory.
type S3Access struct {
	// Credentials is the shared-credentials content of the Secret. It is empty
	// when the store has no Secret, which selects workload identity.
	Credentials []byte
	// CABundle is the PEM bundle of the ConfigMap. It is empty when the store
	// names no ConfigMap, which selects the system roots.
	CABundle []byte
}

// SettingsDigest returns a SHA-256 digest of the credentials and the CA bundle
// of a store. PageBroker tells its S3 clients apart by it, so two requests
// share a client only when both contents are the same. Each part is prefixed
// with its length, so a byte that moves from one part to the other changes the
// digest.
func (a S3Access) SettingsDigest() string {
	hash := sha256.New()
	for _, part := range [][]byte{a.Credentials, a.CABundle} {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(part)))
		hash.Write(length[:])
		hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// S3Reader reads the Secret and the ConfigMap of an S3 store from the Snapshot
// namespace. It reads from the API server and never from a cache, so a rotated
// Secret reaches the next operation.
type S3Reader struct {
	Clientset kubernetes.Interface
	Namespace string
}

// Read returns the Secret and the CA bundle of a store. A read that fails, or
// a value that is empty, makes the store unavailable: an empty value is never
// taken for workload identity.
func (r S3Reader) Read(ctx context.Context, spec *snapshotv1alpha1.S3StoreSpec) (S3Access, error) {
	var access S3Access
	if spec.CredentialsSecretRef == nil && spec.CABundleConfigMapRef == nil {
		return access, nil
	}
	if r.Clientset == nil || r.Namespace == "" {
		return access, unavailable("the agent does not know the namespace of the Secrets of stores")
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	if ref := spec.CredentialsSecretRef; ref != nil {
		key := keyOrDefault(ref.Key, defaultCredentialsKey)
		secret, err := r.Clientset.CoreV1().Secrets(r.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return access, readFailure("Secret", ref.Name, err)
		}
		access.Credentials = secret.Data[key]
		if len(access.Credentials) == 0 {
			return access, unavailable("Secret %q has no value under key %q", ref.Name, key)
		}
	}
	if ref := spec.CABundleConfigMapRef; ref != nil {
		key := keyOrDefault(ref.Key, defaultCABundleKey)
		configMap, err := r.Clientset.CoreV1().ConfigMaps(r.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return access, readFailure("ConfigMap", ref.Name, err)
		}
		if value := configMap.Data[key]; value != "" {
			access.CABundle = []byte(value)
		} else {
			access.CABundle = configMap.BinaryData[key]
		}
		if len(access.CABundle) == 0 {
			return access, unavailable("ConfigMap %q has no value under key %q", ref.Name, key)
		}
	}
	if size := len(access.Credentials) + len(access.CABundle); size > MaxS3SettingsBytes {
		return access, unavailable("the credentials and the CA bundle of the store are %d bytes, and the limit is %d bytes",
			size, MaxS3SettingsBytes)
	}
	return access, nil
}

func keyOrDefault(key, fallback string) string {
	if key == "" {
		return fallback
	}
	return key
}

// readFailure turns a failed read into a StoreUnavailable error. It names the
// object and the cause, and never a value.
func readFailure(kind, name string, err error) error {
	switch {
	case apierrors.IsForbidden(err):
		return unavailable("the agent may not read %s %q", kind, name)
	case apierrors.IsNotFound(err):
		return unavailable("%s %q does not exist", kind, name)
	default:
		return unavailable("read %s %q: %v", kind, name, err)
	}
}
