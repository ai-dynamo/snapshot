// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
)

func testStoreBackendFactory(t *testing.T, mounts map[string]string, objects ...runtime.Object) storeBackendFactory {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	return storeBackendFactory{
		reader:    fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objects...).Build(),
		namespace: "snapshot",
		mountPath: func(claim string) (string, bool) { path, ok := mounts[claim]; return path, ok },
	}
}

func TestStoreBackendFactoryServesAPVCStoreAtItsSubPath(t *testing.T) {
	mount := t.TempDir()
	factory := testStoreBackendFactory(t, map[string]string{"team-a": mount})
	store := &snapshotv1alpha1.SnapshotStore{Spec: snapshotv1alpha1.SnapshotStoreSpec{
		PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: "team-a", SubPath: "prod"},
	}}

	backend, err := factory.BackendFor(context.Background(), store)
	require.NoError(t, err)
	_, err = backend.WriteMarker(context.Background(), "uid-1", backends.MarkerOrigin, []byte("x"))
	require.NoError(t, err)

	_, err = os.Stat(filepath.Join(mount, "prod", "artifacts", "uid-1", backends.MarkerOrigin))
	assert.NoError(t, err, "the store keeps its snapshots below its own subPath")
}

func TestStoreBackendFactoryRefusesWhatItCannotReach(t *testing.T) {
	factory := testStoreBackendFactory(t, map[string]string{"team-a": t.TempDir()})
	for name, spec := range map[string]snapshotv1alpha1.SnapshotStoreSpec{
		"claim not mounted": {PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: "other"}},
		"subPath leaves":    {PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: "team-a", SubPath: "../escape"}},
		"no location":       {},
		"both locations": {
			PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: "team-a"},
			S3:  &snapshotv1alpha1.S3StoreSpec{Bucket: "b", Region: "r"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := factory.BackendFor(context.Background(), &snapshotv1alpha1.SnapshotStore{Spec: spec})
			assert.Error(t, err)
		})
	}
}

func TestStoreBackendFactoryBuildsAnS3StoreWithAndWithoutASecret(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "snapshot", Name: "creds"},
		Data:       map[string][]byte{"credentials": []byte("[default]\naws_access_key_id=a\naws_secret_access_key=b\n")},
	}
	factory := testStoreBackendFactory(t, nil, secret)
	for name, ref := range map[string]*snapshotv1alpha1.SecretKeyReference{
		"workload identity": nil,
		"a Secret":          {Name: "creds", Key: "credentials"},
	} {
		t.Run(name, func(t *testing.T) {
			store := &snapshotv1alpha1.SnapshotStore{Spec: snapshotv1alpha1.SnapshotStoreSpec{
				S3: &snapshotv1alpha1.S3StoreSpec{
					Endpoint: "https://s3.example.com", Region: "us-east-1", Bucket: "b", Addressing: "path",
					CredentialsSecretRef: ref,
				},
			}}
			backend, err := factory.BackendFor(context.Background(), store)
			require.NoError(t, err)
			assert.Equal(t, backends.NameS3, backend.Name())
		})
	}
}
