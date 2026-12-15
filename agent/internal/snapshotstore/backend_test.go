// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestBackendResolverRefreshesS3SecretPerOperation(t *testing.T) {
	ctx := context.Background()
	client := fake.NewClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: "system"}, Data: map[string][]byte{"credentials": []byte("fake-first")}})
	s := store("s3", storeIDA, baseTime)
	s.Spec.S3 = &snapshotv1alpha1.S3StoreSpec{Bucket: "bucket", Region: "region", CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "credentials"}}
	resolver := Resolver{Source: fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{s}}, S3: S3Reader{Clientset: client, Namespace: "system"}}
	binding := &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA, SnapshotStoreName: "s3"}
	first, err := resolver.ResolveStorage(ctx, binding)
	require.NoError(t, err)
	secret, err := client.CoreV1().Secrets("system").Get(ctx, "credentials", metav1.GetOptions{})
	require.NoError(t, err)
	secret.Data["credentials"] = []byte("fake-second")
	_, err = client.CoreV1().Secrets("system").Update(ctx, secret, metav1.UpdateOptions{})
	require.NoError(t, err)
	binding.SnapshotStoreName = "" // canonical-ID resolution uses the same checks.
	second, err := resolver.ResolveStorage(ctx, binding)
	require.NoError(t, err)
	assert.Equal(t, []byte("fake-first"), first.GetS3().Credentials)
	assert.Equal(t, []byte("fake-second"), second.GetS3().Credentials)
	assert.NotEqual(t, first.GetS3().SettingsDigest, second.GetS3().SettingsDigest)
	binding.StoreID = storeIDB
	_, err = resolver.ResolveStorage(ctx, binding)
	require.Error(t, err)
}

func TestBackendResolverUsesDefaultAndListedPVCMounts(t *testing.T) {
	for _, claim := range []string{"default", "listed"} {
		t.Run(claim, func(t *testing.T) {
			s := store("pvc", storeIDA, baseTime)
			s.Spec.PVC = &snapshotv1alpha1.PVCStoreSpec{ClaimName: claim, SubPath: "snapshots"}
			mounts := map[string]bool{"/checkpoints": true, "/checkpoints/.claims/listed": true}
			resolver := Resolver{Source: fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{s}}, Claims: Claims{BasePath: "/checkpoints", ListedDirectory: ".claims", DefaultClaim: "default", Listed: []string{"listed"}, MountPoints: func() (map[string]bool, error) { return mounts, nil }}}
			binding := &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA, SnapshotStoreName: "pvc"}
			backend, err := resolver.ResolveStorage(context.Background(), binding)
			require.NoError(t, err)
			want := "/checkpoints/snapshots"
			if claim == "listed" {
				want = "/checkpoints/.claims/listed/snapshots"
			}
			assert.Equal(t, want, backend.GetFilesystem().GetDirectory())
			delete(mounts, "/checkpoints")
			delete(mounts, "/checkpoints/.claims/listed")
			_, err = resolver.ResolveStorage(context.Background(), binding)
			require.Error(t, err)
		})
	}
}
