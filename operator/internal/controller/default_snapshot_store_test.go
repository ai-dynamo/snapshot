// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/api/storage"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func newDefaultStoreCreator(t *testing.T, cfg storage.Config, objects ...client.Object) (*DefaultSnapshotStoreCreator, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	return &DefaultSnapshotStoreCreator{Client: c, Reader: c, Name: "default", Config: cfg}, c
}

func storeNames(t *testing.T, c client.Client) []string {
	t.Helper()
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	require.NoError(t, c.List(t.Context(), stores))
	var names []string
	for _, store := range stores.Items {
		names = append(names, store.Name)
	}
	return names
}

func TestDefaultStoreIsCreatedFromAPVCStore(t *testing.T) {
	creator, c := newDefaultStoreCreator(t, storage.Config{PVC: &storage.PVC{Namespace: "snapshot", ClaimName: "snapshot-pvc", BasePath: "/"}})

	require.NoError(t, creator.Ensure(t.Context()))

	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, c.Get(t.Context(), types.NamespacedName{Name: "default"}, store))
	require.NotNil(t, store.Spec.PVC)
	assert.Equal(t, "snapshot-pvc", store.Spec.PVC.ClaimName)
	assert.Empty(t, store.Spec.PVC.SubPath)
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyDelete, store.Spec.ReclaimPolicy)
	want, err := storage.PVC{Namespace: "snapshot", ClaimName: "snapshot-pvc", BasePath: "/"}.StoreID()
	require.NoError(t, err)
	got, err := storeIDOf(store, "snapshot")
	require.NoError(t, err)
	assert.Equal(t, want, got, "the store has the store ID that bound content already carries")
}

func TestDefaultStoreIsCreatedFromAnS3StoreWithItsAccessSettings(t *testing.T) {
	cfg := storage.Config{S3: &storage.S3{
		Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "snapshots", Prefix: "team-a",
		CredentialsSecretRef: &storage.KeyRef{Name: "s3-credentials"},
		Addressing:           "path",
		AllowHTTP:            true,
		CABundleConfigMapRef: &storage.KeyRef{Name: "s3-ca", Key: "bundle.pem"},
	}}
	creator, c := newDefaultStoreCreator(t, cfg)

	require.NoError(t, creator.Ensure(t.Context()))

	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, c.Get(t.Context(), types.NamespacedName{Name: "default"}, store))
	s3 := store.Spec.S3
	require.NotNil(t, s3)
	assert.Equal(t, "team-a", s3.Prefix)
	assert.Equal(t, "path", s3.Addressing)
	assert.True(t, s3.AllowHTTP)
	assert.Equal(t, &snapshotv1alpha1.SecretKeyReference{Name: "s3-credentials"}, s3.CredentialsSecretRef, "the key is left to the CRD default")
	assert.Equal(t, &snapshotv1alpha1.ConfigMapKeyReference{Name: "s3-ca", Key: "bundle.pem"}, s3.CABundleConfigMapRef)
	want, err := cfg.S3.StoreID()
	require.NoError(t, err)
	got, err := storeIDOf(store, "snapshot")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestDefaultStoreIsSeededWithTheCleanedPrefix(t *testing.T) {
	for raw, cleaned := range map[string]string{"team/": "team", "team//a/./b/": "team/a/b", "./": "", "team/artifacts": "team/artifacts"} {
		cfg := storage.Config{S3: &storage.S3{Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "snapshots", Prefix: raw}}
		creator, c := newDefaultStoreCreator(t, cfg)

		require.NoError(t, creator.Ensure(t.Context()))

		store := &snapshotv1alpha1.SnapshotStore{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKey{Name: "default"}, store))
		assert.Equal(t, cleaned, store.Spec.S3.Prefix, raw)
		legacyID, err := cfg.S3.StoreID()
		require.NoError(t, err)
		seededID, err := storeIDOf(store, "snapshot")
		require.NoError(t, err)
		assert.Equal(t, legacyID, seededID, raw)
	}
}

func TestDefaultStoreIsSeededWithTheCleanedEndpoint(t *testing.T) {
	for raw, cleaned := range map[string]string{
		"HTTPS://s3.example.com":      "https://s3.example.com",
		"https://S3.Example.com:443":  "https://s3.example.com",
		"https://s3.example.com:9000": "https://s3.example.com:9000",
	} {
		cfg := storage.Config{S3: &storage.S3{Endpoint: raw, Region: "region-1", Bucket: "snapshots"}}
		creator, c := newDefaultStoreCreator(t, cfg)

		require.NoError(t, creator.Ensure(t.Context()))

		store := &snapshotv1alpha1.SnapshotStore{}
		require.NoError(t, c.Get(t.Context(), client.ObjectKey{Name: "default"}, store))
		assert.Equal(t, cleaned, store.Spec.S3.Endpoint, raw)
		legacyID, err := cfg.S3.StoreID()
		require.NoError(t, err)
		seededID, err := storeIDOf(store, "snapshot")
		require.NoError(t, err)
		assert.Equal(t, legacyID, seededID, raw)
	}
}

func TestDefaultStoreWithoutASecretUsesTheWorkloadIdentity(t *testing.T) {
	creator, c := newDefaultStoreCreator(t, storage.Config{
		S3: &storage.S3{Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "snapshots"},
	})

	require.NoError(t, creator.Ensure(t.Context()))

	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, c.Get(t.Context(), types.NamespacedName{Name: "default"}, store))
	assert.Nil(t, store.Spec.S3.CredentialsSecretRef)
	assert.Nil(t, store.Spec.S3.CABundleConfigMapRef)
}

func TestDefaultStoreIsNotCreatedWhenAnyStoreExists(t *testing.T) {
	existing := &snapshotv1alpha1.SnapshotStore{ObjectMeta: metav1.ObjectMeta{Name: "gold"}}
	creator, c := newDefaultStoreCreator(t, storage.Config{PVC: &storage.PVC{ClaimName: "snapshot-pvc"}}, existing)

	require.NoError(t, creator.Ensure(t.Context()))

	assert.Equal(t, []string{"gold"}, storeNames(t, c), "a deleted default is not brought back while another store exists")
}

func TestDefaultStoreIsLeftAloneOnceItExists(t *testing.T) {
	existing := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec:       snapshotv1alpha1.SnapshotStoreSpec{ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyRetain},
	}
	creator, c := newDefaultStoreCreator(t, storage.Config{PVC: &storage.PVC{ClaimName: "snapshot-pvc"}}, existing)

	require.NoError(t, creator.Ensure(t.Context()))

	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, c.Get(t.Context(), types.NamespacedName{Name: "default"}, store))
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyRetain, store.Spec.ReclaimPolicy, "an edit is not reverted")
}

func TestNoDefaultStoreIsCreatedWithoutAStore(t *testing.T) {
	creator, c := newDefaultStoreCreator(t, storage.Config{})

	require.NoError(t, creator.Ensure(t.Context()))

	assert.Empty(t, storeNames(t, c))
}

func TestEnsureIsRepeatable(t *testing.T) {
	creator, c := newDefaultStoreCreator(t, storage.Config{PVC: &storage.PVC{ClaimName: "snapshot-pvc"}})

	require.NoError(t, creator.Ensure(t.Context()))
	require.NoError(t, creator.Ensure(t.Context()))

	assert.Equal(t, []string{"default"}, storeNames(t, c))
}

func defaultStoreCreatorWithCreateError(t *testing.T, createErr error) (*DefaultSnapshotStoreCreator, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return createErr },
	}).Build()
	cfg := storage.Config{S3: &storage.S3{Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "snapshots", Prefix: "team/../a"}}
	return &DefaultSnapshotStoreCreator{Client: c, Reader: c, Name: "default", Config: cfg}, c
}

func TestDefaultStoreThatTheAPIRefusesIsNotRetried(t *testing.T) {
	invalid := apierrors.NewInvalid(schema.GroupKind{Group: "nvidia.com", Kind: "SnapshotStore"}, "default", nil)
	creator, c := defaultStoreCreatorWithCreateError(t, invalid)

	require.NoError(t, creator.Ensure(t.Context()), "the same values are refused on every try")

	assert.Empty(t, storeNames(t, c))
}

func TestDefaultStoreCreateIsRetriedAfterAnotherError(t *testing.T) {
	creator, _ := defaultStoreCreatorWithCreateError(t, errors.New("the API server is unavailable"))

	require.ErrorContains(t, creator.Ensure(t.Context()), "create SnapshotStore")
}

func TestDefaultStoreThatDiffersFromTheStorageValuesIsReported(t *testing.T) {
	existing := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec: snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
			Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "old", Prefix: "team-a",
		}},
	}
	cfg := storage.Config{S3: &storage.S3{Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "new", Prefix: "team-a"}}
	creator, c := newDefaultStoreCreator(t, cfg, existing)
	recorder := record.NewFakeRecorder(4)
	creator.Recorder = recorder

	require.NoError(t, creator.Ensure(t.Context()))

	event := <-recorder.Events
	assert.Contains(t, event, ReasonStoreValuesDiffer)
	assert.Contains(t, event, "spec.s3.bucket")
	assert.Contains(t, event, "storage.defaultStoreName")
	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, c.Get(t.Context(), types.NamespacedName{Name: "default"}, store))
	assert.Equal(t, "old", store.Spec.S3.Bucket, "the store is not changed")
}

func TestDefaultStoreThatDiffersInAnAccessSettingIsToBeEdited(t *testing.T) {
	existing := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec: snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
			Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "b",
			CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "old"},
		}},
	}
	cfg := storage.Config{S3: &storage.S3{
		Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "b",
		CredentialsSecretRef: &storage.KeyRef{Name: "new"},
	}}
	creator, _ := newDefaultStoreCreator(t, cfg, existing)
	recorder := record.NewFakeRecorder(4)
	creator.Recorder = recorder

	require.NoError(t, creator.Ensure(t.Context()))

	event := <-recorder.Events
	assert.Contains(t, event, "spec.s3.credentialsSecretRef")
	assert.Contains(t, event, "Edit the store")
	assert.NotContains(t, event, "create a store", "a new store at the same location is refused as a duplicate")
}

func TestStoreSpecDifferenceTreatsEquivalentEndpointsAsEqual(t *testing.T) {
	configured := &snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
	}}
	stored := &snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://S3.EXAMPLE.com:443", Region: "r", Bucket: "b",
	}}

	assert.Empty(t, storeSpecDifference(configured, stored))

	stored.S3.Endpoint = "https://other.example.com"
	assert.Equal(t, "spec.s3.endpoint", storeSpecDifference(configured, stored))
}

func TestDefaultStoreThatMatchesTheStorageValuesIsNotReported(t *testing.T) {
	cfg := storage.Config{PVC: &storage.PVC{ClaimName: "snapshot-pvc"}}
	existing := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec: snapshotv1alpha1.SnapshotStoreSpec{
			ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyRetain,
			PVC:           &snapshotv1alpha1.PVCStoreSpec{ClaimName: "snapshot-pvc", SubPath: "prod"},
		},
	}
	creator, _ := newDefaultStoreCreator(t, cfg, existing)
	recorder := record.NewFakeRecorder(4)
	creator.Recorder = recorder

	require.NoError(t, creator.Ensure(t.Context()))

	assert.Empty(t, recorder.Events, "the reclaim policy and the subPath are edited on the store")
}

func TestStoreSpecDifferenceNamesTheFirstChangedField(t *testing.T) {
	pvc := func(claim string) *snapshotv1alpha1.SnapshotStoreSpec {
		return &snapshotv1alpha1.SnapshotStoreSpec{PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: claim}}
	}
	assert.Equal(t, "spec.pvc.claimName", storeSpecDifference(pvc("a"), pvc("b")))
	assert.Equal(t, "spec.pvc or spec.s3", storeSpecDifference(pvc("a"), &snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{}}))
	assert.Empty(t, storeSpecDifference(pvc("a"), pvc("a")))
}

// The API server fills in the addressing and the keys of the references, so a
// configured value that leaves them empty matches the stored one.
func TestStoreSpecDifferenceIgnoresTheDefaultsThatTheAPIServerFillsIn(t *testing.T) {
	configured := &snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
		CABundleConfigMapRef: &snapshotv1alpha1.ConfigMapKeyReference{Name: "ca"},
	}}
	stored := &snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://s3.example.com", Region: "r", Bucket: "b", Addressing: "virtual",
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds", Key: "credentials"},
		CABundleConfigMapRef: &snapshotv1alpha1.ConfigMapKeyReference{Name: "ca", Key: "ca.crt"},
	}}

	assert.Empty(t, storeSpecDifference(configured, stored))

	configured.S3.Addressing = "path"
	assert.Equal(t, "spec.s3.addressing", storeSpecDifference(configured, stored), "an explicit other mode still differs")
	configured.S3.Addressing = ""
	configured.S3.CredentialsSecretRef.Key = "keys"
	assert.Equal(t, "spec.s3.credentialsSecretRef", storeSpecDifference(configured, stored), "a key other than the default still differs")
}
