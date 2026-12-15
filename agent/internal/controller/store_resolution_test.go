// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func storeUnavailable(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
	return nil, &snapshotstore.UnavailableError{Message: `SnapshotStore "gold" does not exist`}
}

func TestBoundRestoreFailsWhenItsStoreIsUnavailable(t *testing.T) {
	content := boundWorkOrder("content", "node-a", "x")
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}},
	}
	artifacts := restoreArtifacts{storage: &storeAccess{resolveStorage: testStoreResolver(storeUnavailable, nil)}}

	_, err := artifacts.resolveBoundRestoreArtifact(t.Context(), &restoreTarget{SourceContainerName: "main"}, content)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
}

func TestBoundRestoreResolvesTheStoreOfTheBinding(t *testing.T) {
	content := boundWorkOrder("content", "node-a", "x")
	content.Spec.Storage.SnapshotStoreName = "gold"
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}},
	}
	var resolved *snapshotv1alpha1.CheckpointStorageBinding
	artifacts := restoreArtifacts{storage: &storeAccess{resolveStorage: testStoreResolver(func(binding *snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
		resolved = binding
		return &snapshotv1alpha1.SnapshotStore{}, nil
	}, nil)}}

	_, err := artifacts.resolveBoundRestoreArtifact(t.Context(), &restoreTarget{SourceContainerName: "main"}, content)

	require.NoError(t, err)
	require.NotNil(t, resolved)
	assert.Equal(t, "gold", resolved.SnapshotStoreName)
	assert.Equal(t, testStoreID, resolved.StoreID)
}

func TestBoundCheckpointStopsBeforeTheDumpWhenItsStoreIsUnavailable(t *testing.T) {
	dumped := false
	w := &NodeController{
		config:  &types.AgentConfig{},
		storage: storeAccess{resolveStorage: testStoreResolver(storeUnavailable, nil)},
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			dumped = true
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), boundWorkOrder("content", "node-a", "x"), &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.False(t, dumped)
}

func TestUnboundCheckpointResolvesNoStore(t *testing.T) {
	w := &NodeController{
		config:  &types.AgentConfig{},
		storage: storeAccess{resolveStorage: testStoreResolver(storeUnavailable, nil)},
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	require.NoError(t, err)
}

func TestClassifyCaptureFailureNamesAnUnavailableStore(t *testing.T) {
	err := fmt.Errorf("checkpoint: %w", &snapshotstore.UnavailableError{Message: "no SnapshotStore has store ID x"})

	got := classifyCaptureFailure(err)

	assert.Equal(t, snapshotstore.ReasonStoreUnavailable, got.reason)
	assert.True(t, got.retryable, "the store can appear without a new request")
}

func restorePodInProgress() *corev1.Pod {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
	})
	return pod
}

func TestStoreUnavailableDoesNotEndRestoreInProgress(t *testing.T) {
	pod := restorePodInProgress()
	w := makeTestController(t, pod)

	requeue := w.handleRestorePreflightError(context.Background(), pod,
		&snapshotstore.UnavailableError{Message: "the SnapshotStore objects are not read from the cluster"})

	assert.True(t, requeue)
	assert.False(t, hasPodStatusApply(w))
	assert.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(pod).Reason)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), snapshotstore.ReasonStoreUnavailable))
}

func TestStoreUnavailableIsReportedOncePerMessageForRestoreInProgress(t *testing.T) {
	pod := restorePodInProgress()
	w := makeTestController(t, pod)
	clientset := w.clientset.(*fake.Clientset)
	gone := &snapshotstore.UnavailableError{Message: `SnapshotStore "gold" does not exist`}

	w.handleRestorePreflightError(context.Background(), pod, gone)
	w.handleRestorePreflightError(context.Background(), pod, gone)
	assert.Len(t, eventsForReason(clientset, snapshotstore.ReasonStoreUnavailable), 1)

	w.handleRestorePreflightError(context.Background(), pod,
		&snapshotstore.UnavailableError{Message: `SnapshotStore "gold" has no store ID`})
	assert.Len(t, eventsForReason(clientset, snapshotstore.ReasonStoreUnavailable), 2)
}

func TestStoreUnavailableFailsRestoreInProgressAfterTheWait(t *testing.T) {
	pod := restorePodInProgress()
	w := makeTestController(t, pod)
	now := time.Now()
	w.nowFn = func() time.Time { return now }
	gone := &snapshotstore.UnavailableError{Message: `SnapshotStore "gold" does not exist`}

	require.True(t, w.handleRestorePreflightError(context.Background(), pod, gone))
	now = now.Add(restoreStoreWaitTimeout - time.Second)
	require.True(t, w.handleRestorePreflightError(context.Background(), pod, gone))
	require.False(t, hasPodStatusApply(w))

	now = now.Add(time.Second)
	requeue := w.handleRestorePreflightError(context.Background(), pod, gone)

	assert.False(t, requeue)
	condition := restoredPodCondition(pod)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonStoreUnavailable, condition.Reason)
	assert.Contains(t, condition.Message, `SnapshotStore "gold" does not exist for 5m0s`)
	assert.True(t, isRestoreTerminal(pod))
}

func TestTheWaitForTheStoreEndsWhenTheStoreResolvesAndTheArtifactIsPending(t *testing.T) {
	pod := restorePodInProgress()
	w := makeTestController(t, pod)
	now := time.Now()
	w.nowFn = func() time.Time { return now }
	gone := &snapshotstore.UnavailableError{Message: `SnapshotStore "gold" does not exist`}
	require.True(t, w.handleRestorePreflightError(context.Background(), pod, gone))

	// The store is back, and the restore waits for its artifact.
	now = now.Add(restoreStoreWaitTimeout - time.Second)
	require.True(t, w.handleRestorePreflightError(context.Background(), pod,
		newRestorePendingError(artifactPendingReason, "Waiting for a published artifact")))
	// A new outage, later than the first timeout after the first failure, starts a new wait.
	now = now.Add(2 * time.Second)

	assert.True(t, w.handleRestorePreflightError(context.Background(), pod, gone))
	assert.False(t, isRestoreTerminal(pod), "the restore is not failed by the old wait")
}

func TestTheWaitForTheStoreStartsAgainAfterTheStoreIsUsable(t *testing.T) {
	pod := restorePodInProgress()
	w := makeTestController(t, pod)
	now := time.Now()
	w.nowFn = func() time.Time { return now }

	first, _ := w.restoreWithoutStore(pod, "gone")
	w.restoresWithoutStore.Delete(string(pod.UID))
	now = now.Add(time.Hour)
	second, reported := w.restoreWithoutStore(pod, "gone")

	assert.Equal(t, time.Hour, second.Sub(first))
	assert.False(t, reported)
}

func TestStoreUnavailableFailsARestoreThatHasNotStarted(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	requeue := w.handleRestorePreflightError(context.Background(), pod,
		&snapshotstore.UnavailableError{Message: "the SnapshotStore objects are not read from the cluster"})

	assert.False(t, requeue)
	condition := restoredPodCondition(pod)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonStoreUnavailable, condition.Reason)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"StoreUnavailable"`)
	assert.True(t, isRestoreTerminal(pod))
}

func pvcStoreOn(claim, subPath string) func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
	return func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
		return &snapshotv1alpha1.SnapshotStore{Spec: snapshotv1alpha1.SnapshotStoreSpec{
			PVC: &snapshotv1alpha1.PVCStoreSpec{ClaimName: claim, SubPath: subPath},
		}}, nil
	}
}

func mountedClaims(mounted ...string) snapshotstore.Claims {
	return snapshotstore.Claims{
		BasePath: "/checkpoints", ListedDirectory: types.ListedClaimsDirectory, DefaultClaim: "snapshot-pvc",
		Listed: []string{"team-a"},
		MountPoints: func() (map[string]bool, error) {
			points := map[string]bool{}
			for _, mount := range mounted {
				points[mount] = true
			}
			return points, nil
		},
	}
}

func TestBoundCheckpointSendsTheDirectoryOfItsPVCStore(t *testing.T) {
	var got CheckpointParams
	w := &NodeController{
		config:  &types.AgentConfig{},
		storage: storeAccess{resolveStorage: testStoreResolver(pvcStoreOn("team-a", "prod"), nil, mountedClaims("/checkpoints", "/checkpoints/.claims/team-a"))},
		checkpointFn: func(_ context.Context, p CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			got = p
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), boundWorkOrder("content", "node-a", "x"), &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	require.NoError(t, err)
	assert.Equal(t, testStoreID, got.StoreID)
	assert.Equal(t, "/checkpoints/.claims/team-a/prod", got.Storage.GetFilesystem().GetDirectory())
}

func TestBoundCheckpointStopsBeforeTheDumpWhenItsClaimIsNotMounted(t *testing.T) {
	dumped := false
	w := &NodeController{
		config:  &types.AgentConfig{},
		storage: storeAccess{resolveStorage: testStoreResolver(pvcStoreOn("team-a", ""), nil, mountedClaims("/checkpoints"))},
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			dumped = true
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), boundWorkOrder("content", "node-a", "x"), &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.False(t, dumped)
}

func TestBoundRestoreSendsTheDirectoryOfItsPVCStore(t *testing.T) {
	content := boundWorkOrder("content", "node-a", "x")
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}},
	}
	artifacts := restoreArtifacts{storage: &storeAccess{resolveStorage: testStoreResolver(pvcStoreOn("snapshot-pvc", ""), nil, mountedClaims("/checkpoints"))}}

	artifact, err := artifacts.resolveBoundRestoreArtifact(t.Context(), &restoreTarget{SourceContainerName: "main"}, content)

	require.NoError(t, err)
	assert.Equal(t, "/checkpoints", artifact.PublishedArtifact.GetStorage().GetFilesystem().GetDirectory())
}

func s3StoreWith(spec snapshotv1alpha1.S3StoreSpec) func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
	return func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
		return &snapshotv1alpha1.SnapshotStore{Spec: snapshotv1alpha1.SnapshotStoreSpec{S3: &spec}}, nil
	}
}

func TestBoundContentOnAnS3StoreSendsItsLocationAndWhatItsSecretHolds(t *testing.T) {
	w := storeAccess{resolveStorage: testStoreResolver(s3StoreWith(snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://s3.example.com", Region: "us-east-1", Bucket: "team-a", Prefix: "snap",
		Addressing: "path", AllowHTTP: true,
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds", Key: "credentials"},
	}),
		func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{Credentials: []byte("[default]"), CABundle: []byte("PEM")}, nil
		}),
	}

	storage, err := w.resolveStorage(t.Context(), &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID})

	require.NoError(t, err)
	s3 := storage.GetS3()
	require.NotNil(t, s3)
	assert.Equal(t, "https://s3.example.com", s3.GetEndpoint())
	assert.Equal(t, "us-east-1", s3.GetRegion())
	assert.Equal(t, "team-a", s3.GetBucket())
	assert.Equal(t, "snap", s3.GetPrefix())
	assert.Equal(t, "path", s3.GetAddressing())
	assert.True(t, s3.GetAllowHttp())
	assert.Equal(t, []byte("[default]"), s3.GetCredentials())
	assert.Equal(t, []byte("PEM"), s3.GetCaBundle())
	assert.Equal(t, snapshotstore.S3Access{Credentials: []byte("[default]"), CABundle: []byte("PEM")}.SettingsDigest(),
		s3.GetSettingsDigest())
}

func TestBoundContentOnAnS3StoreWithNoSecretSendsEmptyCredentials(t *testing.T) {
	w := storeAccess{resolveStorage: testStoreResolver(s3StoreWith(snapshotv1alpha1.S3StoreSpec{Endpoint: "e", Region: "r", Bucket: "b"}),
		func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{}, nil
		}),
	}

	storage, err := w.resolveStorage(t.Context(), &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID})

	require.NoError(t, err)
	assert.Empty(t, storage.GetS3().GetCredentials(), "empty credentials select workload identity")
}

func TestBoundContentOnAnS3StoreFailsWhenItsSecretCannotBeRead(t *testing.T) {
	w := storeAccess{resolveStorage: testStoreResolver(s3StoreWith(snapshotv1alpha1.S3StoreSpec{
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
	}),
		func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{}, &snapshotstore.UnavailableError{Message: `the agent may not read Secret "creds"`}
		}),
	}

	_, err := w.resolveStorage(t.Context(), &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID})

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
}

func TestTheSecretOfAnS3StoreIsReadWithTheOperationContext(t *testing.T) {
	w := storeAccess{resolveStorage: testStoreResolver(s3StoreWith(snapshotv1alpha1.S3StoreSpec{
		CredentialsSecretRef: &snapshotv1alpha1.SecretKeyReference{Name: "creds"},
	}),
		func(ctx context.Context, _ *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{}, ctx.Err()
		}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := w.resolveStorage(ctx, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID})

	require.ErrorIs(t, err, context.Canceled)
}

// The legacy controller fixtures supply stores as functions. Keep that test
// setup at the consumer boundary while exercising the shared backend resolver.
func testStoreResolver(resolve func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error), read func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error), claims ...snapshotstore.Claims) func(context.Context, *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error) {
	return func(ctx context.Context, binding *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error) {
		if resolve == nil {
			return nil, nil
		}
		store, err := resolve(binding)
		if err != nil {
			return nil, err
		}
		if store.Spec.S3 == nil && store.Spec.PVC == nil {
			return nil, nil
		}
		store = store.DeepCopy()
		store.Name = binding.SnapshotStoreName
		store.Status.StoreID = binding.StoreID
		resolver := snapshotstore.Resolver{Source: backendTestSource{store}, S3: backendTestS3Reader{read}}
		if len(claims) > 0 {
			resolver.Claims = claims[0]
		}
		return resolver.ResolveStorage(ctx, binding)
	}
}

type backendTestSource struct {
	store *snapshotv1alpha1.SnapshotStore
}

func (s backendTestSource) Synced() bool { return true }
func (s backendTestSource) Get(name string) (*snapshotv1alpha1.SnapshotStore, bool) {
	return s.store, s.store.Name == name
}
func (s backendTestSource) List() []*snapshotv1alpha1.SnapshotStore {
	return []*snapshotv1alpha1.SnapshotStore{s.store}
}

type backendTestS3Reader struct {
	read func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error)
}

func (r backendTestS3Reader) Read(ctx context.Context, spec *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
	if r.read == nil {
		return snapshotstore.S3Access{}, nil
	}
	return r.read(ctx, spec)
}
