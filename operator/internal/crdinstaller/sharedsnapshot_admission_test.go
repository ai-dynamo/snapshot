//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const sharedStoreID = "store-v1-" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func listedNamespaces(names ...string) snapshotv1.AllowedNamespaces {
	return snapshotv1.AllowedNamespaces{From: snapshotv1.NamespacesFromList, Names: names}
}

// sharedFromPodSnapshot shares a PodSnapshot of the cluster.
func sharedFromPodSnapshot(name string) *snapshotv1.SharedSnapshot {
	return &snapshotv1.SharedSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: snapshotv1.SharedSnapshotSpec{
			AllowedNamespaces: listedNamespaces("serving-a"),
			Source: snapshotv1.SharedSnapshotSource{
				PodSnapshotRef: &snapshotv1.SharedPodSnapshotReference{Namespace: "training", Name: "llama"},
			},
		},
	}
}

// sharedFromStorage imports a snapshot by its artifact handle.
func sharedFromStorage(name string) *snapshotv1.SharedSnapshot {
	return &snapshotv1.SharedSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: snapshotv1.SharedSnapshotSpec{
			AllowedNamespaces: listedNamespaces("serving-a"),
			Source: snapshotv1.SharedSnapshotSource{
				Storage: &snapshotv1.SharedSnapshotStorageSource{
					SnapshotStoreName: "shared-store",
					Artifacts: []snapshotv1.PublishedContainerArtifact{{
						ContainerName: "main", ArtifactHandle: "artifacts/uid/containers/main",
					}},
				},
			},
			Containers: []snapshotv1.ContainerSnapshotConfig{{Name: "main"}},
		},
	}
}

func TestSharedSnapshotCreateAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name    string
		build   func(string) *snapshotv1.SharedSnapshot
		change  func(*snapshotv1.SharedSnapshotSpec)
		refusal string
	}{
		{"share", sharedFromPodSnapshot, nil, ""},
		{"import", sharedFromStorage, nil, ""},
		{"import-default-store", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.Storage.SnapshotStoreName = ""
		}, ""},
		{"import-without-containers", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers = nil
		}, ""},
		{"import-with-post-restore", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers[0].Lifecycle = &snapshotv1.SnapshotLifecycle{PostRestore: &snapshotv1.PostRestoreAction{
				PostRestoreHandler: snapshotv1.PostRestoreHandler{File: &snapshotv1.ControlFileAction{Path: "/tmp/restored"}},
			}}
		}, ""},
		{"all-namespaces", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces = snapshotv1.AllowedNamespaces{From: snapshotv1.NamespacesFromAll}
		}, ""},
		{"empty-list", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces = listedNamespaces()
		}, ""},
		{"no-allowed-namespaces", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces = snapshotv1.AllowedNamespaces{}
		}, "allowedNamespaces.from"},
		{"names-with-all", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces = snapshotv1.AllowedNamespaces{From: snapshotv1.NamespacesFromAll, Names: []string{"serving-a"}}
		}, "names is allowed only with from: List"},
		{"both-sources", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.PodSnapshotRef = &snapshotv1.SharedPodSnapshotReference{Namespace: "training", Name: "llama"}
		}, "exactly one of podSnapshotRef and storage is required"},
		{"no-source", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.PodSnapshotRef = nil
		}, "exactly one of podSnapshotRef and storage is required"},
		{"pod-snapshot-namespace-is-not-a-label", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.PodSnapshotRef.Namespace = "team.training"
		}, "spec.source.podSnapshotRef.namespace"},
		{"pod-snapshot-name-is-not-an-object-name", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.PodSnapshotRef.Name = "Llama snapshot"
		}, "spec.source.podSnapshotRef.name"},
		{"containers-with-pod-snapshot", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers = []snapshotv1.ContainerSnapshotConfig{{Name: "main"}}
		}, "containers is allowed only with source.storage"},
		{"containers-name-another-container", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers[0].Name = "sidecar"
		}, "containers must name containers in source.storage.artifacts"},
		// A SharedSnapshot does not checkpoint a pod, so the probe has no use.
		{"containers-with-checkpoint-readiness-probe", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers[0].CheckpointReadinessProbe = &snapshotv1.CheckpointReadinessProbe{
				CheckpointReadinessProbeHandler: snapshotv1.CheckpointReadinessProbeHandler{
					File: &snapshotv1.ControlFileAction{Path: "/tmp/ready"},
				},
			}
		}, "checkpointReadinessProbe is not allowed in containers"},
		{"two-artifacts", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.Storage.Artifacts = append(s.Source.Storage.Artifacts, snapshotv1.PublishedContainerArtifact{
				ContainerName: "sidecar", ArtifactHandle: "artifacts/uid/containers/sidecar",
			})
		}, "artifacts"},
		{"no-artifacts", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.Storage.Artifacts = nil
			s.Containers = nil
		}, "artifacts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := tc.build(tc.name)
			if tc.change != nil {
				tc.change(&shared.Spec)
			}
			requireAdmission(t, cl.Create(t.Context(), shared), tc.refusal)
		})
	}
}

func TestSharedSnapshotStatusAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)
	shared := sharedFromStorage("status")
	require.NoError(t, cl.Create(t.Context(), shared))

	// An empty name would make the write-once rule keep the object without a
	// content for good.
	empty := client.RawPatch(types.MergePatchType, []byte(`{"status":{"contentName":""}}`))
	requireAdmission(t, cl.Status().Patch(t.Context(), shared, empty), "status.contentName")

	shared.Status.ContentName = "podsnapshotcontent-a"
	shared.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		Reason: "Resolved", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, cl.Status().Update(t.Context(), shared))

	shared.Status.ContentName = "podsnapshotcontent-b"
	requireAdmission(t, cl.Status().Update(t.Context(), shared), "status.contentName is write-once")
	shared.Status.ContentName = ""
	requireAdmission(t, cl.Status().Update(t.Context(), shared), "status.contentName is write-once")
}

func TestSharedSnapshotUpdateAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name    string
		build   func(string) *snapshotv1.SharedSnapshot
		change  func(*snapshotv1.SharedSnapshotSpec)
		refusal string
	}{
		{"add-namespace", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces.Names = append(s.AllowedNamespaces.Names, "serving-b")
		}, ""},
		{"open-to-all", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.AllowedNamespaces = snapshotv1.AllowedNamespaces{From: snapshotv1.NamespacesFromAll}
		}, ""},
		{"change-pod-snapshot", sharedFromPodSnapshot, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.PodSnapshotRef.Name = "other"
		}, "source is immutable"},
		{"change-handle", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.Storage.Artifacts[0].ArtifactHandle = "artifacts/other/containers/main"
		}, "source is immutable"},
		{"change-store", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Source.Storage.SnapshotStoreName = "other-store"
		}, "source is immutable"},
		{"change-container-settings", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers[0] = config(fileProbe("/tmp/ready"), nil)
		}, "containers is immutable"},
		{"remove-containers", sharedFromStorage, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers = nil
		}, "containers is immutable"},
		{"add-containers", func(name string) *snapshotv1.SharedSnapshot {
			shared := sharedFromStorage(name)
			shared.Spec.Containers = nil
			return shared
		}, func(s *snapshotv1.SharedSnapshotSpec) {
			s.Containers = []snapshotv1.ContainerSnapshotConfig{{Name: "main"}}
		}, "containers is immutable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := tc.build(tc.name)
			require.NoError(t, cl.Create(t.Context(), shared))
			tc.change(&shared.Spec)
			requireAdmission(t, cl.Update(t.Context(), shared), tc.refusal)
		})
	}
}

func TestPodSnapshotSourceAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)
	podRef := &snapshotv1.PodReference{Name: "source", Containers: []string{"main"}}
	sharedRef := &snapshotv1.SharedSnapshotReference{Name: "llama-stable"}

	for _, tc := range []struct {
		name    string
		spec    snapshotv1.PodSnapshotSpec
		refusal string
	}{
		{"pod", snapshotv1.PodSnapshotSpec{Source: snapshotv1.PodSnapshotSource{PodRef: podRef}}, ""},
		{"pod-with-settings", snapshotv1.PodSnapshotSpec{
			Source:            snapshotv1.PodSnapshotSource{PodRef: podRef},
			Containers:        []snapshotv1.ContainerSnapshotConfig{{Name: "main"}},
			SnapshotStoreName: "team-a",
		}, ""},
		{"shared", snapshotv1.PodSnapshotSpec{Source: snapshotv1.PodSnapshotSource{SharedSnapshotRef: sharedRef}}, ""},
		{"shared-name-is-not-an-object-name", snapshotv1.PodSnapshotSpec{Source: snapshotv1.PodSnapshotSource{
			SharedSnapshotRef: &snapshotv1.SharedSnapshotReference{Name: "Llama stable"},
		}}, "spec.source.sharedSnapshotRef.name"},
		{"both", snapshotv1.PodSnapshotSpec{
			Source: snapshotv1.PodSnapshotSource{PodRef: podRef, SharedSnapshotRef: sharedRef},
		}, "exactly one of podRef and sharedSnapshotRef is required"},
		{"neither", snapshotv1.PodSnapshotSpec{}, "exactly one of podRef and sharedSnapshotRef is required"},
		{"shared-with-containers", snapshotv1.PodSnapshotSpec{
			Source:     snapshotv1.PodSnapshotSource{SharedSnapshotRef: sharedRef},
			Containers: []snapshotv1.ContainerSnapshotConfig{{Name: "main"}},
		}, "are not allowed with source.sharedSnapshotRef"},
		{"shared-with-store", snapshotv1.PodSnapshotSpec{
			Source:            snapshotv1.PodSnapshotSource{SharedSnapshotRef: sharedRef},
			SnapshotStoreName: "team-a",
		}, "are not allowed with source.sharedSnapshotRef"},
		{"shared-with-retry-limit", snapshotv1.PodSnapshotSpec{
			Source:               snapshotv1.PodSnapshotSource{SharedSnapshotRef: sharedRef},
			CheckpointRetryLimit: ptr.To[int32](1),
		}, "are not allowed with source.sharedSnapshotRef"},
		{"shared-with-pod-group", snapshotv1.PodSnapshotSpec{
			Source:   snapshotv1.PodSnapshotSource{SharedSnapshotRef: sharedRef},
			PodGroup: groupMembership(),
		}, "are not allowed with source.sharedSnapshotRef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := &snapshotv1.PodSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: podGroupNamespace},
				Spec:       tc.spec,
			}
			requireAdmission(t, cl.Create(t.Context(), snap), tc.refusal)
		})
	}
}

// importedContent is the content that the operator creates for an import. It
// has no source pod and no PodSnapshot that took the checkpoint.
func importedContent(name string) *snapshotv1.PodSnapshotContent {
	return &snapshotv1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: snapshotv1.PodSnapshotContentSpec{
			Storage: &snapshotv1.CheckpointStorageBinding{
				StoreID: sharedStoreID, SnapshotStoreName: "shared-store", ReclaimPolicy: snapshotv1.ReclaimPolicyRetain,
			},
			Containers: []snapshotv1.ContainerSnapshotConfig{{Name: "main"}},
		},
	}
}

func TestImportedContentAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name    string
		change  func(*snapshotv1.PodSnapshotContentSpec)
		refusal string
	}{
		{"import", nil, ""},
		{"without-storage", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.Storage = nil
		}, "content with no source requires storage"},
		{"without-store-name", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.Storage.SnapshotStoreName = ""
		}, "content with no source requires storage"},
		{"reclaim-delete", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.Storage.ReclaimPolicy = snapshotv1.ReclaimPolicyDelete
		}, "content with no source requires storage"},
		{"without-reclaim-policy", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.Storage.ReclaimPolicy = ""
		}, "reclaimPolicy"},
		{"snapshot-ref-without-source", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.PodSnapshotRef = &snapshotv1.PodSnapshotReference{Namespace: "workload", Name: "snapshot"}
		}, "snapshotRef and source are set together"},
		{"source-without-snapshot-ref", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.Source = &snapshotv1.PodSnapshotContentSource{
				NodeName: "node-a", PodRef: snapshotv1.PodReference{Name: "source", Containers: []string{"main"}},
			}
		}, "snapshotRef and source are set together"},
		{"retry-limit", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.CheckpointRetryLimit = ptr.To[int32](1)
		}, "podGroup and checkpointRetryLimit require a source"},
		{"pod-group", func(s *snapshotv1.PodSnapshotContentSpec) {
			s.PodGroup = groupMembership()
		}, "podGroup and checkpointRetryLimit require a source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := importedContent(tc.name)
			if tc.change != nil {
				tc.change(&content.Spec)
			}
			requireAdmission(t, cl.Create(t.Context(), content), tc.refusal)
			if tc.refusal != "" {
				return
			}
			// The absent fields stay absent when the object is read back.
			stored := &snapshotv1.PodSnapshotContent{}
			require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(content), stored))
			require.True(t, stored.IsImported())
			require.Nil(t, stored.Spec.PodSnapshotRef)
		})
	}
}

func TestImportedContentPublicationAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	for _, tc := range []struct {
		name      string
		container string
		refusal   string
	}{
		{"published-container", "main", ""},
		{"another-container", "sidecar", "containers of imported content must name containers in status.storage.artifacts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := importedContent(tc.name)
			require.NoError(t, cl.Create(t.Context(), content))
			content.Status.Storage = &snapshotv1.CheckpointStorageStatus{Artifacts: []snapshotv1.PublishedContainerArtifact{{
				ContainerName: tc.container, ArtifactHandle: "artifacts/uid/containers/" + tc.container,
			}}}
			requireAdmission(t, cl.Status().Update(t.Context(), content), tc.refusal)
		})
	}
}

func TestContentUserListsAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)
	bound := func(n int) []snapshotv1.BoundPodSnapshot {
		entries := make([]snapshotv1.BoundPodSnapshot, n)
		for i := range entries {
			entries[i] = snapshotv1.BoundPodSnapshot{
				Namespace: "serving", Name: fmt.Sprintf("snap-%d", i), UID: types.UID(fmt.Sprintf("uid-%d", i)),
			}
		}
		return entries
	}
	shared := func(n int) []snapshotv1.BoundSharedSnapshot {
		entries := make([]snapshotv1.BoundSharedSnapshot, n)
		for i := range entries {
			entries[i] = snapshotv1.BoundSharedSnapshot{Name: fmt.Sprintf("shared-%d", i), UID: types.UID(fmt.Sprintf("uid-%d", i))}
		}
		return entries
	}

	for _, tc := range []struct {
		name    string
		change  func(*snapshotv1.PodSnapshotContentStatus)
		refusal string
	}{
		{"both-lists-at-limit", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots, s.SharedSnapshots = bound(64), shared(64)
		}, ""},
		{"too-many-pod-snapshots", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = bound(65)
		}, "boundPodSnapshots"},
		{"too-many-shared-snapshots", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.SharedSnapshots = shared(65)
		}, "sharedSnapshots"},
		{"same-pod-snapshot-twice", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = append(bound(1), bound(1)...)
		}, "Duplicate value"},
		{"pod-snapshot-without-uid", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.BoundPodSnapshots = []snapshotv1.BoundPodSnapshot{{Namespace: "serving", Name: "snap"}}
		}, "uid is required"},
		{"shared-snapshot-without-uid", func(s *snapshotv1.PodSnapshotContentStatus) {
			s.SharedSnapshots = []snapshotv1.BoundSharedSnapshot{{Name: "shared"}}
		}, "uid is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := newStorageContent(strings.ToLower(tc.name), false, "")
			require.NoError(t, cl.Create(t.Context(), content))
			tc.change(&content.Status)
			requireAdmission(t, cl.Status().Update(t.Context(), content), tc.refusal)
		})
	}
}

func groupMembership() *snapshotv1.PodGroupSnapshotMembership {
	return &snapshotv1.PodGroupSnapshotMembership{
		ObjectIdentity: snapshotv1.ObjectIdentity{Name: "group-content", UID: "group-uid"},
		MemberID:       "head",
	}
}
