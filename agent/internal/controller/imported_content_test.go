// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// importedOriginUID is the UID of the content that took the checkpoint of the
// imported test content. It is the UID in the artifact handle.
const importedOriginUID = "origin-uid"

// importedContent builds Ready content that this cluster did not checkpoint.
// It has no source pod and no PodSnapshot that asked for it, and it records one
// artifact below the directory of the content that took the checkpoint.
func importedContent(name string) *snapshotv1alpha1.PodSnapshotContent {
	return &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: ktypes.UID(name + "-uid")},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			Storage: &snapshotv1alpha1.CheckpointStorageStatus{
				Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{
					ContainerName:  "main",
					ArtifactHandle: "artifacts/" + importedOriginUID + "/containers/main",
				}},
			},
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
			}},
		},
	}
}

// sharedSnapshotUser builds a Ready PodSnapshot that refers to a SharedSnapshot
// and is bound to the named content. It has no source pod.
func sharedSnapshotUser(contentName string) *snapshotv1alpha1.PodSnapshot {
	snapshot := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-a", Namespace: "inference", UID: ktypes.UID("user-uid")},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{
				SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "shared"},
			},
		},
		Status: snapshotv1alpha1.PodSnapshotStatus{
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
			}},
		},
	}
	if contentName != "" {
		snapshot.Status.BoundPodSnapshotContentName = &contentName
	}
	return snapshot
}

func TestCapturedContainer(t *testing.T) {
	_, checkpointed := readySnapshotObjects()
	noStatus := importedContent("no-status")
	noStatus.Status.Storage = nil
	twoArtifacts := importedContent("two-artifacts")
	twoArtifacts.Status.Storage.Artifacts = append(twoArtifacts.Status.Storage.Artifacts,
		snapshotv1alpha1.PublishedContainerArtifact{
			ContainerName: "sidecar", ArtifactHandle: "artifacts/" + importedOriginUID + "/containers/sidecar",
		})
	blankName := importedContent("blank-name")
	blankName.Status.Storage.Artifacts[0].ContainerName = " "

	for name, tc := range map[string]struct {
		content *snapshotv1alpha1.PodSnapshotContent
		want    string
		wantErr string
	}{
		"content that took the checkpoint names it in its source": {content: checkpointed, want: "main"},
		"imported content names it in its published artifact":     {content: importedContent("imported"), want: "main"},
		"imported content with no published artifact":             {content: noStatus, wantErr: "exactly one published artifact, got 0"},
		"imported content with two published artifacts":           {content: twoArtifacts, wantErr: "exactly one published artifact, got 2"},
		"imported content whose artifact names no container":      {content: blankName, wantErr: "names no container"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := capturedContainer(tc.content)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRestoreArtifactUID(t *testing.T) {
	t.Run("content that took the checkpoint uses its own UID", func(t *testing.T) {
		_, checkpointed := readySnapshotObjects()

		got, err := localcopy.ArtifactUID(checkpointed)

		require.NoError(t, err)
		assert.Equal(t, string(checkpointed.UID), got)
	})

	t.Run("imported content uses the UID in its artifact handle", func(t *testing.T) {
		content := importedContent("imported")

		got, err := localcopy.ArtifactUID(content)

		require.NoError(t, err)
		assert.Equal(t, importedOriginUID, got)
		assert.NotEqual(t, string(content.UID), got, "the UID of imported content names no artifact")
	})

	for name, handle := range map[string]string{
		"an opaque handle":                   "h",
		"a handle outside artifacts":         "other/origin-uid/containers/main",
		"a handle with no containers part":   "artifacts/origin-uid/files/main",
		"a handle of another container":      "artifacts/origin-uid/containers/sidecar",
		"a handle with a part too few":       "artifacts/origin-uid/containers",
		"a handle with a part too many":      "artifacts/origin-uid/containers/main/extra",
		"a handle with an empty UID":         "artifacts//containers/main",
		"a handle whose UID leaves the root": "artifacts/../containers/main",
		"a handle whose UID has a space":     "artifacts/origin uid/containers/main",
		"an absolute handle":                 "/artifacts/origin-uid/containers/main",
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			content := importedContent("imported")
			content.Status.Storage.Artifacts[0].ArtifactHandle = handle

			_, err := localcopy.ArtifactUID(content)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "artifact handle of imported PodSnapshotContent imported")
		})
	}

	t.Run("imported content with no published artifact is refused", func(t *testing.T) {
		content := importedContent("imported")
		content.Status.Storage = nil

		_, err := localcopy.ArtifactUID(content)

		require.ErrorContains(t, err, "exactly one published artifact")
	})
}

// The restore of imported content reads the artifact that its handle names.
// The manifest of that artifact records the UID of the content that took the
// checkpoint, so that UID is the one the restore compares with.
func TestValidateRestoreTargetOfImportedContent(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	content := importedContent("imported")
	snapshot := sharedSnapshotUser(content.Name)

	target, mappings, err := validateRestoreTarget(pod, snapshot, content)

	require.NoError(t, err)
	assert.Equal(t, &restoreTarget{
		SnapshotName: "snapshot-a", LocalContentUID: string(content.UID), ContentUID: importedOriginUID, SourceContainerName: "main",
	}, target)
	assert.Equal(t, []podcontract.ContainerMapping{{Source: "main", Destination: "main"}}, mappings)
}

func TestValidateRestoreTargetRefusesImportedContentWithNoArtifact(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	content := importedContent("imported")
	content.Status.Storage = nil

	target, _, err := validateRestoreTarget(pod, sharedSnapshotUser(content.Name), content)

	require.ErrorContains(t, err, "exactly one published artifact")
	assert.Nil(t, target)
}

func TestResolveBoundRestoreArtifactOfImportedContent(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	content := importedContent("imported")
	target, _, err := validateRestoreTarget(pod, sharedSnapshotUser(content.Name), content)
	require.NoError(t, err)
	artifacts := restoreArtifacts{storage: &storeAccess{}}

	artifact, err := artifacts.resolveBoundRestoreArtifact(t.Context(), target, content)

	require.NoError(t, err)
	require.NotNil(t, artifact.PublishedArtifact)
	assert.Equal(t, testStoreID, artifact.PublishedArtifact.StoreId)
	assert.Equal(t, "artifacts/"+importedOriginUID+"/containers/main", artifact.PublishedArtifact.ArtifactHandle)
	assert.Equal(t, importedOriginUID, artifact.ContentUID)
}

// An administrator places a node cache copy at the path of the artifact
// handle, which is below the UID of the content that took the checkpoint.
func TestResolveRestoreArtifactOfImportedContentUsesTheNodeCache(t *testing.T) {
	w, _ := nodeCacheController(t)
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	content := importedContent("imported")
	target, _, err := validateRestoreTarget(pod, sharedSnapshotUser(content.Name), content)
	require.NoError(t, err)
	path := testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, importedOriginUID, importedOriginUID, "main")

	artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", target, content)

	require.NoError(t, err)
	assert.True(t, artifact.NodeCache)
	assert.Equal(t, path, artifact.Path)
	assert.Equal(t, importedOriginUID, artifact.ContentUID)
}

func TestRestoreDestinationsOfAPodSnapshotWithNoSourcePod(t *testing.T) {
	annotations := map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"}

	t.Run("imported content names the captured container", func(t *testing.T) {
		pod := restorePod(annotations)
		content := importedContent("imported")
		w := makeTestController(t, pod, sharedSnapshotUser(content.Name), content)

		got, err := w.RestoreDestinations(context.Background(), pod)

		require.NoError(t, err)
		assert.Equal(t, []string{"main"}, got)
	})

	t.Run("shared content names the captured container", func(t *testing.T) {
		pod := restorePod(annotations)
		_, content := readySnapshotObjects()
		w := makeTestController(t, pod, sharedSnapshotUser(content.Name), content)

		got, err := w.RestoreDestinations(context.Background(), pod)

		require.NoError(t, err)
		assert.Equal(t, content.Spec.Source.PodRef.Containers, got)
	})

	t.Run("a PodSnapshot that is not bound yet is an error", func(t *testing.T) {
		pod := restorePod(annotations)
		w := makeTestController(t, pod, sharedSnapshotUser(""))

		_, err := w.RestoreDestinations(context.Background(), pod)

		require.ErrorContains(t, err, "is not bound to a PodSnapshotContent yet")
	})

	t.Run("a bound content that is gone is an error", func(t *testing.T) {
		pod := restorePod(annotations)
		w := makeTestController(t, pod, sharedSnapshotUser("missing"))

		_, err := w.RestoreDestinations(context.Background(), pod)

		require.ErrorContains(t, err, "get PodSnapshotContent missing")
	})
}

// Imported content has no source pod, so no agent checkpoints for it. Every
// content event reaches every agent, and none of them may read the source.
func TestImportedContentIsNotACaptureWorkOrder(t *testing.T) {
	content := importedContent("imported")
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content)
	stored := mustUnstructured(t, content)

	keys, err := podRefIndexFunc(stored)
	require.NoError(t, err)
	assert.Nil(t, keys, "imported content is not indexed by a source pod")

	cached, err := w.cachedContent(content.Name)
	require.NoError(t, err)
	assert.Nil(t, cached, "imported content is not a work order")

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	assert.False(t, fc.called, "imported content is not checkpointed")

	// The update is the one where the content becomes Ready. For a work order,
	// that change wakes the other captures of its source pod.
	pending := importedContent("imported")
	pending.Status.Conditions = nil
	assert.NotPanics(t, func() { w.enqueueContent(stored) })
	assert.NotPanics(t, func() { w.enqueueContentUpdate(mustUnstructured(t, pending), stored) })
	assert.NotPanics(t, func() { w.forgetContent(cache.DeletedFinalStateUnknown{Key: content.Name, Obj: stored}) })
	assert.Equal(t, 1, w.captureQueue.Len(), "the events queue only the name of the content")
}

// A pod group member took a checkpoint. Imported content did not, so a group
// record that names it is refused before its source is read.
func TestReadGroupMemberContentRefusesImportedContent(t *testing.T) {
	content := importedContent("imported")
	reader := groupRestoreReader{client: crfake.NewClientBuilder().WithScheme(contentScheme(t)).WithObjects(content).Build()}
	groupContent := &snapshotv1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "group"},
		Status: snapshotv1alpha1.PodGroupSnapshotContentStatus{
			Members: []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "member-0", Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			}},
		},
	}

	got, err := reader.readGroupMemberContent(t.Context(), groupContent, "member-0")

	require.ErrorContains(t, err, "has no source pod")
	assert.Nil(t, got)
}
