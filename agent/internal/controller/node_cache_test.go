// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const nodeCacheTestContainer = "main"

func nodeCacheTarget() *restoreTarget {
	return &restoreTarget{SnapshotName: "snap", LocalContentUID: "content-uid", ContentUID: "content-uid", SourceContainerName: nodeCacheTestContainer}
}

// nodeCacheController returns a controller with the node cache on, and content
// whose checkpoint is published in the snapshot store.
func nodeCacheController(t *testing.T) (*NodeController, *snapshotv1alpha1.PodSnapshotContent) {
	t.Helper()
	content := boundWorkOrder("content", "node-a", "x")
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: nodeCacheTestContainer, ArtifactHandle: "h"}},
	}
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.artifacts.nodeCacheBasePath = t.TempDir()
	return w, content
}

func TestResolveRestoreArtifactPrefersNodeCacheCopy(t *testing.T) {
	w, content := nodeCacheController(t)
	path := testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "content-uid", "content-uid", "main")

	artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	require.NoError(t, err)
	assert.True(t, artifact.NodeCache)
	assert.Equal(t, path, artifact.Path)
	assert.Equal(t, w.artifacts.nodeCacheBasePath, artifact.BasePath)
	assert.Equal(t, "direct", artifact.RestoreMode)
	assert.Nil(t, artifact.PublishedArtifact, "a node cache copy is read by path, not through the store")
	assert.Equal(t, "snap", artifact.SnapshotName)
	assert.Equal(t, "content-uid", artifact.ContentUID)
	assert.Equal(t, "Restoring from the node cache", restoreSourceMessage(artifact))
}

func TestPreflightReusesTheNodeCacheManifest(t *testing.T) {
	w, content := nodeCacheController(t)
	path := testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "content-uid", "content-uid", "main")
	artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	require.NoError(t, err)
	require.NotNil(t, artifact.Manifest)
	require.NoError(t, os.Remove(filepath.Join(path, "manifest.yaml")))

	manifest, location, err := w.compatibility.preflightManifest(context.Background(), artifact)

	require.NoError(t, err)
	assert.Same(t, artifact.Manifest, manifest)
	assert.Equal(t, path, location)
}

// A node cache problem never fails a restore: every miss falls back to the
// snapshot store, and the event says why the local copy was not used.
func TestResolveRestoreArtifactFallsBackToTheStore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arrange func(t *testing.T, basePath string)
		miss    string
	}{
		{
			name:    "no copy",
			arrange: func(*testing.T, string) {},
			miss:    "this node holds no copy",
		},
		{
			name: "copy without a manifest",
			arrange: func(t *testing.T, basePath string) {
				testutil.WriteNodeCacheCopy(t, basePath, "content-uid", "", "main")
			},
			miss: "the copy on this node has no readable manifest",
		},
		{
			name: "manifest behind a symlink",
			arrange: func(t *testing.T, basePath string) {
				path := testutil.WriteNodeCacheCopy(t, basePath, "content-uid", "", "main")
				elsewhere := testutil.WriteNodeCacheCopy(t, t.TempDir(), "content-uid", "content-uid", "main")
				require.NoError(t, os.Symlink(filepath.Join(elsewhere, "manifest.yaml"), filepath.Join(path, "manifest.yaml")))
			},
			miss: "the copy on this node has no readable manifest",
		},
		{
			name: "copy of another checkpoint",
			arrange: func(t *testing.T, basePath string) {
				testutil.WriteNodeCacheCopy(t, basePath, "content-uid", "other-uid", "main")
			},
			miss: "the copy on this node belongs to another checkpoint",
		},
		{
			name: "copy behind a symlink",
			arrange: func(t *testing.T, basePath string) {
				elsewhere := testutil.WriteNodeCacheCopy(t, t.TempDir(), "content-uid", "content-uid", "main")
				path, err := nsmount.ResolveArtifactPath(basePath, "content-uid", nodeCacheTestContainer)
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.Symlink(elsewhere, path))
			},
			miss: "the copy on this node could not be read",
		},
		{
			name: "file where the copy belongs",
			arrange: func(t *testing.T, basePath string) {
				path, err := nsmount.ResolveArtifactPath(basePath, "content-uid", nodeCacheTestContainer)
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.WriteFile(path, nil, 0o600))
			},
			miss: "the copy on this node could not be read",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, content := nodeCacheController(t)
			w.config.PageBroker.RestoreMode = "staged"
			tc.arrange(t, w.artifacts.nodeCacheBasePath)

			artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
			require.NoError(t, err)
			assert.False(t, artifact.NodeCache)
			assert.Equal(t, w.config.Storage.BasePath, artifact.BasePath)
			assert.Equal(t, "staged", artifact.RestoreMode)
			require.NotNil(t, artifact.PublishedArtifact, "the snapshot store must serve the restore")
			assert.Equal(t, tc.miss, artifact.NodeCacheMiss)
			assert.Equal(t, "Restoring from the snapshot store: "+tc.miss, restoreSourceMessage(artifact))
		})
	}
}

func TestNodeCacheCopyRestoresWithoutTheStoreLink(t *testing.T) {
	w, content := nodeCacheController(t)
	content.Spec.Storage.StoreID = "another-store"
	testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "content-uid", "content-uid", "main")

	artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	require.NoError(t, err)
	assert.True(t, artifact.NodeCache)
	assert.Nil(t, artifact.PublishedArtifact)

	w, content = nodeCacheController(t)
	content.Spec.Storage.StoreID = "another-store"

	artifact, err = w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	require.NoError(t, err)
	assert.False(t, artifact.NodeCache)
	require.NotNil(t, artifact.PublishedArtifact)
	// PageBroker rejects a mismatched store ID, so only the cache miss
	// is checked against the configured store.
	assert.Equal(t, "another-store", artifact.PublishedArtifact.StoreId)
}

// With the node cache off nothing changes: no lookup, and no source event.
func TestResolveRestoreArtifactIgnoresNodeCacheWhenOff(t *testing.T) {
	w, content := nodeCacheController(t)
	testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "content-uid", "content-uid", "main")
	w.artifacts.nodeCacheBasePath = ""

	artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	require.NoError(t, err)
	assert.False(t, artifact.NodeCache)
	require.NotNil(t, artifact.PublishedArtifact)
	assert.Empty(t, artifact.NodeCacheMiss)
	assert.Empty(t, restoreSourceMessage(artifact))
}

// A store error still fails the restore; the node cache only adds a source.
func TestResolveRestoreArtifactKeepsStoreErrorsOnAMiss(t *testing.T) {
	w, content := nodeCacheController(t)
	content.Status.Storage = nil

	_, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
	var pending *restorePendingError
	require.ErrorAs(t, err, &pending)
	assert.Equal(t, "ArtifactPending", pending.reason)
}

func TestExecuteRestoreSendsTheChosenRootAndMode(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	var got executor.RestoreRequest
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		got = req
		return executor.RestoreResult{}, nil
	}
	plan := &restorePlan{artifact: &restoreArtifact{BasePath: "/some-root", RestoreMode: "direct"}}

	_, err := w.newRestoreOperation(pod, plan, "main", "container-id", time.Now()).executeRestore(context.Background())

	require.NoError(t, err)
	assert.Equal(t, "/some-root", got.BasePath)
	assert.Equal(t, "direct", got.PageBrokerRestoreMode)
}

// The chart writes this key into the agent's configuration. A node cache that
// is on must reach the controller as the fixed mount path, and off as empty.
func TestNodeCacheSettingReachesTheController(t *testing.T) {
	for document, want := range map[string]string{
		"storage:\n  nodeCacheEnabled: true\n": "/node-cache",
		"storage:\n  type: pvc\n":              "",
	} {
		cfg := &types.AgentConfig{}
		require.NoError(t, yaml.Unmarshal([]byte(document), cfg))
		w := newDefaultController(cfg, fake.NewClientset(), nil, nil, &fakeRuntime{}, noopInjector{}, testr.New(t))
		t.Cleanup(w.restoreQueue.ShutDown)

		assert.Equal(t, want, w.artifacts.nodeCacheBasePath, document)
	}
}

type nodeCacheTestAccess struct {
	decision localcopy.Decision
	missing  []localcopy.Decision
	lookups  []string
}

func (a *nodeCacheTestAccess) Lookup(uid string) localcopy.Decision {
	a.lookups = append(a.lookups, uid)
	return a.decision
}
func (a *nodeCacheTestAccess) ReportMissing(d localcopy.Decision, _ string) {
	a.missing = append(a.missing, d)
}

func TestResolveRestoreArtifactUsesManagedCacheDecision(t *testing.T) {
	for _, mode := range []string{"unsynced", "removing", "untracked", "pending", "missing", "hit", "manual"} {
		t.Run(mode, func(t *testing.T) {
			w, content := nodeCacheController(t)
			w.config.PageBroker.RestoreMode = "staged"
			access := &nodeCacheTestAccess{decision: localcopy.Decision{Synced: true, Selected: true, Tracked: true, Ready: true, CacheUID: "cache", ArtifactUID: "content-uid", ContentUID: "content-uid", ContentName: "content", Version: 3}}
			w.artifacts.nodeCacheAccess = access
			wantMiss := ""
			if mode != "missing" {
				testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "content-uid", "content-uid", "main")
			}
			switch mode {
			case "unsynced":
				access.decision.Synced = false
				wantMiss = "node cache state is not available"
			case "removing":
				access.decision.Removing = true
				wantMiss = "the copy on this node is being removed"
			case "untracked":
				access.decision.Selected = false
				access.decision.Tracked = false
				access.decision.Ready = false
				wantMiss = "this node holds no copy"
			case "pending":
				access.decision.Ready = false
				wantMiss = "this node holds no copy"
			case "missing":
				wantMiss = "this node holds no copy"
			case "manual":
				w.artifacts.nodeCacheAccess = nil
			}
			artifact, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod-key", nodeCacheTarget(), content)
			require.NoError(t, err)
			if wantMiss == "" {
				assert.True(t, artifact.NodeCache)
				assert.Equal(t, "direct", artifact.RestoreMode)
				require.NotNil(t, artifact.Manifest)
			} else {
				assert.False(t, artifact.NodeCache)
				assert.Equal(t, wantMiss, artifact.NodeCacheMiss)
				assert.Equal(t, "staged", artifact.RestoreMode)
				require.NotNil(t, artifact.PublishedArtifact)
			}
			if mode == "missing" {
				assert.Equal(t, []localcopy.Decision{access.decision}, access.missing)
			} else {
				assert.Empty(t, access.missing)
			}
		})
	}
}

func TestResolveImportedManagedNodeCacheUsesLocalLookupAndPhysicalPath(t *testing.T) {
	w, _ := nodeCacheController(t)
	content := importedContent("imported")
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	target, _, err := validateRestoreTarget(pod, sharedSnapshotUser(content.Name), content)
	require.NoError(t, err)
	access := &nodeCacheTestAccess{decision: localcopy.Decision{Synced: true, Selected: true, Tracked: true, Ready: true, ContentUID: "imported-uid", ArtifactUID: "origin-uid", ContentName: "imported"}}
	w.artifacts.nodeCacheAccess = access
	path := testutil.WriteNodeCacheCopy(t, w.artifacts.nodeCacheBasePath, "origin-uid", "origin-uid", "main")
	cached, err := w.artifacts.resolveRestoreArtifact(t.Context(), "pod", target, content)
	require.NoError(t, err)
	require.True(t, cached.NodeCache)
	assert.Equal(t, path, cached.Path)
	assert.Equal(t, "origin-uid", cached.ContentUID)
	assert.Equal(t, []string{"imported-uid"}, access.lookups)
	require.NoError(t, os.RemoveAll(path))
	missing, reason := w.artifacts.resolveNodeCacheArtifact("pod", target)
	assert.Nil(t, missing)
	assert.Equal(t, "this node holds no copy", reason)
	assert.Equal(t, []localcopy.Decision{access.decision}, access.missing)
	assert.Equal(t, []string{"imported-uid", "imported-uid"}, access.lookups)
}
