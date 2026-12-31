// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localcopy_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalCopyReadAndRestore(t *testing.T) {
	for _, mode := range []string{"hit", "wrong UID", "wrong container", "absent", "missing manifest", "malformed manifest", "permission", "ancestor permission", "dangling link"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			path, err := nsmount.ResolveArtifactPath(base, "uid", "main")
			require.NoError(t, err)
			wantMiss := ""
			switch mode {
			case "absent":
				wantMiss = "this node holds no copy"
			case "dangling link":
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), path))
				wantMiss = "this node holds no copy"
			default:
				testutil.WriteNodeCacheCopy(t, base, "uid", "uid", "main")
				switch mode {
				case "wrong UID", "wrong container":
					manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "uid", ContainerName: "main"}}
					if mode == "wrong UID" {
						manifest.Artifact.ContentUID = "other"
					} else {
						manifest.Artifact.ContainerName = "other"
					}
					require.NoError(t, types.WriteManifest(path, manifest))
					wantMiss = "the copy on this node belongs to another checkpoint"
				case "missing manifest":
					require.NoError(t, os.Remove(filepath.Join(path, "manifest.yaml")))
					wantMiss = "the copy on this node has no readable manifest"
				case "malformed manifest":
					require.NoError(t, os.WriteFile(filepath.Join(path, "manifest.yaml"), []byte("invalid: ["), 0o600))
					wantMiss = "the copy on this node has no readable manifest"
				case "permission", "ancestor permission":
					if os.Geteuid() == 0 {
						t.Skip("requires an unprivileged user")
					}
					denied := path
					wantMiss = "the copy on this node has no readable manifest"
					if mode == "ancestor permission" {
						denied = filepath.Dir(path)
						wantMiss = "the copy on this node could not be read"
					}
					require.NoError(t, os.Chmod(denied, 0))
					t.Cleanup(func() { require.NoError(t, os.Chmod(denied, 0o700)) })
				}
			}
			copy, readErr := localcopy.Read(base, "uid", "main")
			restored, miss := localcopy.ForRestore(logr.Discard(), "pod", base, "uid", "uid", "main", nil)
			assert.Equal(t, wantMiss, miss)
			if mode == "hit" {
				require.NoError(t, readErr)
				require.NotNil(t, restored)
				assert.Equal(t, path, copy.Path)
				assert.Equal(t, copy, *restored)
			} else {
				require.Error(t, readErr)
				assert.Nil(t, restored)
				switch mode {
				case "wrong UID", "wrong container":
					assert.ErrorIs(t, readErr, localcopy.ErrInvalidCopy)
					assert.Equal(t, path, copy.Path)
					require.NotNil(t, copy.Manifest)
				case "missing manifest", "malformed manifest":
					assert.Equal(t, path, copy.Path)
				case "permission":
					assert.ErrorIs(t, readErr, os.ErrPermission)
					assert.Equal(t, path, copy.Path)
				case "ancestor permission":
					assert.ErrorIs(t, readErr, os.ErrPermission)
					assert.Empty(t, copy.Path)
				case "absent":
					assert.ErrorIs(t, readErr, os.ErrNotExist)
					assert.Empty(t, copy.Path)
				}
			}
		})
	}
	copy, miss := localcopy.ForRestore(logr.Discard(), "pod", "", "uid", "uid", "main", nil)
	assert.Nil(t, copy)
	assert.Empty(t, miss)
}

func TestDirectoryAbsentChecksAncestors(t *testing.T) {
	for _, mode := range []string{"present", "absent", "symlink", "dangling", "file", "permission"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			parent := filepath.Join(base, "parent")
			path := filepath.Join(parent, "child")
			switch mode {
			case "present":
				require.NoError(t, os.MkdirAll(path, 0o700))
			case "symlink":
				require.NoError(t, os.Symlink(t.TempDir(), parent))
			case "dangling":
				require.NoError(t, os.Symlink(filepath.Join(base, "gone"), parent))
			case "file":
				require.NoError(t, os.WriteFile(parent, nil, 0o600))
			case "permission":
				if os.Geteuid() == 0 {
					t.Skip("requires an unprivileged user")
				}
				require.NoError(t, os.MkdirAll(parent, 0o700))
				require.NoError(t, os.Chmod(parent, 0))
				t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0o700)) })
			}
			absent, err := testutil.DirectoryAbsent(path)
			switch mode {
			case "absent":
				assert.True(t, absent)
				assert.NoError(t, err)
			case "present":
				assert.False(t, absent)
				assert.NoError(t, err)
			case "permission":
				assert.False(t, absent)
				assert.True(t, errors.Is(err, os.ErrPermission))
			default:
				assert.False(t, absent)
				assert.ErrorIs(t, err, localcopy.ErrInvalidCopy)
			}
		})
	}
}

type observedAccess struct {
	decision localcopy.Decision
	reports  []localcopy.Decision
	lookups  int
}

func (a *observedAccess) Lookup(string) localcopy.Decision { a.lookups++; return a.decision }
func (a *observedAccess) ReportMissing(d localcopy.Decision) {
	a.reports = append(a.reports, d)
}

func TestManagedLocalCopyReportsOnlyConfirmedReadyMiss(t *testing.T) {
	for _, mode := range []string{"missing root", "disabled", "unsynced", "removing", "ready missing", "pending missing", "manifest missing", "identity mismatch", "dangling link"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			access := &observedAccess{decision: localcopy.Decision{CacheUID: "cache", ContentUID: "uid", ArtifactUID: "uid", ContentName: "content", Ready: true}}
			switch mode {
			case "missing root":
				base = filepath.Join(base, "missing", "root")
			case "disabled":
				base = ""
			case "unsynced", "removing":
				testutil.WriteNodeCacheCopy(t, base, "uid", "uid", "main")
				if mode == "unsynced" {
					access.decision = localcopy.Decision{}
				} else {
					access.decision = localcopy.Decision{Removing: true}
				}
			case "pending missing":
				access.decision.Ready = false
			case "manifest missing":
				testutil.WriteNodeCacheCopy(t, base, "uid", "", "main")
			case "identity mismatch":
				testutil.WriteNodeCacheCopy(t, base, "uid", "other", "main")
			case "dangling link":
				path, err := nsmount.ResolveArtifactPath(base, "uid", "main")
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), path))
			}
			copy, miss := localcopy.ForRestore(logr.Discard(), "pod", base, "uid", "uid", "main", access)
			assert.Nil(t, copy)
			if mode == "disabled" {
				assert.Empty(t, miss)
				assert.Zero(t, access.lookups)
			} else {
				assert.NotEmpty(t, miss)
				assert.Equal(t, 1, access.lookups)
			}
			if mode == "ready missing" {
				assert.Equal(t, []localcopy.Decision{access.decision}, access.reports)
			} else {
				assert.Empty(t, access.reports)
			}
		})
	}
}

func TestManagedRestoreRejectsUnsafePathsWithoutReportingMissing(t *testing.T) {
	base := t.TempDir()
	path, err := nsmount.ResolveArtifactPath(base, "uid", "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Dir(path)), 0700))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), filepath.Dir(path)))
	for _, tc := range []struct{ base, container string }{
		{base, "main"}, {base, ""}, {"relative", "main"}, {base + "/../missing", "main"}, {base, "../unsafe"},
	} {
		access := &observedAccess{decision: localcopy.Decision{CacheUID: "cache", ContentUID: "uid", ArtifactUID: "uid", Ready: true}}
		copy, reason := localcopy.ForRestore(logr.Discard(), "pod", tc.base, "uid", "uid", tc.container, access)
		assert.Nil(t, copy)
		assert.NotEmpty(t, reason)
		assert.Empty(t, access.reports)
	}
}
