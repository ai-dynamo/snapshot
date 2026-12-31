//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

func startNodeCacheEnvironment(t *testing.T) client.Client {
	t.Helper()
	var defs []*apiextensionsv1.CustomResourceDefinition
	for _, def := range crds.All() {
		var crd apiextensionsv1.CustomResourceDefinition
		require.NoError(t, yaml.Unmarshal([]byte(def), &crd))
		defs = append(defs, &crd)
	}
	env := &envtest.Environment{CRDs: defs}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	cfg, err := env.Start()
	require.NoError(t, err)
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1.AddToScheme(scheme))
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	return cl
}

func nodeCacheSnapshot(i int) snapshotv1.NodeCacheSnapshot {
	return snapshotv1.NodeCacheSnapshot{
		Namespace:   "team-a",
		Name:        fmt.Sprintf("llm-%d", i),
		ContentUID:  fmt.Sprintf("uid-%d", i),
		ContentName: fmt.Sprintf("snapcontent-%d", i),
		ArtifactUID: fmt.Sprintf("uid-%d", i),
		Policies:    []string{"gpu-pool-a"},
	}
}

func nodeCacheSnapshots(count int) []snapshotv1.NodeCacheSnapshot {
	snapshots := make([]snapshotv1.NodeCacheSnapshot, 0, count)
	for i := range count {
		snapshots = append(snapshots, nodeCacheSnapshot(i))
	}
	return snapshots
}

func TestSnapshotCachePolicyAdmission(t *testing.T) {
	cl := startNodeCacheEnvironment(t)

	for _, tc := range []struct {
		name      string
		snapshots []snapshotv1.CachePolicySnapshot
		valid     bool
	}{
		{"namespace", []snapshotv1.CachePolicySnapshot{{Namespace: "team-a"}}, true},
		{"name", []snapshotv1.CachePolicySnapshot{{Namespace: "team-a", Name: "llm-warm"}}, true},
		{"selector", []snapshotv1.CachePolicySnapshot{
			{Namespace: "team-a", Selector: map[string]string{"example.com/preheat": "true"}},
		}, true},
		{"no-snapshots", nil, false},
		{"no-namespace", []snapshotv1.CachePolicySnapshot{{Name: "llm-warm"}}, false},
		{"name-and-selector", []snapshotv1.CachePolicySnapshot{
			{Namespace: "team-a", Name: "llm-warm", Selector: map[string]string{"example.com/preheat": "true"}},
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := cl.Create(t.Context(), &snapshotv1.SnapshotCachePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name},
				Spec: snapshotv1.SnapshotCachePolicySpec{
					NodeSelector: map[string]string{"example.com/node-pool": "gpu-pool-a"},
					Snapshots:    tc.snapshots,
				},
			})
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.True(t, apierrors.IsInvalid(err), "got %v", err)
			}
		})
	}
}

func TestSnapshotNodeCacheSpecAdmission(t *testing.T) {
	cl := startNodeCacheEnvironment(t)
	t.Run("missing-artifact-uid", func(t *testing.T) {
		entry, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&nodeCacheSnapshots(1)[0])
		require.NoError(t, err)
		delete(entry, "artifactUID")
		cache := &unstructured.Unstructured{Object: map[string]any{
			"spec": map[string]any{"snapshots": []any{entry}},
		}}
		cache.SetGroupVersionKind(snapshotv1.GroupVersion.WithKind("SnapshotNodeCache"))
		cache.SetName("node-missing-artifact-uid")
		err = cl.Create(t.Context(), cache)
		require.True(t, apierrors.IsInvalid(err), "got %v", err)
		require.ErrorContains(t, err, "artifactUID")
	})
	store := &snapshotv1.NodeCacheSource{ContentUID: "uid-0", From: snapshotv1.NodeCacheSourceFromStore}

	for _, tc := range []struct {
		name   string
		change func(*snapshotv1.SnapshotNodeCacheSpec)
		valid  bool
	}{
		{"empty", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots = nil }, true},
		{"listed-source", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Source = store }, true},
		{"invalid-grant", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Source = store.DeepCopy()
			s.Source.GrantUID = "invalid"
		}, false},
		{"unlisted-source", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Source = &snapshotv1.NodeCacheSource{ContentUID: "other", From: snapshotv1.NodeCacheSourceFromStore}
		}, false},
		{"empty-with-source", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots = nil
			s.Source = store
		}, false},
		{"unknown-source", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Source = &snapshotv1.NodeCacheSource{ContentUID: "uid-0", From: "Peer"}
		}, false},
		{"most-snapshots", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots = nodeCacheSnapshots(snapshotv1.NodeCacheMaxSnapshots)
			s.UnlistedSnapshotCount = 12
		}, true},
		{"too-many-snapshots", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots = nodeCacheSnapshots(snapshotv1.NodeCacheMaxSnapshots + 1)
		}, false},
		{"same-content-twice", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots[1].ContentUID = s.Snapshots[0].ContentUID
		}, false},
		{"no-policy", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].Policies = nil }, false},
		{"most-policies", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots[0].Policies = []string{"a", "b", "c", "d"}
			s.Snapshots[0].UnlistedPolicyCount = 3
		}, true},
		{"too-many-policies", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots[0].Policies = []string{"a", "b", "c", "d", "e"}
		}, false},
		{"imported", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].ArtifactUID = strings.Repeat("x", 37) }, true},
		{"empty-artifact-uid", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].ArtifactUID = "" }, false},
		{"long-artifact-uid", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].ArtifactUID = strings.Repeat("x", 257) }, false},
		{"no-content-name", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].ContentName = "" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &snapshotv1.SnapshotNodeCache{
				ObjectMeta: metav1.ObjectMeta{Name: "node-" + tc.name},
				Spec:       snapshotv1.SnapshotNodeCacheSpec{Snapshots: nodeCacheSnapshots(2)},
			}
			tc.change(&cache.Spec)
			err := cl.Create(t.Context(), cache)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.True(t, apierrors.IsInvalid(err), "got %v", err)
			}
		})
	}
}

func TestSnapshotNodeCacheListsOnlyStoreHolders(t *testing.T) {
	ctx := t.Context()
	cl := startNodeCacheEnvironment(t)
	var first *snapshotv1.SnapshotNodeCache
	for _, name := range []string{"a", "b", "c"} {
		cache := &snapshotv1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}
		cache.Spec.Snapshots = nodeCacheSnapshots(2)
		if name != "c" {
			cache.Spec.Source = &snapshotv1.NodeCacheSource{ContentUID: cache.Spec.Snapshots[1].ContentUID, From: snapshotv1.NodeCacheSourceFromStore}
		}
		require.NoError(t, cl.Create(ctx, cache))
		if name == "a" {
			first = cache
		}
	}
	holders := func() []string {
		var caches snapshotv1.SnapshotNodeCacheList
		require.NoError(t, cl.List(ctx, &caches, client.MatchingFields{"spec.source.from": "Store"}))
		var names []string
		for _, cache := range caches.Items {
			names = append(names, cache.Name)
		}
		return names
	}
	require.ElementsMatch(t, []string{"a", "b"}, holders())
	first.Spec.Snapshots = first.Spec.Snapshots[:1]
	require.True(t, apierrors.IsInvalid(cl.Update(ctx, first)))
	first.Spec.Source = nil
	require.NoError(t, cl.Update(ctx, first))
	require.Equal(t, []string{"b"}, holders())
}

func TestSnapshotNodeCacheStatusAdmission(t *testing.T) {
	cl := startNodeCacheEnvironment(t)
	cache := &snapshotv1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-17"}}
	require.NoError(t, cl.Create(t.Context(), cache))
	cache.Status.LastGrantUID = "invalid"
	require.True(t, apierrors.IsInvalid(cl.Status().Update(t.Context(), cache)))
	cache.Status.LastGrantUID = ""
	transition := metav1.NewTime(time.Date(2026, 11, 29, 13, 59, 0, 0, time.UTC))

	for _, tc := range []struct {
		name   string
		status snapshotv1.NodeCacheSnapshotStatus
		valid  bool
	}{
		{"filling", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyFilling, LastTransitionTime: &transition, Attempts: 1,
		}, true},
		{"removing", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyRemoving, LastTransitionTime: &transition, ArtifactUID: "imported-uid",
		}, true},
		{"ready", snapshotv1.NodeCacheSnapshotStatus{State: snapshotv1.NodeCacheCopyReady}, true},
		{"ready-artifact-uid", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyReady, ArtifactUID: "a95eaf76-79b4-43d3-9edb-461de0f13407",
		}, true},
		{"imported", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyReady, ArtifactUID: strings.Repeat("a", 37),
		}, true},
		{"artifact-uid-too-long", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyReady, ArtifactUID: strings.Repeat("a", 257),
		}, false},
		{"pending-after-a-failure", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyPending, Attempts: 1, Message: "download failed",
		}, true},
		{"failed", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyFailed, Reason: snapshotv1.NodeCacheCopyRetriesExhausted,
			Attempts: snapshotv1.NodeCacheMaxAttempts,
			Message:  strings.Repeat("m", snapshotv1.NodeCacheMaxMessageLength),
		}, true},
		{"no-state", snapshotv1.NodeCacheSnapshotStatus{}, false},
		{"unknown-state", snapshotv1.NodeCacheSnapshotStatus{State: "Paused"}, false},
		{"reason-without-failed", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyReady, Reason: snapshotv1.NodeCacheCopyMissing,
		}, false},
		{"unknown-reason", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyFailed, Reason: "Evicted",
		}, false},
		{"too-many-attempts", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyPending, Attempts: snapshotv1.NodeCacheMaxAttempts + 1,
		}, false},
		{"long-message", snapshotv1.NodeCacheSnapshotStatus{
			State:   snapshotv1.NodeCacheCopyPending,
			Message: strings.Repeat("m", snapshotv1.NodeCacheMaxMessageLength+1),
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.status.ContentUID = "uid-0"
			cache.Status.Snapshots = []snapshotv1.NodeCacheSnapshotStatus{tc.status}
			err := cl.Status().Update(t.Context(), cache)
			if tc.valid {
				require.NoError(t, err)
				stored := &snapshotv1.SnapshotNodeCache{}
				require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(cache), stored))
				require.Len(t, stored.Status.Snapshots, 1)
				got := stored.Status.Snapshots[0]
				require.Equal(t, tc.status.State, got.State)
				require.Equal(t, tc.status.ArtifactUID, got.ArtifactUID)
				require.True(t, tc.status.LastTransitionTime.Equal(got.LastTransitionTime))
			} else {
				require.True(t, apierrors.IsInvalid(err), "got %v", err)
			}
		})
	}
}

// padded returns a name of the given length that is unique for i.
func padded(prefix string, i, length int) string {
	name := fmt.Sprintf("%s-%d-", prefix, i)
	return name + strings.Repeat("x", length-len(name))
}

// TestSnapshotNodeCacheFullObjectWithinWriterBudgetIsStored checks persistence
// with full lists and messages within the proposed JSON-encoded writer budget.
func TestSnapshotNodeCacheFullObjectWithinWriterBudgetIsStored(t *testing.T) {
	const (
		namespaceLength  = 63
		nameLength       = 253
		contentUIDLength = 36
	)
	cl := startNodeCacheEnvironment(t)
	for index, message := range []string{
		strings.Repeat("m", 256),
		strings.Repeat("🙂", 64),
		strings.Repeat("\"", 128),
		strings.Repeat("\\", 128),
		strings.Repeat("\x01", 42) + "abcd",
	} {
		t.Run(fmt.Sprintf("message-%d", index), func(t *testing.T) {
			encoded, err := json.Marshal(message)
			require.NoError(t, err)
			require.Equal(t, 256, len(encoded)-2)
			cache := &snapshotv1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: padded("node", index, nameLength)}}
			for i := range snapshotv1.NodeCacheMaxSnapshots {
				entry := snapshotv1.NodeCacheSnapshot{
					Namespace:           padded("ns", i, namespaceLength),
					Name:                padded("snapshot", i, nameLength),
					ContentUID:          padded("uid", i, contentUIDLength),
					ContentName:         padded("content", i, nameLength),
					ArtifactUID:         padded("artifact", i, snapshotv1.NodeCacheMaxArtifactUIDLength),
					UnlistedPolicyCount: 1000000,
				}
				for policy := range snapshotv1.NodeCacheMaxPolicies {
					entry.Policies = append(entry.Policies, padded("policy", policy, nameLength))
				}
				cache.Spec.Snapshots = append(cache.Spec.Snapshots, entry)
			}
			now := metav1.Now()
			cache.Spec.Source = &snapshotv1.NodeCacheSource{
				ContentUID: cache.Spec.Snapshots[0].ContentUID,
				From:       snapshotv1.NodeCacheSourceFromStore,
				GrantedAt:  &now,
				GrantUID:   "4d9d7399-6eb9-476b-8eaf-39f03f269a15",
			}
			cache.Spec.UnlistedSnapshotCount = 1000000
			require.NoError(t, cl.Create(t.Context(), cache))

			size := resource.MustParse("999999999999999")
			require.Equal(t, "4d9d7399-6eb9-476b-8eaf-39f03f269a15", cache.Spec.Source.GrantUID)
			cache.Status.LastGrantUID = cache.Spec.Source.GrantUID
			cache.Status.UpdatedAt = &now
			cache.Status.Used = &size
			cache.Status.MaxSize = &size
			for _, entry := range cache.Spec.Snapshots {
				cache.Status.Snapshots = append(cache.Status.Snapshots, snapshotv1.NodeCacheSnapshotStatus{
					Namespace:          entry.Namespace,
					Name:               entry.Name,
					ContentUID:         entry.ContentUID,
					ArtifactUID:        entry.ArtifactUID,
					State:              snapshotv1.NodeCacheCopyFailed,
					LastTransitionTime: &now,
					Reason:             snapshotv1.NodeCacheCopyRetriesExhausted,
					Message:            message,
					Attempts:           snapshotv1.NodeCacheMaxAttempts,
					LastFailureTime:    &now,
					Size:               &size,
				})
			}
			require.NoError(t, cl.Status().Update(t.Context(), cache))

			stored := &snapshotv1.SnapshotNodeCache{}
			require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(cache), stored))
			require.Len(t, stored.Status.Snapshots, snapshotv1.NodeCacheMaxSnapshots)
			encoded, err = json.Marshal(stored)
			require.NoError(t, err)
			t.Logf("stored object: %d bytes", len(encoded))
			require.Len(t, stored.Spec.Snapshots, snapshotv1.NodeCacheMaxSnapshots)
			require.Equal(t, "4d9d7399-6eb9-476b-8eaf-39f03f269a15", stored.Status.LastGrantUID)
			require.Equal(t, message, stored.Status.Snapshots[0].Message)
			require.Len(t, stored.Spec.Snapshots[0].ArtifactUID, 256)
			require.Equal(t, stored.Spec.Snapshots[0].ArtifactUID, stored.Status.Snapshots[0].ArtifactUID)
			status := stored.Status.DeepCopy()
			// Replace one selection while the old copy still has a status entry.
			last := &stored.Spec.Snapshots[len(stored.Spec.Snapshots)-1]
			last.ContentUID = padded("replacement", index, contentUIDLength)
			last.ArtifactUID = padded("replacement", index, snapshotv1.NodeCacheMaxArtifactUIDLength)
			require.NoError(t, cl.Update(t.Context(), stored))
			require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(cache), stored))
			require.Equal(t, *status, stored.Status)
		})
	}
}
