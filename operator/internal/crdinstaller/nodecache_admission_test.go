//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	store := &snapshotv1.NodeCacheSource{From: snapshotv1.NodeCacheSourceFromStore}

	for _, tc := range []struct {
		name   string
		change func(*snapshotv1.SnapshotNodeCacheSpec)
		valid  bool
	}{
		{"empty", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots = nil }, true},
		{"one-source", func(s *snapshotv1.SnapshotNodeCacheSpec) { s.Snapshots[0].Source = store }, true},
		{"two-sources", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots[0].Source, s.Snapshots[1].Source = store, store
		}, false},
		{"unknown-source", func(s *snapshotv1.SnapshotNodeCacheSpec) {
			s.Snapshots[0].Source = &snapshotv1.NodeCacheSource{From: "Peer"}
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

func TestSnapshotNodeCacheStatusAdmission(t *testing.T) {
	cl := startNodeCacheEnvironment(t)
	cache := &snapshotv1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-17"}}
	require.NoError(t, cl.Create(t.Context(), cache))

	for _, tc := range []struct {
		name   string
		status snapshotv1.NodeCacheSnapshotStatus
		valid  bool
	}{
		{"ready", snapshotv1.NodeCacheSnapshotStatus{State: snapshotv1.NodeCacheCopyReady}, true},
		{"pending-after-a-failure", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyPending, Attempts: 1, Message: "download failed",
		}, true},
		{"failed", snapshotv1.NodeCacheSnapshotStatus{
			State: snapshotv1.NodeCacheCopyFailed, Reason: snapshotv1.NodeCacheCopyRetriesExhausted,
			Attempts: snapshotv1.NodeCacheMaxAttempts,
			Message:  strings.Repeat("m", snapshotv1.NodeCacheMaxMessageLength),
		}, true},
		{"no-state", snapshotv1.NodeCacheSnapshotStatus{}, false},
		{"unknown-state", snapshotv1.NodeCacheSnapshotStatus{State: "Filling"}, false},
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
			} else {
				require.True(t, apierrors.IsInvalid(err), "got %v", err)
			}
		})
	}
}
