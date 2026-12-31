// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func cacheNode(name string, labels map[string]string) corev1.Node {
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		}},
	}
}

func cachePolicy(name string, nodeSelector map[string]string, snapshots ...snapshotv1alpha1.CachePolicySnapshot) snapshotv1alpha1.SnapshotCachePolicy {
	return snapshotv1alpha1.SnapshotCachePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       snapshotv1alpha1.SnapshotCachePolicySpec{NodeSelector: nodeSelector, Snapshots: snapshots},
	}
}

func boundSnapshot(namespace, name, content string, labels map[string]string) snapshotv1alpha1.PodSnapshot {
	snapshot := snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels},
	}
	if content != "" {
		snapshot.Status.BoundPodSnapshotContentName = &content
	}
	return snapshot
}

func readyContent(name string) snapshotv1alpha1.PodSnapshotContent {
	return snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Spec:       snapshotv1alpha1.PodSnapshotContentSpec{Source: &snapshotv1alpha1.PodSnapshotContentSource{}},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{Conditions: []metav1.Condition{
			{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue},
		}},
	}
}

func cacheEntry(namespace, name, content string, policies ...string) snapshotv1alpha1.NodeCacheSnapshot {
	return snapshotv1alpha1.NodeCacheSnapshot{
		Namespace: namespace, Name: name, ContentUID: "uid-" + content, ArtifactUID: "uid-" + content, ContentName: content, Policies: policies,
	}
}

func TestSelectNodeSnapshots(t *testing.T) {
	poolA := map[string]string{"pool": "a"}
	inTeamA := snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"}
	notReady := readyContent("not-ready")
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	deleting := readyContent("deleting")
	deleting.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}

	for _, tc := range []struct {
		name      string
		policies  []snapshotv1alpha1.SnapshotCachePolicy
		nodes     []corev1.Node
		snapshots []snapshotv1alpha1.PodSnapshot
		contents  []snapshotv1alpha1.PodSnapshotContent
		want      map[string][]snapshotv1alpha1.NodeCacheSnapshot
	}{
		{
			name:      "a policy first matches after several nonmatching nodes",
			policies:  []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", poolA, inTeamA)},
			nodes:     []corev1.Node{cacheNode("n2", map[string]string{"pool": "b"}), cacheNode("n3", nil), cacheNode("n1", poolA)},
			snapshots: []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "llm", "c1", nil)},
			contents:  []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want:      map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {cacheEntry("team-a", "llm", "c1", "p")}},
		},
		{
			name:      "a policy matching no nodes leaves them unselected",
			policies:  []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", poolA, inTeamA)},
			nodes:     []corev1.Node{cacheNode("n1", nil), cacheNode("n2", map[string]string{"pool": "b"})},
			snapshots: []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "llm", "c1", nil)},
			contents:  []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want:      map[string][]snapshotv1alpha1.NodeCacheSnapshot{},
		},
		{
			name:      "a policy without a node selector selects every node",
			policies:  []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil, inTeamA)},
			nodes:     []corev1.Node{cacheNode("n1", poolA), cacheNode("n2", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "llm", "c1", nil)},
			contents:  []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want: map[string][]snapshotv1alpha1.NodeCacheSnapshot{
				"n1": {cacheEntry("team-a", "llm", "c1", "p")},
				"n2": {cacheEntry("team-a", "llm", "c1", "p")},
			},
		},
		{
			name: "an entry selects by namespace, by name or by labels",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil,
				inTeamA,
				snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-b", Name: "warm"},
				snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-c", Selector: map[string]string{"preheat": "true"}},
			)},
			nodes: []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-a", "any", "c1", nil),
				boundSnapshot("team-b", "warm", "c2", nil),
				boundSnapshot("team-b", "cold", "c3", nil),
				boundSnapshot("team-c", "labeled", "c4", map[string]string{"preheat": "true", "other": "x"}),
				boundSnapshot("team-c", "plain", "c5", nil),
				boundSnapshot("team-d", "elsewhere", "c6", nil),
			},
			contents: []snapshotv1alpha1.PodSnapshotContent{
				readyContent("c1"), readyContent("c2"), readyContent("c3"),
				readyContent("c4"), readyContent("c5"), readyContent("c6"),
			},
			want: map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {
				cacheEntry("team-a", "any", "c1", "p"),
				cacheEntry("team-b", "warm", "c2", "p"),
				cacheEntry("team-c", "labeled", "c4", "p"),
			}},
		},

		{
			name:     "snapshot labels require every pair and permit extra labels",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a", Selector: map[string]string{"first": "yes", "second": "yes"}})},
			nodes:    []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-a", "full", "c1", map[string]string{"first": "yes", "second": "yes", "extra": "yes"}),
				boundSnapshot("team-a", "partial", "c2", map[string]string{"first": "yes"}),
				boundSnapshot("team-a", "wrong", "c3", map[string]string{"first": "yes", "second": "no"}),
			},
			contents: []snapshotv1alpha1.PodSnapshotContent{readyContent("c1"), readyContent("c2"), readyContent("c3")},
			want:     map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {cacheEntry("team-a", "full", "c1", "p")}},
		},
		{
			name:      "an empty label value still requires the key",
			policies:  []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a", Selector: map[string]string{"empty": ""}})},
			nodes:     []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "present", "c1", map[string]string{"empty": ""}), boundSnapshot("team-a", "absent", "c2", nil)},
			contents:  []snapshotv1alpha1.PodSnapshotContent{readyContent("c1"), readyContent("c2")},
			want:      map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {cacheEntry("team-a", "present", "c1", "p")}},
		},
		{
			name:     "a copy needs a bound content that is Ready and not being deleted",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil, inTeamA)},
			nodes:    []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-a", "unbound", "", nil),
				boundSnapshot("team-a", "no-content", "gone", nil),
				boundSnapshot("team-a", "not-ready", "not-ready", nil),
				boundSnapshot("team-a", "deleting", "deleting", nil),
			},
			contents: []snapshotv1alpha1.PodSnapshotContent{notReady, deleting},
			want:     map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": nil},
		},
		{
			name:     "a namespace without snapshots still selects matching nodes",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", poolA, inTeamA)},
			nodes:    []corev1.Node{cacheNode("n1", poolA), cacheNode("n2", nil), cacheNode("n3", poolA)},
			want:     map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": nil, "n3": nil},
		},
		{
			name:     "two snapshots on one content give one copy under the first of them",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{cachePolicy("p", nil, inTeamA, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-0"})},
			nodes:    []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-a", "b", "c1", nil),
				boundSnapshot("team-a", "a", "c1", nil),
				boundSnapshot("team-0", "z", "c1", nil),
			},
			contents: []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want:     map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {cacheEntry("team-0", "z", "c1", "p")}},
		},
		{
			name: "two policies on one copy list both names in name order",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{
				cachePolicy("zeta", nil, inTeamA),
				cachePolicy("alpha", poolA, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a", Name: "llm"}),
			},
			nodes:     []corev1.Node{cacheNode("n1", poolA), cacheNode("n2", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "llm", "c1", nil)},
			contents:  []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want: map[string][]snapshotv1alpha1.NodeCacheSnapshot{
				"n1": {cacheEntry("team-a", "llm", "c1", "alpha", "zeta")},
				"n2": {cacheEntry("team-a", "llm", "c1", "zeta")},
			},
		},
		{
			name: "policies that share a content through different snapshots keep the first snapshot",
			policies: []snapshotv1alpha1.SnapshotCachePolicy{
				cachePolicy("one", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-b"}),
				cachePolicy("two", nil, inTeamA),
			},
			nodes: []corev1.Node{cacheNode("n1", nil)},
			snapshots: []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-a", "llm", "c1", nil),
				boundSnapshot("team-b", "llm", "c1", nil),
			},
			contents: []snapshotv1alpha1.PodSnapshotContent{readyContent("c1")},
			want:     map[string][]snapshotv1alpha1.NodeCacheSnapshot{"n1": {cacheEntry("team-a", "llm", "c1", "one", "two")}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policies := preparePolicies(tc.policies, tc.snapshots, tc.contents)
			lists := map[string][]snapshotv1alpha1.NodeCacheSnapshot{}
			for i := range tc.nodes {
				node := &tc.nodes[i]
				selection := selectNodeSnapshots(node, policies, nil)
				if selection == nil {
					continue
				}
				assert.Zero(t, selection.UnlistedSnapshotCount)
				lists[node.Name] = selection.Snapshots
			}
			assert.Equal(t, tc.want, lists)
		})
	}
}

func TestSelectNodeSnapshotsCountsWhatItDoesNotList(t *testing.T) {
	var policies []snapshotv1alpha1.SnapshotCachePolicy
	for i := range snapshotv1alpha1.NodeCacheMaxPolicies + 2 {
		policies = append(policies, cachePolicy(fmt.Sprintf("policy-%d", i), nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"}))
	}
	var snapshots []snapshotv1alpha1.PodSnapshot
	var contents []snapshotv1alpha1.PodSnapshotContent
	for i := range snapshotv1alpha1.NodeCacheMaxSnapshots + 3 {
		content := fmt.Sprintf("content-%04d", i)
		snapshots = append(snapshots, boundSnapshot("team-a", fmt.Sprintf("snapshot-%04d", i), content, nil))
		contents = append(contents, readyContent(content))
	}

	node := cacheNode("n1", nil)
	selection := selectNodeSnapshots(&node, preparePolicies(policies, snapshots, contents), nil)
	require.NotNil(t, selection)
	require.Len(t, selection.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
	assert.EqualValues(t, 3, selection.UnlistedSnapshotCount)
	assert.Equal(t, "snapshot-0000", selection.Snapshots[0].Name)
	assert.Equal(t, "snapshot-0499", selection.Snapshots[len(selection.Snapshots)-1].Name)
	assert.Equal(t, []string{"policy-0", "policy-1", "policy-2", "policy-3"}, selection.Snapshots[0].Policies)
	assert.EqualValues(t, 2, selection.Snapshots[0].UnlistedPolicyCount)
}

func TestSelectNodeSnapshotsKeepsAliasAfterPolicyCap(t *testing.T) {
	for _, count := range []int{snapshotv1alpha1.NodeCacheMaxPolicies, snapshotv1alpha1.NodeCacheMaxPolicies + 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var policies []snapshotv1alpha1.SnapshotCachePolicy
			for i := count - 1; i >= 0; i-- {
				namespace := "team-b"
				if i == count-1 {
					namespace = "team-a"
				}
				entry := snapshotv1alpha1.CachePolicySnapshot{Namespace: namespace}
				policies = append(policies, cachePolicy(fmt.Sprintf("policy-%d", i), nil, entry, entry))
			}
			node := cacheNode("node", nil)
			prepared := preparePolicies(policies, []snapshotv1alpha1.PodSnapshot{
				boundSnapshot("team-b", "late", "content", nil), boundSnapshot("team-a", "early", "content", nil),
			}, []snapshotv1alpha1.PodSnapshotContent{readyContent("content")})
			got := selectNodeSnapshots(&node, prepared, nil)
			require.NotNil(t, got)
			require.Len(t, got.Snapshots, 1)
			row := got.Snapshots[0]
			assert.Equal(t, []string{"policy-0", "policy-1", "policy-2", "policy-3"}, row.Policies)
			assert.EqualValues(t, count-snapshotv1alpha1.NodeCacheMaxPolicies, row.UnlistedPolicyCount)
			assert.Zero(t, got.UnlistedSnapshotCount)
			assert.Equal(t, "team-a", row.Namespace)
			assert.Equal(t, "early", row.Name)
		})
	}
}

func TestSnapshotSelectionsAreIndependentAcrossNodes(t *testing.T) {
	nodes := []corev1.Node{cacheNode("a", map[string]string{"pool": "a"}), cacheNode("b", nil)}
	rule := snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"}
	policies := []snapshotv1alpha1.SnapshotCachePolicy{
		cachePolicy("shared", nil, rule),
		cachePolicy("unused", map[string]string{"pool": "missing"}, rule),
		cachePolicy("first", nodes[0].Labels, rule),
	}
	snapshots := []snapshotv1alpha1.PodSnapshot{boundSnapshot("team-a", "model", "c", nil)}
	matching := policiesForNodes(policies, nodes)
	prepared := preparePolicies(matching, snapshots, []snapshotv1alpha1.PodSnapshotContent{readyContent("c")})
	require.Len(t, prepared, 2)
	a := selectNodeSnapshots(&nodes[0], prepared, nil)
	require.NotNil(t, a)
	require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "model", "c", "first", "shared")}, a.Snapshots)
	a.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: a.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	a.Snapshots[0].Policies[0] = "changed"
	b := selectNodeSnapshots(&nodes[1], prepared, nil)
	require.NotNil(t, b)
	require.Nil(t, b.Source)
	require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "model", "c", "shared")}, b.Snapshots)
}

func TestNodeCacheImportsShareOnlyTheSourceUID(t *testing.T) {
	node := cacheNode("node-a", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	a, b := readyContent("a"), readyContent("b")
	for _, content := range []*snapshotv1alpha1.PodSnapshotContent{&a, &b} {
		content.Spec.Source = nil
		content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "artifacts/source/containers/main"}}}
	}
	first, second := boundSnapshot("team-a", "first", "a", nil), boundSnapshot("team-a", "second", "b", nil)
	alias := boundSnapshot("team-a", "alias", "a", nil)
	cl := nodeCacheClient(t, &node, &policy, &first, &second, &alias, &a, &b).Build()
	_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	obj, err := getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Len(t, obj.Spec.Snapshots, 2)
	var ids []string
	for _, entry := range obj.Spec.Snapshots {
		require.Equal(t, "source", entry.ArtifactUID)
		ids = append(ids, entry.ContentUID)
	}
	require.ElementsMatch(t, []string{"uid-a", "uid-b"}, ids)
}

func TestNodeCacheImportedSourceUID(t *testing.T) {
	maxUID := strings.Repeat("a", 256)
	for _, tc := range []struct{ handle, want string }{
		{"artifacts/original/containers/main", "original"},
		{"artifacts/uid-c1/containers/main", "uid-c1"},
		{"artifacts/uid/containers/other", ""},
		{"artifacts/" + maxUID + "/containers/main", maxUID},
		{"artifacts/" + maxUID + "x/containers/main", ""},
		{"invalid", ""},
	} {
		t.Run(tc.handle, func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			snap := boundSnapshot("team-a", "import", "c1", nil)
			content := readyContent("c1")
			content.Spec.Source = nil
			content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: tc.handle}}}
			cl := nodeCacheClient(t, &node, &policy, &snap, &content).Build()
			r := reselectionReconciler(cl)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			obj, err := getNodeCache(t, cl, node.Name)
			require.NoError(t, err)
			if tc.want == "" {
				require.Empty(t, obj.Spec.Snapshots)
				entry := cacheEntry("team-a", "import", "c1", "p")
				entry.ArtifactUID = "previous"
				obj.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{entry}
				require.NoError(t, cl.Update(t.Context(), obj))
				_, err = r.Reconcile(t.Context(), nodeCachePass)
				require.NoError(t, err)
				retained, err := getNodeCache(t, cl, node.Name)
				require.NoError(t, err)
				require.Equal(t, obj.Spec, retained.Spec)
				return
			}
			require.Len(t, obj.Spec.Snapshots, 1)
			require.Equal(t, tc.want, obj.Spec.Snapshots[0].ArtifactUID)
			obj.Spec.Snapshots[0].ArtifactUID = ""
			require.NoError(t, cl.Update(t.Context(), obj))
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			repaired, err := getNodeCache(t, cl, node.Name)
			require.NoError(t, err)
			require.Equal(t, tc.want, repaired.Spec.Snapshots[0].ArtifactUID)
		})
	}
}

func TestNodeCacheRequeuesRepairedArtifactHandle(t *testing.T) {
	r := selectionEventReconciler(t)
	c := readyContent("c1")
	c.Spec.Source = nil
	after := c.DeepCopy()
	after.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "artifacts/original/containers/main"}}}
	require.True(t, queuesNodeCacheUpdate(t, r, &c, after))
	require.False(t, queuesNodeCacheUpdate(t, r, after, after.DeepCopy()))
}

func TestNodeCacheInvalidImportDoesNotBorrowAnotherSource(t *testing.T) {
	for _, byName := range []bool{false, true} {
		t.Run(fmt.Sprintf("nameChanged=%t", byName), func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			snap := boundSnapshot("team-a", "import", "c1", nil)
			content := readyContent("c1")
			content.Spec.Source = nil
			entry := cacheEntry("team-a", "import", "c1", "p")
			if byName {
				entry.ContentName = "other"
			} else {
				entry.ContentUID = "other"
			}
			cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: node.Name}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{entry}}}
			cl := nodeCacheClient(t, &node, &policy, &snap, &content, cache).Build()
			_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			result, err := getNodeCache(t, cl, node.Name)
			require.NoError(t, err)
			require.Empty(t, result.Spec.Snapshots)
		})
	}
}
