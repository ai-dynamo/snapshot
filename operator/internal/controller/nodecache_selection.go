// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// selectedCopy is one copy that a policy selects, under the first PodSnapshot
// of its content by namespace and name.
type selectedCopy struct {
	snapshot         types.NamespacedName
	contentName      string
	policies         []string
	unlistedPolicies int32
}

// selectNodeCacheCopies returns the copies of every node that at least one
// policy selects. A node that no policy selects has no entry. It reads the
// cluster only through its arguments.
func selectNodeCacheCopies(
	policies []snapshotv1alpha1.SnapshotCachePolicy,
	nodes []corev1.Node,
	snapshots []snapshotv1alpha1.PodSnapshot,
	contents []snapshotv1alpha1.PodSnapshotContent,
) map[string]snapshotv1alpha1.SnapshotNodeCacheSpec {
	if len(policies) == 0 {
		return map[string]snapshotv1alpha1.SnapshotNodeCacheSpec{}
	}
	// A copy is listed only for a content that is Ready and not being deleted.
	usable := make(map[string]types.UID, len(contents))
	for i := range contents {
		content := &contents[i]
		if content.DeletionTimestamp.IsZero() && snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
			usable[content.Name] = content.UID
		}
	}

	policies = slices.Clone(policies)
	slices.SortFunc(policies, func(a, b snapshotv1alpha1.SnapshotCachePolicy) int { return cmp.Compare(a.Name, b.Name) })

	byNode := map[string]map[types.UID]*selectedCopy{}
	for i := range policies {
		policy := &policies[i]
		var copies map[types.UID]selectedCopy
		nodeSelector := labels.SelectorFromSet(policy.Spec.NodeSelector)
		for j := range nodes {
			node := &nodes[j]
			if !nodeSelector.Matches(labels.Set(node.Labels)) {
				continue
			}
			if copies == nil {
				copies = policyCopies(policy, snapshots, usable)
			}
			selected := byNode[node.Name]
			if selected == nil {
				selected = map[types.UID]*selectedCopy{}
				byNode[node.Name] = selected
			}
			mergePolicyCopies(selected, copies, policy.Name)
		}
	}

	result := make(map[string]snapshotv1alpha1.SnapshotNodeCacheSpec, len(byNode))
	for node, selected := range byNode {
		result[node] = buildNodeCacheSelection(selected)
	}
	return result
}

// mergePolicyCopies adds one policy's deduplicated copies to one node.
func mergePolicyCopies(selected map[types.UID]*selectedCopy, copies map[types.UID]selectedCopy, policyName string) {
	for uid, found := range copies {
		entry := selected[uid]
		if entry == nil {
			entry = &selectedCopy{snapshot: found.snapshot, contentName: found.contentName}
			selected[uid] = entry
		} else if compareNamespacedName(found.snapshot, entry.snapshot) < 0 {
			entry.snapshot = found.snapshot
		}
		// Policies are visited in name order, so the names stay sorted.
		if len(entry.policies) < snapshotv1alpha1.NodeCacheMaxPolicies {
			entry.policies = append(entry.policies, policyName)
		} else {
			entry.unlistedPolicies++
		}
	}
}

// policyCopies returns the copies that one policy selects, by content UID.
func policyCopies(
	policy *snapshotv1alpha1.SnapshotCachePolicy,
	snapshots []snapshotv1alpha1.PodSnapshot,
	usable map[string]types.UID,
) map[types.UID]selectedCopy {
	copies := map[types.UID]selectedCopy{}
	for i := range snapshots {
		snapshot := &snapshots[i]
		if snapshot.Status.BoundPodSnapshotContentName == nil {
			continue
		}
		contentName := *snapshot.Status.BoundPodSnapshotContentName
		uid, ok := usable[contentName]
		if !ok || !policySelectsSnapshot(policy, snapshot) {
			continue
		}
		key := types.NamespacedName{Namespace: snapshot.Namespace, Name: snapshot.Name}
		if found, ok := copies[uid]; ok && compareNamespacedName(found.snapshot, key) <= 0 {
			continue
		}
		copies[uid] = selectedCopy{snapshot: key, contentName: contentName}
	}
	return copies
}

func policySelectsSnapshot(policy *snapshotv1alpha1.SnapshotCachePolicy, snapshot *snapshotv1alpha1.PodSnapshot) bool {
	for i := range policy.Spec.Snapshots {
		entry := &policy.Spec.Snapshots[i]
		if entry.Namespace != snapshot.Namespace {
			continue
		}
		if entry.Name != "" && entry.Name != snapshot.Name {
			continue
		}
		matches := true
		for key, value := range entry.Selector {
			actual, present := snapshot.Labels[key]
			if !present || actual != value {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

func buildNodeCacheSelection(selected map[types.UID]*selectedCopy) snapshotv1alpha1.SnapshotNodeCacheSpec {
	var entries []snapshotv1alpha1.NodeCacheSnapshot
	for uid, found := range selected {
		entry := snapshotv1alpha1.NodeCacheSnapshot{
			Namespace:           found.snapshot.Namespace,
			Name:                found.snapshot.Name,
			ContentUID:          string(uid),
			ContentName:         found.contentName,
			Policies:            found.policies,
			UnlistedPolicyCount: found.unlistedPolicies,
		}
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b snapshotv1alpha1.NodeCacheSnapshot) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.ContentUID, b.ContentUID))
	})
	selection := snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: entries}
	if extra := len(entries) - snapshotv1alpha1.NodeCacheMaxSnapshots; extra > 0 {
		selection.Snapshots = entries[:snapshotv1alpha1.NodeCacheMaxSnapshots]
		selection.UnlistedSnapshotCount = int32(extra)
	}
	return selection
}

func compareNamespacedName(a, b types.NamespacedName) int {
	return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}
