// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// Several snapshot names can refer to the same content. Keep the first name.
type selectedSnapshot struct {
	snapshot    types.NamespacedName
	contentName string
	artifactUID string
}

// preparedPolicy is a policy with its selector compiled and its snapshots resolved.
type preparedPolicy struct {
	name      string
	selector  labels.Selector
	snapshots map[types.UID]selectedSnapshot
}

// policiesForNodes returns the policies that select at least one of the nodes.
func policiesForNodes(policies []snapshotv1alpha1.SnapshotCachePolicy, nodes []corev1.Node) []snapshotv1alpha1.SnapshotCachePolicy {
	var matching []snapshotv1alpha1.SnapshotCachePolicy
	for i := range policies {
		selector := labels.ValidatedSetSelector(policies[i].Spec.NodeSelector)
		for j := range nodes {
			if selector.Matches(labels.Set(nodes[j].Labels)) {
				matching = append(matching, policies[i])
				break
			}
		}
	}
	return matching
}

// Imported content stores its original source UID in its only artifact handle.
// Leave the UID unresolved on malformed metadata so selection can protect an existing copy.
func nodeCacheArtifactUID(content *snapshotv1alpha1.PodSnapshotContent) string {
	if !content.IsImported() {
		return string(content.UID)
	}
	storage := content.Status.Storage
	if storage == nil || len(storage.Artifacts) != 1 {
		return ""
	}
	published := storage.Artifacts[0]
	uid, container, err := artifact.ParseHandle(published.ArtifactHandle)
	if err != nil || container != published.ContainerName || len(uid) > snapshotv1alpha1.NodeCacheMaxArtifactUIDLength {
		return ""
	}
	return uid
}

type cacheContent struct {
	uid         types.UID
	artifactUID string
}

// Match snapshots once per policy and reuse the result across nodes.
func preparePolicies(
	policies []snapshotv1alpha1.SnapshotCachePolicy,
	snapshots []snapshotv1alpha1.PodSnapshot, contents []snapshotv1alpha1.PodSnapshotContent,
) []preparedPolicy {
	usable := make(map[string]cacheContent, len(contents))
	for i := range contents {
		content := &contents[i]
		if content.DeletionTimestamp.IsZero() && snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
			usable[content.Name] = cacheContent{uid: content.UID, artifactUID: nodeCacheArtifactUID(content)}
		}
	}

	prepared := make([]preparedPolicy, len(policies))
	for i := range policies {
		policy := &policies[i]
		prepared[i] = preparedPolicy{
			name:      policy.Name,
			selector:  labels.ValidatedSetSelector(policy.Spec.NodeSelector),
			snapshots: selectPolicySnapshots(policy, snapshots, usable),
		}
	}
	// Record policy names in order, even when the list is capped.
	slices.SortFunc(prepared, func(a, b preparedPolicy) int { return cmp.Compare(a.name, b.name) })
	return prepared
}

// A nil spec means no policy selects the node. An empty spec still needs a cache.
func selectNodeSnapshots(node *corev1.Node, policies []preparedPolicy, current *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.SnapshotNodeCacheSpec {
	if node == nil {
		return nil
	}
	var spec *snapshotv1alpha1.SnapshotNodeCacheSpec
	var indices map[types.UID]int
	for _, policy := range policies {
		if !policy.selector.Matches(labels.Set(node.Labels)) {
			continue
		}
		if spec == nil {
			spec = &snapshotv1alpha1.SnapshotNodeCacheSpec{}
			indices = make(map[types.UID]int, len(policy.snapshots))
			if len(policy.snapshots) > 0 {
				spec.Snapshots = make([]snapshotv1alpha1.NodeCacheSnapshot, 0, len(policy.snapshots))
			}
		}
		for uid, found := range policy.snapshots {
			index, exists := indices[uid]
			if !exists {
				index = len(spec.Snapshots)
				indices[uid] = index
				spec.Snapshots = append(spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{ContentUID: string(uid), ArtifactUID: found.artifactUID})
			}
			entry := &spec.Snapshots[index]
			if !exists || compareNamespacedName(found.snapshot, types.NamespacedName{Namespace: entry.Namespace, Name: entry.Name}) < 0 {
				entry.Namespace, entry.Name, entry.ContentName = found.snapshot.Namespace, found.snapshot.Name, found.contentName
			}
			if len(entry.Policies) < snapshotv1alpha1.NodeCacheMaxPolicies {
				entry.Policies = append(entry.Policies, policy.name)
			} else {
				entry.UnlistedPolicyCount++
			}
		}
	}
	if spec != nil {
		// Only copies with a known source count toward the per-node limit.
		retainKnownSources(spec, current)
		sortAndLimitSnapshots(spec)
	}
	return spec
}

// selectPolicySnapshots returns the usable contents that the policy selects, by content UID.
// If several snapshots share a content, it keeps the first name.
func selectPolicySnapshots(
	policy *snapshotv1alpha1.SnapshotCachePolicy,
	snapshots []snapshotv1alpha1.PodSnapshot,
	usable map[string]cacheContent,
) map[types.UID]selectedSnapshot {
	selected := map[types.UID]selectedSnapshot{}
	for i := range snapshots {
		snapshot := &snapshots[i]
		if snapshot.Status.BoundPodSnapshotContentName == nil {
			continue
		}
		contentName := *snapshot.Status.BoundPodSnapshotContentName
		content, ok := usable[contentName]
		if !ok || !policySelectsSnapshot(policy, snapshot) {
			continue
		}
		uid := content.uid
		key := types.NamespacedName{Namespace: snapshot.Namespace, Name: snapshot.Name}
		if found, ok := selected[uid]; ok && compareNamespacedName(found.snapshot, key) <= 0 {
			continue
		}
		selected[uid] = selectedSnapshot{snapshot: key, contentName: contentName, artifactUID: content.artifactUID}
	}
	return selected
}

// Keep the last known source UID while a selected import has an invalid handle.
// Unknown new copies wait for a valid handle. Other selections can still change.
func retainKnownSources(desired *snapshotv1alpha1.SnapshotNodeCacheSpec, current *snapshotv1alpha1.SnapshotNodeCache) {
	type identity struct{ uid, name string }
	var known map[identity]string
	entries := desired.Snapshots[:0]
	for _, entry := range desired.Snapshots {
		if entry.ArtifactUID == "" {
			// Index the previous selection only when an import needs it.
			if known == nil && current != nil {
				known = make(map[identity]string, len(current.Spec.Snapshots))
				for _, old := range current.Spec.Snapshots {
					known[identity{old.ContentUID, old.ContentName}] = old.ArtifactUID
				}
			}
			entry.ArtifactUID = known[identity{entry.ContentUID, entry.ContentName}]
			if entry.ArtifactUID == "" {
				continue
			}
		}
		entries = append(entries, entry)
	}
	desired.Snapshots = entries
}

// policySelectsSnapshot reports whether an entry of the policy matches the namespace, name
// and labels of the snapshot.
func policySelectsSnapshot(policy *snapshotv1alpha1.SnapshotCachePolicy, snapshot *snapshotv1alpha1.PodSnapshot) bool {
	for i := range policy.Spec.Snapshots {
		entry := &policy.Spec.Snapshots[i]
		if entry.Namespace != snapshot.Namespace {
			continue
		}
		if entry.Name != "" && entry.Name != snapshot.Name {
			continue
		}
		if labels.ValidatedSetSelector(entry.Selector).Matches(labels.Set(snapshot.Labels)) {
			return true
		}
	}
	return false
}

// sortAndLimitSnapshots sorts the entries by name and keeps the first NodeCacheMaxSnapshots.
// It counts the rest in UnlistedSnapshotCount.
func sortAndLimitSnapshots(spec *snapshotv1alpha1.SnapshotNodeCacheSpec) {
	entries := spec.Snapshots
	slices.SortFunc(entries, func(a, b snapshotv1alpha1.NodeCacheSnapshot) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.ContentUID, b.ContentUID))
	})

	if extra := len(entries) - snapshotv1alpha1.NodeCacheMaxSnapshots; extra > 0 {
		spec.Snapshots = entries[:snapshotv1alpha1.NodeCacheMaxSnapshots]
		spec.UnlistedSnapshotCount = int32(extra)
	}
}

func compareNamespacedName(a, b types.NamespacedName) int {
	return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}
