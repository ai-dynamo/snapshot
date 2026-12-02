// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// maxRestorePods is the API's limit on registered Pods, including duplicates.
const maxRestorePods = 512

// restorePodObservation holds a Pod's record and any proposed claim.
// The Pod is absent when its recorded identity could not be verified.
type restorePodObservation struct {
	pod       *corev1.Pod
	entry     snapshotv1alpha1.PodGroupRestorePod
	candidate bool
	blocker   *podGroupCause
	claim     *corev1.Pod
}

// restorePodsObservation contains the observations used to derive registration status.
type restorePodsObservation struct {
	source       restoreSource
	pods         []restorePodObservation
	limitReached bool

	// With incompleteErr set, the pass can still record verified identities and
	// outcomes. New mappings, claims, formation, and cleanup wait for a
	// successful pass. The reconcile returns the error after recording status.
	incompleteErr error
}

// podRecords returns the observed identities. An incomplete observation
// keeps saved entries and defers new mappings until a clean reconcile.
func (o restorePodsObservation) podRecords(previous []snapshotv1alpha1.PodGroupRestorePod) []snapshotv1alpha1.PodGroupRestorePod {
	var saved map[types.UID]snapshotv1alpha1.PodGroupRestorePod
	if o.incompleteErr != nil {
		saved = make(map[types.UID]snapshotv1alpha1.PodGroupRestorePod, len(previous))
		for _, entry := range previous {
			saved[entry.UID] = entry
		}
	}
	var records []snapshotv1alpha1.PodGroupRestorePod
	for _, pod := range o.pods {
		entry := pod.entry
		if o.incompleteErr != nil {
			if old, ok := saved[entry.UID]; ok {
				entry = old
			} else {
				entry.ContainerMappings = nil
			}
		}
		records = append(records, entry)
	}
	return records
}

// restoreSource is the expected snapshot and its bound content, when available.
type restoreSource struct {
	snapshot *snapshotv1alpha1.PodGroupSnapshot
	content  *snapshotv1alpha1.PodGroupSnapshotContent
	bindings map[string]snapshotv1alpha1.ObjectIdentity
	live     bool
}

// readRestoreSource reads the snapshot and its bound record by their UIDs.
// If reading the content fails, the returned source still has the snapshot.
func readRestoreSource(
	ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore,
) (restoreSource, error) {
	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	key := client.ObjectKey{Namespace: restore.Namespace, Name: restore.Spec.SnapshotRef.Name}
	if err := reader.Get(ctx, key, snapshot); err != nil {
		return restoreSource{}, client.IgnoreNotFound(err)
	}
	if snapshot.UID != restore.Spec.SnapshotRef.UID || !snapshot.DeletionTimestamp.IsZero() {
		return restoreSource{}, nil
	}
	source := restoreSource{snapshot: snapshot}
	if snapshot.Status.BoundGroupContentRef == nil {
		return source, nil
	}
	content, err := readGroupContent(ctx, reader, snapshot)
	if err != nil || content == nil {
		return source, err
	}
	source.content = content
	source.bindings = podGroupContentBindings(content.Status.Members)
	return source, nil
}

// hasMember checks the record's declared membership before resolving a mapping.
func (s restoreSource) hasMember(id string) bool {
	return s.content != nil && slices.ContainsFunc(s.content.Spec.Members, func(m snapshotv1alpha1.PodGroupSnapshotContentMember) bool {
		return m.ID == id
	})
}

// observePods keeps each recorded UID until the API server confirms it is
// gone. The cache index limits ordinary discovery to declared Pods. The live
// pass also discovers new Pods through the API server before fixing membership.
// Mapping errors still allow the pass to observe Pod identities.
func (r *PodGroupRestoreReconciler) observePods(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, confirm bool,
) (restorePodsObservation, error) {
	var out restorePodsObservation
	var reader client.Reader = r.Client
	options := []client.ListOption{
		client.InNamespace(restore.Namespace), client.MatchingLabels(restore.Spec.Selector.MatchLabels),
	}
	if confirm {
		reader = r.NonCacheReadClient
	} else {
		options = append(options, client.MatchingFields{podGroupRestoreSourceField: restore.Spec.SnapshotRef.Name})
	}
	var candidates corev1.PodList
	if err := reader.List(ctx, &candidates, options...); err != nil {
		return out, err
	}
	if restore.Status.FormedTime != nil && !restoreRegistrationNeedsSource(restore, candidates.Items) {
		return r.observeRecordedRestorePods(ctx, restore), nil
	}
	source, err := readRestoreSource(ctx, reader, restore)
	source.live = confirm
	// The snapshot and its content have different watches. A Ready snapshot
	// can reach the cache before its content or bindings.
	if err == nil && !confirm && source.snapshot != nil &&
		meta.IsStatusConditionTrue(source.snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) &&
		(source.content == nil || len(source.bindings) < len(source.content.Spec.Members)) {
		source, err = readRestoreSource(ctx, r.NonCacheReadClient, restore)
		source.live = true
	}
	// A snapshot read error prevents cancellation or expiry decisions
	// before formation. Content reads only affect registration.
	if err != nil && source.snapshot == nil && restore.Status.FormedTime == nil {
		return out, err
	}
	out.source, out.incompleteErr = source, err
	slices.SortFunc(candidates.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	byName := make(map[string]*corev1.Pod, len(candidates.Items))
	for i := range candidates.Items {
		pod := &candidates.Items[i]
		byName[pod.Name] = pod
	}

	for _, entry := range restore.Status.Pods {
		pod, live, err := r.recordedPod(ctx, restore.Namespace, entry, byName[entry.Name], confirm)
		if err != nil {
			out.incompleteErr = errors.Join(out.incompleteErr, err)
			out.pods = append(out.pods, restorePodObservation{entry: entry})
			continue
		}
		if pod == nil {
			continue
		}
		observed, err := r.observeRestorePod(ctx, restore, &out.source, pod, live, entry)
		if err != nil {
			out.incompleteErr = errors.Join(out.incompleteErr, err)
		}
		if observed.entry.UID != "" {
			out.pods = append(out.pods, observed)
		}
		if candidate := byName[entry.Name]; candidate != nil && candidate.UID == entry.UID {
			delete(byName, entry.Name)
		}
	}
	for i := range candidates.Items {
		pod := &candidates.Items[i]
		if byName[pod.Name] == nil {
			continue
		}
		if len(out.pods) >= maxRestorePods {
			if _, ok := restorePodDeclaration(pod, restore, out.source); ok {
				out.limitReached = true
				break
			}
			continue
		}
		observed, err := r.observeRestorePod(ctx, restore, &out.source, pod, confirm, snapshotv1alpha1.PodGroupRestorePod{})
		if err != nil {
			out.incompleteErr = errors.Join(out.incompleteErr, err)
		}
		if observed.entry.UID != "" {
			out.pods = append(out.pods, observed)
		}
	}
	return out, nil
}

// restoreRegistrationNeedsSource checks whether a candidate still needs to
// be recorded or claimed. Existing claims need no lookup of their snapshot.
func restoreRegistrationNeedsSource(restore *snapshotv1alpha1.PodGroupRestore, candidates []corev1.Pod) bool {
	recorded := make(map[types.UID]bool, len(restore.Status.Pods))
	for _, entry := range restore.Status.Pods {
		recorded[entry.UID] = len(entry.ContainerMappings) != 0
	}
	for i := range candidates {
		pod := &candidates[i]
		uid, claimed, err := podcontract.RestoreGroupClaimOf(pod.Annotations)
		if pod.DeletionTimestamp.IsZero() && err == nil && (!claimed || uid == restore.UID) &&
			(!recorded[pod.UID] || !claimed) {
			return true
		}
	}
	return false
}

// observeRecordedRestorePods keeps the registered identities that still
// exist, even after an attempt stops taking new registrations.
func (r *PodGroupRestoreReconciler) observeRecordedRestorePods(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
) restorePodsObservation {
	var out restorePodsObservation
	for _, entry := range restore.Status.Pods {
		pod, _, err := r.recordedPod(ctx, restore.Namespace, entry, nil, false)
		if err != nil {
			out.incompleteErr = errors.Join(out.incompleteErr, err)
			out.pods = append(out.pods, restorePodObservation{entry: entry})
			continue
		}
		if pod != nil {
			if restoreAcceptsPods(restore) {
				uid, _, _ := podcontract.RestoreGroupClaimOf(pod.Annotations)
				entry.Claimed = uid == restore.UID
			}
			out.pods = append(out.pods, restorePodObservation{pod: pod, entry: entry})
		}
	}
	return out
}

// recordedPod returns the recorded UID. A listed Pod comes from the live list
// during confirmation. If it is absent or has another UID, look up the exact name.
func (r *PodGroupRestoreReconciler) recordedPod(
	ctx context.Context, namespace string, entry snapshotv1alpha1.PodGroupRestorePod, listed *corev1.Pod, confirm bool,
) (*corev1.Pod, bool, error) {
	if listed != nil && listed.UID == entry.UID {
		return listed, confirm, nil
	}
	key := client.ObjectKey{Namespace: namespace, Name: entry.Name}
	if !confirm && listed == nil {
		cached, err := readRestorePod(ctx, r.Client, key)
		if err != nil {
			return nil, false, err
		}
		if cached != nil && cached.UID == entry.UID {
			return cached, false, nil
		}
	}
	live, err := readRestorePod(ctx, r.NonCacheReadClient, key)
	if err != nil || live == nil || live.UID != entry.UID {
		return nil, true, err
	}
	return live, true, nil
}

// readRestorePod returns nil when the named Pod is absent.
func readRestorePod(ctx context.Context, reader client.Reader, key client.ObjectKey) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, key, pod); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return pod, nil
}

// restorePodDeclaration enforces the exact key and the expected snapshot UID.
// A terminating Pod or a Pod claimed by another attempt cannot join.
func restorePodDeclaration(
	pod *corev1.Pod, restore *snapshotv1alpha1.PodGroupRestore, source restoreSource,
) (podcontract.GroupRestoreDeclaration, bool) {
	if source.snapshot == nil || pod.Namespace != restore.Namespace || !pod.DeletionTimestamp.IsZero() {
		return podcontract.GroupRestoreDeclaration{}, false
	}
	declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err != nil || declaration.SnapshotName != restore.Spec.SnapshotRef.Name ||
		!maps.Equal(declaration.MatchLabels, restore.Spec.Selector.MatchLabels) {
		return podcontract.GroupRestoreDeclaration{}, false
	}
	claim, claimed, err := podcontract.RestoreGroupClaimOf(pod.Annotations)
	return declaration, err == nil && (!claimed || claim == restore.UID)
}

// observeRestorePod resolves only unsaved mappings and prepares claims from
// live Pods. A recorded Pod stays visible even when it stops matching.
func (r *PodGroupRestoreReconciler) observeRestorePod(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, source *restoreSource,
	pod *corev1.Pod, isLive bool, entry snapshotv1alpha1.PodGroupRestorePod,
) (restorePodObservation, error) {
	out := restorePodObservation{pod: pod, entry: entry}
	claimUID, _, _ := podcontract.RestoreGroupClaimOf(pod.Annotations)
	out.entry.Claimed = claimUID == restore.UID
	declaration, matches := restorePodDeclaration(pod, restore, *source)
	out.candidate = matches && (entry.UID == "" || entry.MemberID == declaration.MemberID)
	if !out.candidate || (entry.UID != "" && out.entry.Claimed && len(entry.ContainerMappings) != 0) {
		return out, nil
	}
	if entry.UID != "" && len(entry.ContainerMappings) == 0 && source.bindings[entry.MemberID].UID == "" {
		// A recorded Pod without a bound artifact cannot be validated yet.
		if source.hasMember(entry.MemberID) {
			out.blocker = artifactBlocker(entry.MemberID)
		}
		return out, nil
	}
	if !isLive {
		live, err := readRestorePod(ctx, r.NonCacheReadClient, client.ObjectKeyFromObject(pod))
		if err != nil {
			return out, err
		}
		if live == nil || live.UID != pod.UID {
			return restorePodObservation{}, nil
		}
		pod = live
	}
	var contentErr error
	if !source.live {
		live, err := readRestoreSource(ctx, r.NonCacheReadClient, restore)
		if err != nil && live.snapshot == nil {
			return out, err
		}
		live.live = true
		*source = live
		contentErr = err
	}
	declaration, matches = restorePodDeclaration(pod, restore, *source)
	claimUID, _, _ = podcontract.RestoreGroupClaimOf(pod.Annotations)
	out.pod, out.entry.Claimed = pod, claimUID == restore.UID
	out.candidate = matches && (entry.UID == "" || entry.MemberID == declaration.MemberID)
	if !out.candidate {
		return out, contentErr
	}
	if entry.UID == "" {
		out.entry.Name, out.entry.UID, out.entry.MemberID = pod.Name, pod.UID, declaration.MemberID
	}
	if contentErr != nil {
		return out, contentErr
	}
	if len(entry.ContainerMappings) != 0 {
		r.prepareClaim(restore, &out, podcontract.ContainerMapping(entry.ContainerMappings[0]))
		return out, nil
	}

	if !source.hasMember(out.entry.MemberID) {
		return out, nil
	}
	captured, err := r.capturedContainer(ctx, *source, out.entry.MemberID)
	if err != nil {
		return out, err
	}
	if captured == "" {
		out.blocker = artifactBlocker(out.entry.MemberID)
		return out, nil
	}
	mapping, err := podcontract.ResolveGroupRestoreMapping(pod.Annotations, captured)
	if err != nil {
		out.blocker = contractBlocker(pod, err)
		return out, nil
	}
	r.prepareClaim(restore, &out, mapping)
	if out.blocker == nil {
		out.entry.ContainerMappings = []snapshotv1alpha1.PodGroupRestoreContainerMapping{snapshotv1alpha1.PodGroupRestoreContainerMapping(mapping)}
	}
	return out, nil
}

// capturedContainer reads the member content by its bound identity. An absent
// or replaced artifact cannot supply a mapping.
func (r *PodGroupRestoreReconciler) capturedContainer(
	ctx context.Context, source restoreSource, memberID string,
) (string, error) {
	binding := source.bindings[memberID]
	if binding.UID == "" {
		return "", nil
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: binding.Name}, content); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	membership := content.Spec.PodGroup
	containers := content.Spec.Source.PodRef.Containers
	if content.UID != binding.UID || membership == nil || membership.Name != source.content.Name ||
		membership.UID != source.content.UID || membership.MemberID != memberID || len(containers) != 1 {
		return "", nil
	}
	return containers[0], nil
}

// prepareClaim validates the full destination. ClaimGroupTarget validates the
// same contract for an unclaimed Pod and returns its patch object.
func (r *PodGroupRestoreReconciler) prepareClaim(
	restore *snapshotv1alpha1.PodGroupRestore, out *restorePodObservation, mapping podcontract.ContainerMapping,
) {
	if out.entry.Claimed {
		if err := podcontract.ValidateGroupTarget(out.pod, mapping); err != nil {
			out.blocker = contractBlocker(out.pod, err)
		}
		return
	}
	claimed, err := podcontract.ClaimGroupTarget(out.pod, restore.UID, mapping)
	if err != nil {
		out.blocker = contractBlocker(out.pod, err)
		return
	}
	out.claim = claimed
}

// contractBlocker names the Pod whose contract needs correction.
func contractBlocker(pod *corev1.Pod, err error) *podGroupCause {
	return &podGroupCause{snapshotv1alpha1.PodGroupReasonPodContractInvalid, fmt.Sprintf("Pod %q: %v", pod.Name, err)}
}

// artifactBlocker names the member whose content cannot supply a mapping.
func artifactBlocker(id string) *podGroupCause {
	return &podGroupCause{snapshotv1alpha1.PodGroupReasonSnapshotNotReady,
		fmt.Sprintf("waiting for the bound PodSnapshotContent of member %q", id)}
}
