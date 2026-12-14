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
	pod             *corev1.Pod
	entry           snapshotv1alpha1.PodGroupRestorePod
	candidate       bool
	artifactMissing bool
	contractErr     error
}

func (p restorePodObservation) needsClaim() bool {
	return p.candidate && !p.entry.Claimed && len(p.entry.ContainerMappings) == 1 && p.contractErr == nil
}

// restorePodsObservation contains the observations used to derive registration status.
type restorePodsObservation struct {
	source       restoreSource
	pods         []restorePodObservation
	limitReached bool
}

// podRecords returns the observed records in registration order.
func (o restorePodsObservation) podRecords() []snapshotv1alpha1.PodGroupRestorePod {
	var records []snapshotv1alpha1.PodGroupRestorePod
	for _, pod := range o.pods {
		records = append(records, pod.entry)
	}
	return records
}

// restoreIdentitiesAfterReadError preserves saved records and adds only the
// identities that were verified before a registration read failed.
func restoreIdentitiesAfterReadError(previous []snapshotv1alpha1.PodGroupRestorePod, observed restorePodsObservation) []snapshotv1alpha1.PodGroupRestorePod {
	records := slices.Clone(previous)
	savedUIDs := make(map[types.UID]struct{}, len(previous))
	for _, entry := range previous {
		savedUIDs[entry.UID] = struct{}{}
	}
	for _, pod := range observed.pods {
		if len(records) == maxRestorePods {
			break
		}
		entry := pod.entry
		if _, saved := savedUIDs[entry.UID]; saved {
			continue
		}
		entry.ContainerMappings = nil
		records = append(records, entry)
	}
	return records
}

// restoreRegistrationNeedsConfirmation finds the writes that rest on the
// snapshot's current identity. Saved mappings and observations of existing
// claims do not require a confirmation.
func restoreRegistrationNeedsConfirmation(previous []snapshotv1alpha1.PodGroupRestorePod, observed restorePodsObservation) bool {
	mapped := make(map[types.UID]struct{}, len(previous))
	for _, entry := range previous {
		if len(entry.ContainerMappings) != 0 {
			mapped[entry.UID] = struct{}{}
		}
	}
	for _, pod := range observed.pods {
		_, alreadyMapped := mapped[pod.entry.UID]
		if pod.needsClaim() || (!alreadyMapped && len(pod.entry.ContainerMappings) != 0) {
			return true
		}
	}
	return false
}

// restoreSource is the expected snapshot and its bound content, when available.
type restoreSource struct {
	snapshot *snapshotv1alpha1.PodGroupSnapshot
	content  *snapshotv1alpha1.PodGroupSnapshotContent
	bindings map[string]snapshotv1alpha1.ObjectIdentity
}

// resolveRestoreSnapshot looks up the snapshot incarnation from the cache.
func resolveRestoreSnapshot(
	ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore,
) (*snapshotv1alpha1.PodGroupSnapshot, error) {
	snapshot, err := readRestoreSnapshot(ctx, reader, restore)
	if snapshot == nil || snapshot.UID != restore.Spec.SnapshotRef.UID || !snapshot.DeletionTimestamp.IsZero() {
		return nil, err
	}
	return snapshot, nil
}

// readRestoreSnapshot preserves the observed identity and deletion state for
// callers deciding whether it can still supply an existing restore.
func readRestoreSnapshot(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore) (*snapshotv1alpha1.PodGroupSnapshot, error) {
	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	key := client.ObjectKey{Namespace: restore.Namespace, Name: restore.Spec.SnapshotRef.Name}
	if err := reader.Get(ctx, key, snapshot); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return snapshot, nil
}

// resolveRestoreSource reads the bound record from the cache. The source still
// carries the snapshot if the record lookup fails.
func resolveRestoreSource(
	ctx context.Context, reader client.Reader, snapshot *snapshotv1alpha1.PodGroupSnapshot,
) (restoreSource, error) {
	source := restoreSource{snapshot: snapshot}
	if snapshot == nil || snapshot.Status.BoundGroupContentRef == nil {
		return source, nil
	}
	content, err := resolveGroupContentName(ctx, reader, snapshot)
	if err != nil || content == nil || !groupContentIsOurs(snapshot, content) {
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

// listRestoreCandidates uses the attempt's selector. Candidate resolution
// separately checks the whole group key.
func listRestoreCandidates(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, extra ...client.ListOption) ([]corev1.Pod, error) {
	var candidates corev1.PodList
	options := []client.ListOption{
		client.InNamespace(restore.Namespace), client.MatchingLabels(restore.Spec.Selector.MatchLabels),
	}
	if err := reader.List(ctx, &candidates, append(options, extra...)...); err != nil {
		return nil, err
	}
	slices.SortFunc(candidates.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return candidates.Items, nil
}

// resolveRestorePods observes late registrations independently of the fixed members.
func (r *PodGroupRestoreReconciler) resolveRestorePods(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) (restorePodsObservation, error) {
	candidates, err := listRestoreCandidates(ctx, r.Client, restore,
		client.MatchingFields{podGroupRestoreSourceField: restore.Spec.SnapshotRef.Name})
	if err != nil {
		return restorePodsObservation{}, err
	}
	if !restoreRegistrationNeedsSource(restore, candidates) {
		return r.resolveRecordedRestorePods(ctx, restore)
	}
	snapshot, err := resolveRestoreSnapshot(ctx, r.Client, restore)
	if err != nil {
		return restorePodsObservation{}, err
	}
	return r.resolveRestoreRegistrations(ctx, restore, snapshot, candidates)
}

// resolveRestoreRegistrations confirms each Pod's identity before recording it
// for the first time or removing its saved entry.
func (r *PodGroupRestoreReconciler) resolveRestoreRegistrations(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
	snapshot *snapshotv1alpha1.PodGroupSnapshot, candidates []corev1.Pod,
) (restorePodsObservation, error) {
	source, sourceErr := resolveRestoreSource(ctx, r.Client, snapshot)
	out := restorePodsObservation{source: source}

	// Handle saved identities first so new Pods cannot displace them at the cap.
	byName := make(map[string]*corev1.Pod, len(candidates))
	for i := range candidates {
		pod := &candidates[i]
		byName[pod.Name] = pod
	}
	errs := []error{sourceErr}
	for _, entry := range restore.Status.Pods {
		pod, err := r.resolveRecordedPod(ctx, restore.Namespace, entry, byName[entry.Name])
		if err != nil {
			errs = append(errs, err)
			out.pods = append(out.pods, restorePodObservation{entry: entry})
		} else if pod != nil {
			observed, err := resolveRestorePod(ctx, r.Client, restore, source, pod, entry)
			errs = append(errs, err)
			out.pods = append(out.pods, observed)
		}
		if candidate := byName[entry.Name]; candidate != nil && candidate.UID == entry.UID {
			delete(byName, entry.Name)
		}
	}

	// Keep verified identities even when artifact reads cannot supply a mapping.
	for i := range candidates {
		pod := &candidates[i]
		if byName[pod.Name] == nil {
			continue
		}
		if _, ok := restorePodDeclaration(pod, restore, source); !ok {
			continue
		}
		if len(out.pods) >= maxRestorePods {
			out.limitReached = true
			break
		}
		key := client.ObjectKeyFromObject(pod)
		live, err := confirmRestorePodUID(ctx, r.NonCacheReadClient, key, pod.UID)
		if err != nil {
			errs = append(errs, fmt.Errorf("confirm new restore Pod %s: %w", key, err))
			continue
		}
		if live == nil {
			continue
		}
		observed, err := resolveRestorePod(ctx, r.Client, restore, source, live, snapshotv1alpha1.PodGroupRestorePod{})
		errs = append(errs, err)
		if observed.entry.UID != "" {
			out.pods = append(out.pods, observed)
		}
	}
	return out, errors.Join(errs...)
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

// resolveRecordedRestorePods keeps the registered identities that still
// exist, even after an attempt stops taking new registrations.
func (r *PodGroupRestoreReconciler) resolveRecordedRestorePods(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
) (restorePodsObservation, error) {
	var out restorePodsObservation
	var errs []error
	for _, entry := range restore.Status.Pods {
		pod, err := r.resolveRecordedPod(ctx, restore.Namespace, entry, nil)
		if err != nil {
			errs = append(errs, err)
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
	return out, errors.Join(errs...)
}

// resolveRecordedPod uses the cache on the steady path. A missing cached
// identity needs confirmation before its saved entry can be removed.
func (r *PodGroupRestoreReconciler) resolveRecordedPod(
	ctx context.Context, namespace string, entry snapshotv1alpha1.PodGroupRestorePod, listed *corev1.Pod,
) (*corev1.Pod, error) {
	if listed != nil && listed.UID == entry.UID {
		return listed, nil
	}
	key := client.ObjectKey{Namespace: namespace, Name: entry.Name}
	if listed == nil {
		cached, err := readRestorePod(ctx, r.Client, key)
		if err != nil {
			return nil, err
		}
		if cached != nil && cached.UID == entry.UID {
			return cached, nil
		}
	}
	return confirmRestorePodUID(ctx, r.NonCacheReadClient, key, entry.UID)
}

// confirmRestorePodUID reads the named Pod and returns it only for the expected UID.
func confirmRestorePodUID(ctx context.Context, reader client.Reader, key client.ObjectKey, uid types.UID) (*corev1.Pod, error) {
	pod, err := readRestorePod(ctx, reader, key)
	if err != nil || pod == nil || pod.UID != uid {
		return nil, err
	}
	return pod, nil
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

// resolveRestorePod validates unsaved mappings and observations of still
// unclaimed Pods. A recorded Pod stays visible even when it stops matching.
func resolveRestorePod(
	ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, source restoreSource,
	pod *corev1.Pod, entry snapshotv1alpha1.PodGroupRestorePod,
) (restorePodObservation, error) {
	out := restorePodObservation{pod: pod, entry: entry}
	claimUID, _, _ := podcontract.RestoreGroupClaimOf(pod.Annotations)
	out.entry.Claimed = claimUID == restore.UID
	declaration, matches := restorePodDeclaration(pod, restore, source)
	out.candidate = matches && (entry.UID == "" || entry.MemberID == declaration.MemberID)
	if !out.candidate || (entry.UID != "" && out.entry.Claimed && len(entry.ContainerMappings) != 0) {
		return out, nil
	}
	if entry.UID != "" && len(entry.ContainerMappings) == 0 && source.bindings[entry.MemberID].UID == "" {
		// A recorded Pod without a bound artifact cannot be validated yet.
		if source.hasMember(entry.MemberID) {
			out.artifactMissing = true
		}
		return out, nil
	}
	if entry.UID == "" {
		out.entry.Name, out.entry.UID, out.entry.MemberID = pod.Name, pod.UID, declaration.MemberID
	}
	if len(entry.ContainerMappings) != 0 {
		out.contractErr = podcontract.ValidateGroupTarget(pod, podcontract.ContainerMapping(entry.ContainerMappings[0]))
		return out, nil
	}

	if !source.hasMember(out.entry.MemberID) {
		return out, nil
	}
	captured, err := resolveCapturedContainer(ctx, reader, source, out.entry.MemberID)
	if err != nil {
		return out, err
	}
	if captured == "" {
		out.artifactMissing = true
		return out, nil
	}
	mapping, err := podcontract.ResolveGroupRestoreMapping(pod.Annotations, captured)
	if err != nil {
		out.contractErr = err
		return out, nil
	}
	out.contractErr = podcontract.ValidateGroupTarget(pod, mapping)
	if out.contractErr == nil {
		out.entry.ContainerMappings = []snapshotv1alpha1.PodGroupRestoreContainerMapping{snapshotv1alpha1.PodGroupRestoreContainerMapping(mapping)}
	}
	return out, nil
}

// resolveCapturedContainer reads the member content by its bound identity. An absent
// or replaced artifact cannot supply a mapping.
func resolveCapturedContainer(
	ctx context.Context, reader client.Reader, source restoreSource, memberID string,
) (string, error) {
	binding := source.bindings[memberID]
	if binding.UID == "" {
		return "", nil
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := reader.Get(ctx, client.ObjectKey{Name: binding.Name}, content); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	membership := content.Spec.PodGroup
	if content.UID != binding.UID || membership == nil || membership.Name != source.content.Name ||
		membership.UID != source.content.UID || membership.MemberID != memberID {
		return "", nil
	}
	// The API allows podGroup only on content with a source, so a member has
	// one. Content without a source does not pass the check above.
	containers := content.Spec.Source.PodRef.Containers
	if len(containers) != 1 {
		return "", nil
	}
	return containers[0], nil
}

// renderClaim builds the Pod patch target from the validated mapping.
func renderClaim(restore *snapshotv1alpha1.PodGroupRestore, observed restorePodObservation) (*corev1.Pod, error) {
	return podcontract.ClaimGroupTarget(observed.pod, restore.UID, podcontract.ContainerMapping(observed.entry.ContainerMappings[0]))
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
