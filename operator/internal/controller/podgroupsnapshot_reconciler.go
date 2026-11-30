// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshots,verbs=create;get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=podsnapshotcontents,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// PodGroupSnapshotReconciler reconciles a PodGroupSnapshot: it admits the
// group, creates one owned PodSnapshot per member, and aggregates what the
// members report into the group's status.
//
// The reconciler refuses a bad group before creating member work, then records
// what the members report. Each agent reports on its PodSnapshotContent, and
// the PodSnapshot controller mirrors that to its PodSnapshot. The coordinator
// reads group status to place and remove sessions and ends an uncommitted
// session when the group reports a failure. After the commit, member reports
// decide the outcome; the coordinator still enforces the deadline.
type PodGroupSnapshotReconciler struct {
	client.Client
	NonCacheReadClient client.Reader
	Recorder           record.EventRecorder
	// AgentNamespace and AgentSelector select the node agent Pods.
	// Admission waits until the agent on each member's node is Ready and
	// supports the group protocol.
	AgentNamespace string
	AgentSelector  labels.Selector
}

// Reconcile observes the record and its members, derives their statuses, and
// records them before acting. Admission creates and records the capture record
// before any member work. Deletion removes the record before releasing the
// group's finalizer.
//
// Every irreversible decision is made from the API server. The reconciler
// observes through the cache first. When the status derived from that would
// make an irreversible change (podGroupSnapshotChangeIsIrreversible), it
// observes again through the API server and derives again from the persisted
// status, never from the first derived one, whose final phases would stick.
// It records only the second pass, and acts on that pass's observation and
// status. This keeps cache lag out of every final decision; it does not make
// the reads and the status write atomic, so a report that lands in between is
// the next reconcile's.
func (r *PodGroupSnapshotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	group := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := r.Get(ctx, req.NamespacedName, group); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !group.DeletionTimestamp.IsZero()
	if deleting && !controllerutil.ContainsFinalizer(group, snapshotv1alpha1.PodGroupInUseFinalizer) {
		return ctrl.Result{}, nil
	}
	if !deleting {
		if added, err := addPodGroupFinalizer(ctx, r.Client, group); err != nil || added {
			return ctrl.Result{}, err
		}
	}

	now := time.Now()
	observed, err := r.observe(ctx, group, now, false)
	if err != nil {
		return ctrl.Result{}, err
	}
	contentStatus := derivePodGroupSnapshotContentStatus(observed, group.Status, now)
	desired := derivePodGroupSnapshotStatus(&group.Spec, observed, contentStatus, group.Status, now)
	if observed.admission.state == podGroupAdmissionPassed ||
		podGroupSnapshotChangeIsIrreversible(observed, &group.Status, &desired) ||
		podGroupContentChangeIsIrreversible(observed.groupContent, contentStatus) {
		if observed, err = r.observe(ctx, group, now, true); err != nil {
			return ctrl.Result{}, err
		}
		contentStatus = derivePodGroupSnapshotContentStatus(observed, group.Status, now)
		desired = derivePodGroupSnapshotStatus(&group.Spec, observed, contentStatus, group.Status, now)
	}
	if observed.admission.state == podGroupAdmissionPassed {
		record, err := r.ensureGroupContent(ctx, group)
		if err != nil {
			return ctrl.Result{}, err
		}
		if record == nil {
			return ctrl.Result{RequeueAfter: podGroupSnapshotRequeue(observed, &desired, now)}, nil
		}
		observed.groupContent = record
		desired.BoundGroupContentName = record.Name
		contentStatus = derivePodGroupSnapshotContentStatus(observed, desired, now)
	}
	if contentStatus != nil {
		if err := r.recordContentStatus(ctx, observed.groupContent, *contentStatus); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.recordStatus(ctx, group, desired); err != nil {
		return ctrl.Result{}, err
	}

	if deleting {
		if podGroupSnapshotReleasable(observed, &group.Status) {
			if err := r.deleteGroupContent(ctx, group); err != nil {
				return ctrl.Result{}, err
			}
			// Garbage collection then deletes the members' PodSnapshots.
			return ctrl.Result{}, removePodGroupFinalizer(ctx, r.Client, group)
		}
	} else if err := r.createMemberPodSnapshots(ctx, group, observed, now); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: podGroupSnapshotRequeue(observed, &group.Status, now)}, nil
}

// observe reads the record and each member's PodSnapshot, content and node.
// It also finds the restores that hold a deleting snapshot. Admission runs
// until the record is bound or member work exists. The live pass confirms
// irreversible decisions through the API server.
func (r *PodGroupSnapshotReconciler) observe(
	ctx context.Context,
	group *snapshotv1alpha1.PodGroupSnapshot,
	now time.Time,
	live bool,
) (podGroupSnapshotObservation, error) {
	var reader client.Reader = r.Client
	if live {
		reader = r.NonCacheReadClient
	}
	observed := podGroupSnapshotObservation{
		members:  make([]podGroupMemberObservation, len(group.Spec.Members)),
		deleting: !group.DeletionTimestamp.IsZero(),
		deadline: group.CreationTimestamp.Add(time.Duration(group.Spec.DeadlineSeconds) * time.Second),
	}
	record, err := readGroupContent(ctx, reader, group)
	if err != nil {
		return podGroupSnapshotObservation{}, err
	}
	observed.groupContent = record
	var bindings map[string]snapshotv1alpha1.ObjectIdentity
	if record != nil {
		bindings = podGroupContentBindings(record.Status.Members)
	}
	memberWorkExists := group.Status.BoundGroupContentName != ""
	previous := make(map[string]*snapshotv1alpha1.PodGroupSnapshotMemberStatus, len(group.Status.Members))
	for i := range group.Status.Members {
		m := &group.Status.Members[i]
		memberWorkExists = memberWorkExists || m.PodSnapshot != nil
		previous[m.ID] = m
	}
	for rank := range group.Spec.Members {
		id := group.Spec.Members[rank].ID
		member, err := r.observeMember(ctx, reader, group, rank, record, bindings[id], previous[id])
		if err != nil {
			return podGroupSnapshotObservation{}, err
		}
		observed.members[rank] = member
		memberWorkExists = memberWorkExists || member.podSnapshot != nil
	}

	if observed.deleting {
		// Only the cache supports the UID index. The API server confirms the
		// hold with a namespace list and the same exact reference check.
		options := []client.ListOption{client.InNamespace(group.Namespace)}
		if !live {
			options = append(options, client.MatchingFields{podGroupRestoreSnapshotUIDField: string(group.UID)})
		}
		var restores snapshotv1alpha1.PodGroupRestoreList
		if err := reader.List(ctx, &restores, options...); err != nil {
			return podGroupSnapshotObservation{}, fmt.Errorf("list PodGroupRestores for PodGroupSnapshot %q: %w", group.Name, err)
		}
		for i := range restores.Items {
			if ref := restores.Items[i].Spec.SnapshotRef; ref.Name == group.Name && ref.UID == group.UID {
				observed.restores = append(observed.restores, restores.Items[i])
			}
		}
	}

	if memberWorkExists || observed.deleting || !now.Before(observed.deadline) ||
		meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed) {
		return observed, nil
	}
	admission, err := r.admit(ctx, reader, group, &observed)
	if err != nil {
		return podGroupSnapshotObservation{}, err
	}
	observed.admission = admission
	return observed, nil
}

// observeMember reads, through reader, one member's PodSnapshot, adopting only
// one that is this group's own (see isMemberPodSnapshot), then its bound
// content and the source Pod's node. previous is the member's status entry, if
// any: an unfinished member whose pinned PodSnapshot reader finds gone, or
// replaced, is observed deleted.
func (r *PodGroupSnapshotReconciler) observeMember(
	ctx context.Context,
	reader client.Reader,
	group *snapshotv1alpha1.PodGroupSnapshot,
	rank int,
	record *snapshotv1alpha1.PodGroupSnapshotContent,
	binding snapshotv1alpha1.ObjectIdentity,
	previous *snapshotv1alpha1.PodGroupSnapshotMemberStatus,
) (podGroupMemberObservation, error) {
	var observed podGroupMemberObservation
	member := &group.Spec.Members[rank]

	var previousPin *snapshotv1alpha1.ObjectIdentity
	if previous != nil {
		previousPin = previous.PodSnapshot
	}
	snap := &snapshotv1alpha1.PodSnapshot{}
	key := client.ObjectKey{Namespace: group.Namespace, Name: podGroupMemberPodSnapshotName(group, member)}
	switch err := reader.Get(ctx, key, snap); {
	case apierrors.IsNotFound(err):
		snap = nil
	case err != nil:
		return observed, fmt.Errorf("get PodSnapshot %q of member %q: %w", key.Name, member.ID, err)
	case matchesPodSnapshotPin(previousPin, snap) && metav1.IsControlledBy(snap, group):
		observed.podSnapshot = snap
	case previousPin == nil && isMemberPodSnapshot(group, rank, record, snap):
		observed.podSnapshot = snap
	}
	observed.podSnapshotDeleted = previous != nil && previous.PodSnapshot != nil && !isCheckpointPhaseFinal(previous.Phase) &&
		(snap == nil || snap.UID != previous.PodSnapshot.UID)

	if binding.UID != "" {
		// The record keeps the content's identity independently of its request.
		content := &snapshotv1alpha1.PodSnapshotContent{}
		if err := reader.Get(ctx, client.ObjectKey{Name: binding.Name}, content); client.IgnoreNotFound(err) != nil {
			return observed, fmt.Errorf("get bound PodSnapshotContent %q of member %q: %w", binding.Name, member.ID, err)
		} else if err == nil && content.UID == binding.UID {
			observed.content = content
		}
	} else if contentName := boundContentName(observed.podSnapshot); contentName != "" {
		content := &snapshotv1alpha1.PodSnapshotContent{}
		switch err := reader.Get(ctx, client.ObjectKey{Name: contentName}, content); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return observed, fmt.Errorf("get PodSnapshotContent %q of member %q: %w", contentName, member.ID, err)
		case verifyContentBacklink(observed.podSnapshot, content) == nil &&
			ptr.Equal(content.Spec.PodGroup, observed.podSnapshot.Spec.PodGroup):
			observed.content = content
		}
	}

	sourceUID := member.Source.PodRef.UID
	if observed.podSnapshot != nil {
		sourceUID = observed.podSnapshot.Spec.Source.PodRef.UID
	}
	pod := &corev1.Pod{}
	podKey := client.ObjectKey{Namespace: group.Namespace, Name: member.Source.PodRef.Name}
	switch err := reader.Get(ctx, podKey, pod); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return observed, fmt.Errorf("get source Pod %q of member %q: %w", podKey.Name, member.ID, err)
	case sourceUID != "" && pod.UID == sourceUID:
		observed.nodeName = pod.Spec.NodeName
	}
	if observed.nodeName == "" && observed.content != nil {
		// A checkpoint ends its source Pod; the content keeps its node.
		observed.nodeName = observed.content.Spec.Source.NodeName
	}
	return observed, nil
}

// boundContentName returns the name of the content bound to snap, or "".
func boundContentName(snap *snapshotv1alpha1.PodSnapshot) string {
	if snap == nil {
		return ""
	}
	return ptr.Deref(snap.Status.BoundPodSnapshotContentName, "")
}

// createMemberPodSnapshots creates the PodSnapshot of every member that has
// none, once admission has passed or member work already exists, until the
// group fails or its deadline passes. A member whose pinned PodSnapshot is
// gone is never recreated: a member is never retried in place.
func (r *PodGroupSnapshotReconciler) createMemberPodSnapshots(
	ctx context.Context,
	group *snapshotv1alpha1.PodGroupSnapshot,
	observed podGroupSnapshotObservation,
	now time.Time,
) error {
	if meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed) || !now.Before(observed.deadline) {
		return nil
	}
	if group.Status.BoundGroupContentName == "" || observed.groupContent == nil {
		return nil
	}
	var ranks []int
	for rank, m := range group.Status.Members {
		if m.PodSnapshot == nil && observed.member(rank).podSnapshot == nil {
			ranks = append(ranks, rank)
		}
	}
	if len(ranks) == 0 {
		return nil
	}
	if live, err := r.readLiveGroup(ctx, group); err != nil || live == nil {
		return err
	}
	record, err := readGroupContent(ctx, r.NonCacheReadClient, group)
	if err != nil {
		return err
	}
	if record == nil || record.UID != observed.groupContent.UID {
		return nil
	}

	// One member's failure does not hold back the others; the error requeues.
	var errs []error
	for _, rank := range ranks {
		uid := observed.member(rank).sourceUID
		if observed.admission.state != podGroupAdmissionPassed {
			pin, err := r.recoverSourceUID(ctx, group, rank)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			uid = pin
		}
		if uid != "" {
			errs = append(errs, r.createMemberPodSnapshot(ctx, group, rank, observed.groupContent, uid))
		}
	}
	return errors.Join(errs...)
}

// recoverSourceUID pins a member with no work after admission. A missing
// source waits until the deadline.
func (r *PodGroupSnapshotReconciler) recoverSourceUID(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, rank int,
) (types.UID, error) {
	member := &group.Spec.Members[rank]
	ref := member.Source.PodRef
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: group.Namespace, Name: ref.Name}
	if err := r.NonCacheReadClient.Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(group, corev1.EventTypeWarning, "SourcePodNotFound",
				"member %q: source Pod %q not found", member.ID, ref.Name)
			return "", nil
		}
		return "", fmt.Errorf("pin source Pod %q of member %q: %w", ref.Name, member.ID, err)
	}
	if ref.UID != "" {
		return ref.UID, nil
	}
	return pod.UID, nil
}

// readLiveGroup confirms that the request is still the same version and is
// active before creating a capture record or a member PodSnapshot.
func (r *PodGroupSnapshotReconciler) readLiveGroup(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot,
) (*snapshotv1alpha1.PodGroupSnapshot, error) {
	live := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(group), live); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("confirm PodGroupSnapshot %q before creating member work: %w", group.Name, err)
	}
	if live.UID != group.UID || !live.DeletionTimestamp.IsZero() || live.ResourceVersion != group.ResourceVersion {
		return nil, nil
	}
	return live, nil
}

// createMemberPodSnapshot creates one member's PodSnapshot. On AlreadyExists,
// a PodSnapshot that is this group's own is the cache lagging, and the next
// reconcile adopts it. Anything else holds the member's name since admission
// checked it; the member then waits for the deadline, because the operator
// never refuses a group whose member work exists.
func (r *PodGroupSnapshotReconciler) createMemberPodSnapshot(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, rank int,
	record *snapshotv1alpha1.PodGroupSnapshotContent, uid types.UID,
) error {
	desired := buildMemberPodSnapshot(group, rank, record, uid)
	err := r.Create(ctx, desired)
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		r.Recorder.Event(group, corev1.EventTypeWarning, "PodSnapshotCreateFailed", err.Error())
		return fmt.Errorf("create PodSnapshot %q: %w", desired.Name, err)
	}
	existing := &snapshotv1alpha1.PodSnapshot{}
	if getErr := r.Get(ctx, client.ObjectKeyFromObject(desired), existing); getErr != nil {
		return fmt.Errorf("PodSnapshot %q already exists but cannot be read yet, requeueing: %w", desired.Name, getErr)
	}
	if !isMemberPodSnapshot(group, rank, record, existing) {
		r.Recorder.Eventf(group, corev1.EventTypeWarning, snapshotv1alpha1.ReasonPodSnapshotNameConflict,
			"member %q cannot be checkpointed: PodSnapshot %q belongs to something else",
			group.Spec.Members[rank].ID, desired.Name)
	}
	return nil
}

// podGroupMemberPodSnapshotName is the name of a member's PodSnapshot:
// <group>-<member id>. The group's name and the member's ID are each at most
// 63 characters, so the name is always valid.
func podGroupMemberPodSnapshotName(group *snapshotv1alpha1.PodGroupSnapshot, member *snapshotv1alpha1.PodGroupSnapshotMember) string {
	return group.Name + "-" + member.ID
}

// buildMemberPodSnapshot builds the PodSnapshot of the member at rank. It
// sets the group's metadata and the member's container settings. The
// controller sets the name, owner reference, membership, and source.
func buildMemberPodSnapshot(
	group *snapshotv1alpha1.PodGroupSnapshot, rank int, record *snapshotv1alpha1.PodGroupSnapshotContent, uid types.UID,
) *snapshotv1alpha1.PodSnapshot {
	member := &group.Spec.Members[rank]
	source := member.Source.PodRef
	source.UID = uid
	var podLabels, annotations map[string]string
	var containers []snapshotv1alpha1.ContainerSnapshotConfig
	if template := member.PodSnapshotTemplate; template != nil {
		containers = template.Containers
	}
	if metadata := group.Spec.PodSnapshotMetadata; metadata != nil {
		podLabels = maps.Clone(metadata.Labels)
		annotations = maps.Clone(metadata.Annotations)
	}
	snap := newPodSnapshot(
		metav1.ObjectMeta{
			Name:        podGroupMemberPodSnapshotName(group, member),
			Namespace:   group.Namespace,
			Labels:      podLabels,
			Annotations: annotations,
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(group, snapshotv1alpha1.GroupVersion.WithKind(snapshotv1alpha1.KindPodGroupSnapshot)),
			},
		},
		source,
		containers,
	)
	snap.Spec.PodGroup = groupContentMembership(record, member.ID)
	return snap
}

// groupContentMembership identifies a member within a specific record UID.
func groupContentMembership(record *snapshotv1alpha1.PodGroupSnapshotContent, id string) *snapshotv1alpha1.PodGroupSnapshotMembership {
	return &snapshotv1alpha1.PodGroupSnapshotMembership{
		ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID},
		MemberID:       id,
	}
}

// matchesPodSnapshotPin requires the recorded name and UID so a replacement
// cannot satisfy the pin.
func matchesPodSnapshotPin(pin *snapshotv1alpha1.ObjectIdentity, snap *snapshotv1alpha1.PodSnapshot) bool {
	return pin != nil && snap != nil && pin.Name == snap.Name && pin.UID == snap.UID
}

// isMemberPodSnapshot reports whether snap belongs to this group's member.
func isMemberPodSnapshot(
	group *snapshotv1alpha1.PodGroupSnapshot, rank int, record *snapshotv1alpha1.PodGroupSnapshotContent,
	snap *snapshotv1alpha1.PodSnapshot,
) bool {
	member := &group.Spec.Members[rank]
	return record != nil && metav1.IsControlledBy(snap, group) &&
		ptr.Equal(snap.Spec.PodGroup, groupContentMembership(record, member.ID)) &&
		snapshotv1alpha1.PodGroupMemberSourceMatches(member.Source.PodRef, snap.Spec.Source.PodRef)
}

// groupContentName uses the request's UID so requests that share a name have
// distinct records.
func groupContentName(group *snapshotv1alpha1.PodGroupSnapshot) string {
	return "podgroupsnapshotcontent-" + string(group.UID)
}

// groupContentMatches checks the immutable spec used for adoption and deletion.
func groupContentMatches(group *snapshotv1alpha1.PodGroupSnapshot, record *snapshotv1alpha1.PodGroupSnapshotContent) bool {
	if len(group.Spec.Members) != len(record.Spec.Members) {
		return false
	}
	for rank, member := range group.Spec.Members {
		if record.Spec.Members[rank].ID != member.ID {
			return false
		}
	}
	return true
}

// readGroupContent finds the record by its derived name and checks its member
// IDs in rank order. Treat a mismatch as absent so neither binding nor cleanup
// touches an unrelated record.
func readGroupContent(
	ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	name := groupContentName(group)
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, record); client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("get PodGroupSnapshotContent %q: %w", name, err)
	} else if err != nil || !groupContentMatches(group, record) {
		return nil, nil
	}
	return record, nil
}

// ensureGroupContent creates the record or adopts it after a crash between
// creation and the request's status write.
func (r *PodGroupSnapshotReconciler) ensureGroupContent(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot,
) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	live, err := r.readLiveGroup(ctx, group)
	if err != nil || live == nil {
		return nil, err
	}
	if live.Status.BoundGroupContentName != "" {
		return nil, nil
	}
	record := &snapshotv1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: groupContentName(group)},
		Spec: snapshotv1alpha1.PodGroupSnapshotContentSpec{
			Members: make([]snapshotv1alpha1.PodGroupSnapshotContentMember, len(group.Spec.Members)),
		},
	}
	for rank, member := range group.Spec.Members {
		record.Spec.Members[rank].ID = member.ID
	}
	if err := r.Create(ctx, record); !apierrors.IsAlreadyExists(err) {
		if err != nil {
			return nil, fmt.Errorf("create PodGroupSnapshotContent %q: %w", record.Name, err)
		}
		return record, nil
	}
	existing := &snapshotv1alpha1.PodGroupSnapshotContent{}
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(record), existing); err != nil {
		return nil, fmt.Errorf("check existing PodGroupSnapshotContent %q: %w", record.Name, err)
	}
	if !groupContentMatches(group, existing) {
		r.Recorder.Eventf(group, corev1.EventTypeWarning, "PodGroupSnapshotContentConflict",
			"PodGroupSnapshotContent %q already exists with different members", record.Name)
		return nil, nil
	}
	return existing, nil
}

// deleteGroupContent checks the same identity as adoption and fences deletion
// on the UID it read. A different record at the derived name is left alone.
func (r *PodGroupSnapshotReconciler) deleteGroupContent(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot) error {
	record, err := readGroupContent(ctx, r.NonCacheReadClient, group)
	if err != nil || record == nil {
		return err
	}
	if err := client.IgnoreNotFound(r.Delete(ctx, record, client.Preconditions{UID: &record.UID})); err != nil {
		return fmt.Errorf("delete PodGroupSnapshotContent %q: %w", record.Name, err)
	}
	return nil
}

// recordContentStatus patches changes under an optimistic lock to preserve
// bindings recorded after this read.
func (r *PodGroupSnapshotReconciler) recordContentStatus(
	ctx context.Context, record *snapshotv1alpha1.PodGroupSnapshotContent, desired snapshotv1alpha1.PodGroupSnapshotContentStatus,
) error {
	if apiequality.Semantic.DeepEqual(record.Status, desired) {
		return nil
	}
	original := record.DeepCopy()
	record.Status = desired
	if err := r.Status().Patch(ctx, record, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("patch the status of PodGroupSnapshotContent %q: %w", record.Name, err)
	}
	return nil
}

// recordStatus patches the group's status when it changed, then emits an event
// for each transition (see patchPodGroupStatus). On success group holds the
// patched object.
func (r *PodGroupSnapshotReconciler) recordStatus(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, desired snapshotv1alpha1.PodGroupSnapshotStatus) error {
	if apiequality.Semantic.DeepEqual(group.Status, desired) {
		return nil
	}
	original := group.DeepCopy()
	group.Status = desired
	return patchPodGroupStatus(ctx, r.Client, r.Recorder, original, group, original.Status.Conditions, desired.Conditions)
}

// podGroupSnapshotRequeue is when to look at a group again without an event,
// by the rule both kinds share (see podGroupRequeue).
func podGroupSnapshotRequeue(observed podGroupSnapshotObservation, status *snapshotv1alpha1.PodGroupSnapshotStatus, now time.Time) time.Duration {
	return podGroupRequeue(observed.admission, observed.deadline, now, podGroupSnapshotMemberViews(status.Members))
}

const podGroupBoundContentField = "status.boundGroupContentName"

// podGroupBoundContentIndex indexes only requests with a recorded binding.
func podGroupBoundContentIndex(obj client.Object) []string {
	group := obj.(*snapshotv1alpha1.PodGroupSnapshot)
	if group.Status.BoundGroupContentName == "" {
		return nil
	}
	return []string{group.Status.BoundGroupContentName}
}

// SetupWithManager watches the group, its PodSnapshots and contents, and the
// restore attempts that may hold its finalizer.
func (r *PodGroupSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.NonCacheReadClient == nil {
		return errors.New("pod group snapshot reconciler requires a non-cache read client")
	}
	if err := validatePodGroupAgents(r.AgentNamespace, r.AgentSelector); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &snapshotv1alpha1.PodGroupSnapshot{},
		podGroupBoundContentField, podGroupBoundContentIndex); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodGroupSnapshot{}).
		Owns(&snapshotv1alpha1.PodSnapshot{}).
		Watches(
			&snapshotv1alpha1.PodSnapshotContent{},
			handler.EnqueueRequestsFromMapFunc(r.podSnapshotContentToPodGroupSnapshot),
		).
		Watches(
			&snapshotv1alpha1.PodGroupSnapshotContent{},
			handler.EnqueueRequestsFromMapFunc(r.groupContentToPodGroupSnapshot),
		).
		Watches(
			&snapshotv1alpha1.PodGroupRestore{},
			handler.EnqueueRequestsFromMapFunc(podGroupRestoreToPodGroupSnapshot),
			builder.WithPredicates(podGroupRestoreHoldEvents()),
		).
		Complete(r)
}

// podGroupRestoreHoldEvents wakes the snapshot when a restore stops holding
// it, either by finishing its last member or by being deleted.
func podGroupRestoreHoldEvents() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			before := e.ObjectOld.(*snapshotv1alpha1.PodGroupRestore)
			after := e.ObjectNew.(*snapshotv1alpha1.PodGroupRestore)
			return !podGroupRestoreFinished(&before.Status) && podGroupRestoreFinished(&after.Status)
		},
	}
}

// podGroupRestoreToPodGroupSnapshot wakes the referenced snapshot when a
// restore changes, so deletion can resume after its last restore finishes.
func podGroupRestoreToPodGroupSnapshot(_ context.Context, obj client.Object) []reconcile.Request {
	restore, ok := obj.(*snapshotv1alpha1.PodGroupRestore)
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{
		Namespace: restore.Namespace, Name: restore.Spec.SnapshotRef.Name,
	}}}
}

// podSnapshotContentToPodGroupSnapshot follows the member content's group
// reference to the request that tracks its progress.
func (r *PodGroupSnapshotReconciler) podSnapshotContentToPodGroupSnapshot(
	ctx context.Context, obj client.Object,
) []reconcile.Request {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok || content.Spec.PodGroup == nil {
		return nil
	}
	return r.groupsBoundToContent(ctx, content.Spec.PodGroup.Name)
}

// groupContentToPodGroupSnapshot reconciles the bound requests on record
// changes, including deletion, so they can refresh Ready.
func (r *PodGroupSnapshotReconciler) groupContentToPodGroupSnapshot(
	ctx context.Context, obj client.Object,
) []reconcile.Request {
	return r.groupsBoundToContent(ctx, obj.GetName())
}

// groupsBoundToContent searches the cache index across namespaces because
// the record is cluster-scoped.
func (r *PodGroupSnapshotReconciler) groupsBoundToContent(ctx context.Context, name string) []reconcile.Request {
	var groups snapshotv1alpha1.PodGroupSnapshotList
	if err := r.List(ctx, &groups, client.MatchingFields{podGroupBoundContentField: name}); err != nil {
		log.FromContext(ctx).Error(err, "List groups bound to PodGroupSnapshotContent", "content", name)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&groups.Items[i])})
	}
	return requests
}

// isPodGroupSnapshotOwner reports whether an owner reference names a
// PodGroupSnapshot.
func isPodGroupSnapshotOwner(owner *metav1.OwnerReference) bool {
	return owner.APIVersion == snapshotv1alpha1.GroupVersion.String() && owner.Kind == snapshotv1alpha1.KindPodGroupSnapshot
}
