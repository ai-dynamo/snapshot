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

// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots/status,verbs=patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents/status,verbs=patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores,verbs=get;list;watch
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

// Reconcile observes the record and its members through the cache. Before an
// irreversible transition, it confirms the observation through the API server
// and derives status again from the persisted status.
// It creates the capture record and binds the UID returned by Create in one
// pass. Member PodSnapshots wait until a later pass with unchanged status,
// after a live check of the request and record. Deletion removes the record
// before releasing the request's finalizer.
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
	observed, recordAtName, err := r.resolveCheckpoint(ctx, group)
	if err != nil {
		return ctrl.Result{}, err
	}

	admission, sources, admissionErr := r.admitCheckpoint(ctx, group, observed, recordAtName, now)
	members, memberErr := r.confirmCheckpointMembers(ctx, group, observed, now)
	observed.members = members
	observed, contentErr := r.confirmCheckpointContent(ctx, group, observed, now)
	readErr := errors.Join(admissionErr, memberErr, contentErr)
	observed.incomplete = readErr != nil
	contentStatus := derivePodGroupSnapshotContentStatus(observed, group.Status, now)
	desired := derivePodGroupSnapshotStatus(&group.Spec, observed, contentStatus, group.Status, admission, now)

	if readErr == nil && admission.state == podGroupAdmissionPassed {
		record, err := r.reconcileGroupContent(ctx, group, observed.groupContent)
		if err != nil {
			return ctrl.Result{}, err
		}
		if record == nil {
			return ctrl.Result{RequeueAfter: podGroupDeadlineRequeue(observed.deadline, now, podGroupSnapshotMemberViews(desired.Members))}, nil
		}
		observed.groupContent = record
		desired = bindPodGroupSnapshotContent(desired, record, sources)
		contentStatus = derivePodGroupSnapshotContentStatus(observed, desired, now)
	}
	setPodGroupObservedGeneration(desired.Conditions, group.Generation)
	if contentStatus != nil {
		setPodGroupObservedGeneration(contentStatus.Conditions, observed.groupContent.Generation)
	}
	if !apiequality.Semantic.DeepEqual(group.Status, desired) ||
		(contentStatus != nil && !apiequality.Semantic.DeepEqual(observed.groupContent.Status, *contentStatus)) {
		if contentStatus != nil {
			if err := r.recordContentStatus(ctx, observed.groupContent, *contentStatus); err != nil {
				if apierrors.IsConflict(err) {
					return ctrl.Result{}, readErr
				}
				return ctrl.Result{}, errors.Join(readErr, err)
			}
		}
		if err := r.recordStatus(ctx, group, desired); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{}, readErr
			}
			return ctrl.Result{}, errors.Join(readErr, err)
		}
	} else if readErr == nil && !deleting {
		// The binding must reach the watch before any child is created.
		if err := r.createMemberPodSnapshots(ctx, group, observed); err != nil {
			return ctrl.Result{}, errors.Join(readErr, err)
		}
	}

	if readErr != nil {
		return ctrl.Result{}, readErr
	}
	if deleting && podGroupSnapshotReleasable(observed, &group.Status) {
		clear, err := confirmCheckpointRestoreHold(ctx, r.NonCacheReadClient, group)
		if err != nil {
			return ctrl.Result{}, err
		}
		if clear {
			if err := r.deleteGroupContent(ctx, group); err != nil {
				return ctrl.Result{}, err
			}
			// Garbage collection then deletes the members' PodSnapshots.
			return ctrl.Result{}, removePodGroupFinalizer(ctx, r.Client, group)
		}
	}
	return ctrl.Result{RequeueAfter: podGroupDeadlineRequeue(observed.deadline, now, podGroupSnapshotMemberViews(group.Status.Members))}, nil
}

// resolveCheckpoint reads the request's dependencies from the cache.
func (r *PodGroupSnapshotReconciler) resolveCheckpoint(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot,
) (podGroupSnapshotObservation, *snapshotv1alpha1.PodGroupSnapshotContent, error) {
	observed := podGroupSnapshotObservation{
		members:  make([]podGroupMemberObservation, len(group.Spec.Members)),
		deleting: !group.DeletionTimestamp.IsZero(),
		deadline: group.CreationTimestamp.Add(time.Duration(group.Spec.DeadlineSeconds) * time.Second),
	}
	recordAtName, err := resolveGroupContentName(ctx, r.Client, group)
	if err != nil {
		return observed, nil, err
	}
	if recordAtName != nil && groupContentIsOurs(group, recordAtName) {
		observed.groupContent = recordAtName
	}
	bindings, previous := checkpointMemberReferences(group, observed.groupContent)
	for rank, member := range group.Spec.Members {
		facts, err := resolveCheckpointMember(ctx, r.Client, group, rank, observed.groupContent, bindings[member.ID], previous[member.ID])
		if err != nil {
			return observed, nil, err
		}
		observed.members[rank] = facts
	}
	if observed.deleting {
		observed.restores, err = resolveCheckpointRestoreHolds(ctx, r.Client, group,
			client.MatchingFields{podGroupRestoreSnapshotUIDField: string(group.UID)})
	}
	return observed, recordAtName, err
}

// checkpointMemberReferences indexes the persisted member and content pins.
func checkpointMemberReferences(group *snapshotv1alpha1.PodGroupSnapshot, record *snapshotv1alpha1.PodGroupSnapshotContent) (
	map[string]snapshotv1alpha1.ObjectIdentity, map[string]*snapshotv1alpha1.PodGroupSnapshotMemberStatus,
) {
	var bindings map[string]snapshotv1alpha1.ObjectIdentity
	if record != nil {
		bindings = podGroupContentBindings(record.Status.Members)
	}
	previous := make(map[string]*snapshotv1alpha1.PodGroupSnapshotMemberStatus, len(group.Status.Members))
	for i := range group.Status.Members {
		member := &group.Status.Members[i]
		previous[member.ID] = member
	}
	return bindings, previous
}

// resolveCheckpointRestoreHolds filters on the immutable name and UID.
func resolveCheckpointRestoreHolds(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot, options ...client.ListOption) ([]snapshotv1alpha1.PodGroupRestore, error) {
	var restores snapshotv1alpha1.PodGroupRestoreList
	if err := reader.List(ctx, &restores, append(options, client.InNamespace(group.Namespace))...); err != nil {
		return nil, fmt.Errorf("list PodGroupRestores for PodGroupSnapshot %q: %w", group.Name, err)
	}
	return slices.DeleteFunc(restores.Items, func(restore snapshotv1alpha1.PodGroupRestore) bool {
		return restore.Spec.SnapshotRef.Name != group.Name || restore.Spec.SnapshotRef.UID != group.UID
	}), nil
}

// confirmCheckpointRestoreHold checks for holds before releasing the finalizer.
// The API server lacks the UID index, so this lists the request's namespace.
func confirmCheckpointRestoreHold(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (bool, error) {
	restores, err := resolveCheckpointRestoreHolds(ctx, reader, group)
	if err != nil {
		return false, err
	}
	return !slices.ContainsFunc(restores, func(restore snapshotv1alpha1.PodGroupRestore) bool {
		return !podGroupRestoreFinished(&restore.Status)
	}), nil
}

// confirmCheckpointMembers confirms the member facts that could trigger
// cancellation, loss, or deadline outcomes. Other observations stay cached.
func (r *PodGroupSnapshotReconciler) confirmCheckpointMembers(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot,
	observed podGroupSnapshotObservation, now time.Time,
) ([]podGroupMemberObservation, error) {
	members := slices.Clone(observed.members)
	bindings, previous := checkpointMemberReferences(group, observed.groupContent)
	expired := !now.Before(observed.deadline)
	uncommittedDeletion := observed.deleting && group.Status.BoundGroupContentRef != nil &&
		!meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	var errs []error
	for rank, member := range group.Spec.Members {
		prior := previous[member.ID]
		if prior != nil && isCheckpointPhaseFinal(prior.Phase) {
			continue
		}
		binding := bindings[member.ID]
		var facts podGroupMemberObservation
		var err error
		switch {
		case expired:
			// Read unfinished outcomes at the deadline using the caller's
			// read-start time so a concurrent report is not missed.
			facts, err = resolveCheckpointMember(ctx, r.NonCacheReadClient, group, rank, observed.groupContent, binding, prior)
		case members[rank].podSnapshotDeleted:
			// A cached loss needs confirmation. Content is observed separately.
			facts, err = resolveCheckpointMemberSnapshot(ctx, r.NonCacheReadClient, group, rank, observed.groupContent, prior)
			if err == nil {
				facts.content, err = resolveCheckpointMemberContent(ctx, r.Client, facts.podSnapshot, binding, member.ID)
			}
		case uncommittedDeletion && prior != nil && prior.PodSnapshot == nil:
			facts, err = r.confirmCheckpointCancellation(ctx, group, &member, prior, binding)
		default:
			continue
		}
		if err != nil {
			members[rank].unconfirmed = true
			errs = append(errs, err)
			continue
		}
		members[rank] = facts
	}
	return members, errors.Join(errs...)
}

// confirmCheckpointCancellation finds a child created before deletion that
// the cache has not delivered. Only durable pins can authorize its adoption.
func (r *PodGroupSnapshotReconciler) confirmCheckpointCancellation(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot,
	member *snapshotv1alpha1.PodGroupSnapshotMember, prior *snapshotv1alpha1.PodGroupSnapshotMemberStatus, binding snapshotv1alpha1.ObjectIdentity,
) (podGroupMemberObservation, error) {
	snap, err := readCheckpointMemberSnapshot(ctx, r.NonCacheReadClient, group, member)
	facts := podGroupMemberObservation{occupied: snap}
	if ref := group.Status.BoundGroupContentRef; err == nil && ref != nil &&
		checkpointMemberMatches(group, member, *ref, prior.SourcePod, snap) {
		facts.podSnapshot = snap
		facts.content, err = resolveCheckpointMemberContent(ctx, r.Client, snap, binding, member.ID)
	}
	return facts, err
}

// confirmCheckpointContent backs write-once member bindings and changes to
// published readiness with the specific current contents that decide them.
func (r *PodGroupSnapshotReconciler) confirmCheckpointContent(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, observed podGroupSnapshotObservation, now time.Time) (podGroupSnapshotObservation, error) {
	if group.Status.BoundGroupContentRef == nil {
		return observed, nil
	}
	observed.members = slices.Clone(observed.members)
	var errs []error
	groupReady := meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	// The request and record use separate watches. A Ready request may
	// outpace the record cache, including the record's write-once bindings.
	if groupReady && !checkpointRecordReady(observed.groupContent) {
		record, err := confirmCheckpointRecord(ctx, r.NonCacheReadClient, group)
		observed.groupContent = record
		if err != nil {
			return observed, err
		}
		if record == nil {
			return observed, nil
		}
		bindings := podGroupContentBindings(record.Status.Members)
		for rank, member := range group.Spec.Members {
			content, err := resolveCheckpointMemberContent(ctx, r.Client, observed.members[rank].podSnapshot, bindings[member.ID], member.ID)
			if err != nil {
				observed.members[rank].unconfirmed = true
				errs = append(errs, err)
				continue
			}
			observed.members[rank].content = content
		}
	}
	next := derivePodGroupSnapshotContentStatus(observed, group.Status, now)
	if next == nil {
		return observed, nil
	}
	previous := observed.groupContent.Status
	nextReady := meta.IsStatusConditionTrue(next.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	recordReady := checkpointRecordReady(observed.groupContent)
	groupFailed := meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	publishing := nextReady && (!recordReady || (!groupReady && !groupFailed))
	fixed := podGroupContentBindings(previous.Members)
	proposed := podGroupContentBindings(next.Members)
	for rank, member := range group.Spec.Members {
		binding := fixed[member.ID]
		facts := &observed.members[rank]
		if facts.unconfirmed {
			continue
		}
		newBinding := binding.UID == "" && proposed[member.ID].UID != ""
		withdrawing := (recordReady || groupReady) && !nextReady &&
			(facts.content == nil || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(facts.content))
		if !newBinding && !publishing && !withdrawing {
			continue
		}
		content, err := resolveCheckpointMemberContent(ctx, r.NonCacheReadClient, facts.podSnapshot, binding, member.ID)
		if err != nil {
			facts.unconfirmed = true
			errs = append(errs, err)
			continue
		}
		facts.content = content
	}
	return observed, errors.Join(errs...)
}

// checkpointRecordReady reports whether the bound record published Ready.
func checkpointRecordReady(record *snapshotv1alpha1.PodGroupSnapshotContent) bool {
	return record != nil && meta.IsStatusConditionTrue(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
}

// resolveCheckpointMember reads a member request and its content.
func resolveCheckpointMember(
	ctx context.Context,
	reader client.Reader,
	group *snapshotv1alpha1.PodGroupSnapshot,
	rank int,
	record *snapshotv1alpha1.PodGroupSnapshotContent,
	binding snapshotv1alpha1.ObjectIdentity,
	previous *snapshotv1alpha1.PodGroupSnapshotMemberStatus,
) (podGroupMemberObservation, error) {
	observed, err := resolveCheckpointMemberSnapshot(ctx, reader, group, rank, record, previous)
	if err != nil {
		return observed, err
	}
	observed.content, err = resolveCheckpointMemberContent(ctx, reader, observed.podSnapshot, binding, group.Spec.Members[rank].ID)
	return observed, err
}

// resolveCheckpointMemberSnapshot reads the object occupying the member name
// and recognizes the group's own request. Previous is nil before it is recorded.
func resolveCheckpointMemberSnapshot(
	ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
	rank int, record *snapshotv1alpha1.PodGroupSnapshotContent, previous *snapshotv1alpha1.PodGroupSnapshotMemberStatus,
) (podGroupMemberObservation, error) {
	var observed podGroupMemberObservation
	member := &group.Spec.Members[rank]

	var previousPin *snapshotv1alpha1.ObjectIdentity
	var sourcePod *snapshotv1alpha1.PodGroupMemberSourcePod
	if previous != nil {
		previousPin = previous.PodSnapshot
		sourcePod = previous.SourcePod
	}
	snap, err := readCheckpointMemberSnapshot(ctx, reader, group, member)
	if err != nil {
		return observed, err
	}
	switch {
	case matchesPodSnapshotPin(previousPin, snap):
		observed.podSnapshot = snap
	case previousPin == nil && record != nil && checkpointMemberMatches(group, member,
		snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, sourcePod, snap):
		observed.podSnapshot = snap
	}
	observed.occupied = snap
	observed.podSnapshotDeleted = previous != nil && previous.PodSnapshot != nil && !isCheckpointPhaseFinal(previous.Phase) &&
		(snap == nil || snap.UID != previous.PodSnapshot.UID)

	return observed, nil
}

func readCheckpointMemberSnapshot(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
	member *snapshotv1alpha1.PodGroupSnapshotMember,
) (*snapshotv1alpha1.PodSnapshot, error) {
	snap := &snapshotv1alpha1.PodSnapshot{}
	key := client.ObjectKey{Namespace: group.Namespace, Name: podGroupMemberPodSnapshotName(group, member)}
	if err := reader.Get(ctx, key, snap); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get PodSnapshot %q of member %q: %w", key.Name, member.ID, err)
	}
	return snap, nil
}

// resolveCheckpointMemberContent selects a bound content by identity or
// validates the backlink of a new member content before binding.
func resolveCheckpointMemberContent(ctx context.Context, reader client.Reader, snap *snapshotv1alpha1.PodSnapshot,
	binding snapshotv1alpha1.ObjectIdentity, memberID string,
) (*snapshotv1alpha1.PodSnapshotContent, error) {
	var content snapshotv1alpha1.PodSnapshotContent
	if binding.UID != "" {
		if err := reader.Get(ctx, client.ObjectKey{Name: binding.Name}, &content); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			return nil, fmt.Errorf("get bound PodSnapshotContent %q of member %q: %w", binding.Name, memberID, err)
		}
		if content.UID == binding.UID {
			return &content, nil
		}
	} else if snap != nil && ptr.Deref(snap.Status.BoundPodSnapshotContentName, "") != "" {
		name := *snap.Status.BoundPodSnapshotContentName
		if err := reader.Get(ctx, client.ObjectKey{Name: name}, &content); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			return nil, fmt.Errorf("get PodSnapshotContent %q of member %q: %w", name, memberID, err)
		}
		if verifyContentBacklink(snap, &content) == nil && ptr.Equal(content.Spec.PodGroup, snap.Spec.PodGroup) {
			return &content, nil
		}
	}
	return nil, nil
}

// createMemberPodSnapshots creates missing member PodSnapshots from the pins
// recorded at admission, after confirming the group and record are still live.
// Each create needs time left before the deadline. A pinned member or an
// occupied name is left to the observation path and its watch.
func (r *PodGroupSnapshotReconciler) createMemberPodSnapshots(
	ctx context.Context,
	group *snapshotv1alpha1.PodGroupSnapshot,
	observed podGroupSnapshotObservation,
) error {
	if !snapshotAcceptsWork(group) || !time.Now().Before(observed.deadline) {
		return nil
	}
	if group.Status.BoundGroupContentRef == nil || observed.groupContent == nil {
		return nil
	}
	pending := make(map[string]struct{})
	for _, member := range group.Status.Members {
		if member.SourcePod == nil || member.PodSnapshot != nil {
			continue
		}
		rank := int(member.Rank)
		if rank < 0 || rank >= len(group.Spec.Members) || group.Spec.Members[rank].ID != member.ID {
			return fmt.Errorf("member %q has rank %d, which does not match spec.members", member.ID, rank)
		}
		if observed.member(rank).occupied == nil {
			pending[member.ID] = struct{}{}
		}
	}
	if len(pending) == 0 {
		return nil
	}
	live := &snapshotv1alpha1.PodGroupSnapshot{}
	confirmed, err := confirmPodGroupWork(ctx, r.NonCacheReadClient, group, live, snapshotAcceptsWork)
	if err != nil || !confirmed {
		return err
	}
	record, err := confirmCheckpointRecordForMembers(ctx, r.NonCacheReadClient, live)
	if err != nil || record == nil {
		return err
	}

	// One member's failure does not hold back the others. Errors requeue.
	var errs []error
	for _, member := range live.Status.Members {
		if _, ok := pending[member.ID]; !ok {
			continue
		}
		if !time.Now().Before(observed.deadline) {
			break
		}
		errs = append(errs, r.createMemberPodSnapshot(ctx, live, int(member.Rank), record, member.SourcePod))
	}
	return errors.Join(errs...)
}

// confirmCheckpointRecordForMembers verifies the bound record's UID before
// children are created. The request fence cannot see a record replacement.
func confirmCheckpointRecordForMembers(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	record, err := resolveGroupContentName(ctx, reader, group)
	if err != nil {
		return nil, err
	}
	if record == nil {
		log.FromContext(ctx).V(1).Info("Skip pod group work", "group", client.ObjectKeyFromObject(group), "reason", "bound record not found")
		return nil, nil
	}
	if !groupContentIsOurs(group, record) {
		log.FromContext(ctx).V(1).Info("Skip pod group work", "group", client.ObjectKeyFromObject(group), "reason", "bound record UID changed")
		return nil, nil
	}
	return record, nil
}

// snapshotAcceptsWork reports whether the group can create its record or children.
func snapshotAcceptsWork(group *snapshotv1alpha1.PodGroupSnapshot) bool {
	return group.DeletionTimestamp.IsZero() &&
		!meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
}

// createMemberPodSnapshot creates one member's PodSnapshot with its recorded
// source UID. The member-name watch delivers any racing create.
func (r *PodGroupSnapshotReconciler) createMemberPodSnapshot(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, rank int,
	record *snapshotv1alpha1.PodGroupSnapshotContent, sourcePod *snapshotv1alpha1.PodGroupMemberSourcePod,
) error {
	if sourcePod == nil {
		return fmt.Errorf("member %q has no recorded source Pod", group.Spec.Members[rank].ID)
	}
	desired := renderMemberPodSnapshot(group, rank, record, sourcePod.UID)
	if err := r.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create PodSnapshot %q: %w", desired.Name, err)
	}
	return nil
}

// podGroupMemberPodSnapshotName is the name of a member's PodSnapshot:
// <group>.<member ID>. The last dot separates the group from the member
// because member IDs are DNS labels.
func podGroupMemberPodSnapshotName(group *snapshotv1alpha1.PodGroupSnapshot, member *snapshotv1alpha1.PodGroupSnapshotMember) string {
	return group.Name + "." + member.ID
}

// renderMemberPodSnapshot builds the PodSnapshot of the member at rank. It
// sets the group's metadata and the member's container settings. The
// controller sets the name, owner reference, membership, and source.
func renderMemberPodSnapshot(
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

// checkpointMemberMatches checks ownership, the bound record's identity and
// the recorded source. Cancellation can use the persisted binding on its own.
func checkpointMemberMatches(group *snapshotv1alpha1.PodGroupSnapshot, member *snapshotv1alpha1.PodGroupSnapshotMember,
	binding snapshotv1alpha1.ObjectIdentity, source *snapshotv1alpha1.PodGroupMemberSourcePod, snap *snapshotv1alpha1.PodSnapshot,
) bool {
	return snap != nil && metav1.IsControlledBy(snap, group) && snap.Spec.PodGroup != nil &&
		snap.Spec.PodGroup.ObjectIdentity == binding && snap.Spec.PodGroup.MemberID == member.ID &&
		snapshotv1alpha1.PodGroupMemberSourceMatches(member.Source.PodRef, source, snap.Spec.Source.PodRef)
}

// groupContentName uses the request's UID so requests that share a name have
// distinct records.
func groupContentName(group *snapshotv1alpha1.PodGroupSnapshot) string {
	return "podgroupsnapshotcontent-" + string(group.UID)
}

// groupContentMatches checks the immutable member list before the binding is
// recorded.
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

// resolveGroupContentName reads the object occupying the requested record name.
func resolveGroupContentName(
	ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	name := groupContentName(group)
	if ref := group.Status.BoundGroupContentRef; ref != nil {
		name = ref.Name
	}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, record); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get PodGroupSnapshotContent %q: %w", name, err)
	}
	return record, nil
}

// groupContentIsOurs checks the binding or, before binding, immutable membership.
func groupContentIsOurs(group *snapshotv1alpha1.PodGroupSnapshot, record *snapshotv1alpha1.PodGroupSnapshotContent) bool {
	if ref := group.Status.BoundGroupContentRef; ref != nil {
		return record.UID == ref.UID
	}
	return groupContentMatches(group, record)
}

// confirmCheckpointRecord selects only the record that belongs to the request.
func confirmCheckpointRecord(
	ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	record, err := resolveGroupContentName(ctx, reader, group)
	if err == nil && record != nil && !groupContentIsOurs(group, record) {
		return nil, nil
	}
	return record, err
}

// reconcileGroupContent adopts an observed record or creates one at its free name.
func (r *PodGroupSnapshotReconciler) reconcileGroupContent(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, existing *snapshotv1alpha1.PodGroupSnapshotContent,
) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	if existing != nil {
		return confirmCheckpointRecordForAdoption(ctx, r.NonCacheReadClient, group)
	}
	live := &snapshotv1alpha1.PodGroupSnapshot{}
	confirmed, err := confirmPodGroupWork(ctx, r.NonCacheReadClient, group, live, snapshotAcceptsWork)
	if err != nil || !confirmed {
		return nil, err
	}
	if live.Status.BoundGroupContentRef != nil {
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
	if err := r.Create(ctx, record); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("create PodGroupSnapshotContent %q: %w", record.Name, err)
	}
	return record, nil
}

// confirmCheckpointRecordForAdoption checks the current record before the
// request writes its binding. A record observed only in the cache may be gone.
func confirmCheckpointRecordForAdoption(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	record, err := resolveGroupContentName(ctx, reader, group)
	if err != nil || record == nil || !record.DeletionTimestamp.IsZero() || !groupContentMatches(group, record) {
		return nil, err
	}
	return record, nil
}

// deleteGroupContent deletes only the bound UID or a matching record found
// before binding. A replacement of the bound record is left alone.
func (r *PodGroupSnapshotReconciler) deleteGroupContent(ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot) error {
	ref := group.Status.BoundGroupContentRef
	var record *snapshotv1alpha1.PodGroupSnapshotContent
	if ref != nil {
		record = &snapshotv1alpha1.PodGroupSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, UID: ref.UID}}
	} else {
		var err error
		record, err = confirmCheckpointRecord(ctx, r.NonCacheReadClient, group)
		if err != nil || record == nil {
			return err
		}
	}
	err := r.Delete(ctx, record, client.Preconditions{UID: &record.UID})
	if ref != nil && apierrors.IsConflict(err) {
		if gone, readErr := confirmCheckpointRecordGone(ctx, r.NonCacheReadClient, group); readErr != nil || gone {
			return readErr
		}
	}
	if err := client.IgnoreNotFound(err); err != nil {
		return fmt.Errorf("delete PodGroupSnapshotContent %q: %w", record.Name, err)
	}
	return nil
}

// confirmCheckpointRecordGone distinguishes a replacement from a retryable
// conflict while deleting the bound record.
func confirmCheckpointRecordGone(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (bool, error) {
	record, err := confirmCheckpointRecord(ctx, reader, group)
	return record == nil, err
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
	return patchPodGroupStatus(ctx, r.Status(), r.Recorder, original, group, original.Status.Conditions, desired.Conditions)
}

const podGroupBoundContentField = "status.boundGroupContentRef.name"

// podGroupBoundContentIndex indexes only requests with a recorded binding.
func podGroupBoundContentIndex(obj client.Object) []string {
	group := obj.(*snapshotv1alpha1.PodGroupSnapshot)
	if ref := group.Status.BoundGroupContentRef; ref != nil {
		return []string{ref.Name}
	}
	return nil
}

// SetupWithManager watches the group, its PodSnapshots and contents, and the
// restore attempts that may hold its finalizer.
func (r *PodGroupSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.NonCacheReadClient == nil {
		return errors.New("pod group snapshot reconciler requires a non-cache read client")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodGroupSnapshot{}).
		Watches(&snapshotv1alpha1.PodSnapshot{}, handler.EnqueueRequestsFromMapFunc(memberToPodGroupSnapshot)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.sourcePodToPodGroupSnapshots),
			builder.WithPredicates(sourcePodCapturePredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			return podGroupsWaitingForAgents(ctx, r.Client, &snapshotv1alpha1.PodGroupSnapshotList{})
		}), builder.WithPredicates(podGroupAgentEvents(r.AgentNamespace, r.AgentSelector))).
		Watches(
			&snapshotv1alpha1.PodSnapshotContent{},
			handler.EnqueueRequestsFromMapFunc(r.groupContentToPodGroupSnapshot),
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
	restore := obj.(*snapshotv1alpha1.PodGroupRestore)
	return []reconcile.Request{{NamespacedName: client.ObjectKey{
		Namespace: restore.Namespace, Name: restore.Spec.SnapshotRef.Name,
	}}}
}

// memberToPodGroupSnapshot wakes the request when a member name is occupied or freed.
func memberToPodGroupSnapshot(_ context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetName()
	dot := strings.LastIndexByte(name, '.')
	if dot < 1 || dot == len(name)-1 {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{
		Namespace: obj.GetNamespace(), Name: name[:dot],
	}}}
}

// sourcePodToPodGroupSnapshots wakes the requests that name a source Pod.
func (r *PodGroupSnapshotReconciler) sourcePodToPodGroupSnapshots(
	ctx context.Context, obj client.Object,
) []reconcile.Request {
	return listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupSnapshotList{}, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{podGroupSnapshotSourceField: obj.GetName()})
}

// groupContentToPodGroupSnapshot wakes bound requests and the request that
// can adopt a record at the name derived from its UID.
func (r *PodGroupSnapshotReconciler) groupContentToPodGroupSnapshot(ctx context.Context, obj client.Object) []reconcile.Request {
	switch content := obj.(type) {
	case *snapshotv1alpha1.PodSnapshotContent:
		if content.Spec.PodGroup == nil {
			return nil
		}
		return r.groupsBoundToContent(ctx, content.Spec.PodGroup.Name)
	case *snapshotv1alpha1.PodGroupSnapshotContent:
		requests := r.groupsBoundToContent(ctx, content.Name)
		uid, derived := strings.CutPrefix(content.Name, "podgroupsnapshotcontent-")
		if !derived || uid == "" {
			return requests
		}
		return appendDistinctRequests(requests, listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupSnapshotList{},
			client.MatchingFields{podGroupSnapshotUIDField: uid})...)
	default:
		return nil
	}
}

// groupsBoundToContent searches across namespaces for the cluster-scoped record.
func (r *PodGroupSnapshotReconciler) groupsBoundToContent(ctx context.Context, name string) []reconcile.Request {
	return listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupSnapshotList{}, client.MatchingFields{podGroupBoundContentField: name})
}

// isPodGroupSnapshotOwner reports whether an owner reference names a
// PodGroupSnapshot.
func isPodGroupSnapshotOwner(owner *metav1.OwnerReference) bool {
	return owner.APIVersion == snapshotv1alpha1.GroupVersion.String() && owner.Kind == snapshotv1alpha1.KindPodGroupSnapshot
}
