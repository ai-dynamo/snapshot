// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"net/http"
	"sync"

	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/util/workqueue"

	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// podGroupRestoreGVR is the resource the restore side of pod groups watches.
var podGroupRestoreGVR = snapshotv1alpha1.GroupVersion.WithResource("podgrouprestores")

// uidIndex indexes the PodGroupRestores by UID, which a target's binding names.
const uidIndex = "byUID"

// podGroupRestoreResync re-delivers every PodGroupRestore, the backstop for a
// target whose pin arrived while its Pod was not in the cache yet.
const podGroupRestoreResync = 30 * time.Second

// groupRestorer owns group restore work on this node.
type groupRestorer struct {
	artifacts        restoreArtifacts
	compatibility    restoreCompatibility
	restore          func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error)
	config           *types.AgentConfig
	clientset        kubernetes.Interface
	client           client.Reader
	reader           groupRestoreReader
	targets          destinationFactory
	status           targetstatus.Writer
	injector         executor.RestoreMounter
	now              func() time.Time
	wait             func(context.Context, time.Duration) error
	hookExec         lifecyclehooks.Execer
	hookHTTP         *http.Client
	withoutProxy     bool
	restoreLogs      *restorelogs.Store
	restoreQueue     workqueue.TypedRateLimitingInterface[client.ObjectKey]
	restorePodLister corelisters.PodLister
	attempts         cache.Indexer
	synced           cache.InformerSynced
	drain            *restoreDrain
	joiner           groupJoiner
	pending          *restorePending
}

func (w *NodeController) newGroupRestorer(attempts cache.Indexer, synced cache.InformerSynced, drain *restoreDrain) *groupRestorer {
	return &groupRestorer{
		pending:   &restorePending{},
		artifacts: w.artifacts, compatibility: w.compatibility, restore: w.restoreFn, config: w.config, clientset: w.clientset,
		client: w.client, reader: groupRestoreReader{client: w.client},
		targets: w.destinations(), injector: w.injector, status: w.groupStatus,
		now: w.nowFn, wait: w.postRestoreWaitFn, hookExec: w.hookExec, hookHTTP: w.hookHTTP, withoutProxy: w.withoutProxy, restoreLogs: w.restoreLogs,
		restoreQueue: w.restoreQueue, restorePodLister: w.restorePodLister, attempts: attempts, synced: synced, drain: drain, joiner: w.podGroups.joiner,
	}
}

// isGroupRestorePod identifies a declaration or the claim it left after an edit.
func isGroupRestorePod(pod *corev1.Pod) bool {
	_, declared := pod.Annotations[podcontract.RestoreFromGroupAnnotation]
	_, claimed := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
	return declared || claimed
}

// enqueueGroupTargets queues each target of a PodGroupRestore that runs on
// this node and is bound to it.
func (w *groupRestorer) enqueueGroupTargets(obj any) {
	restore, ok := podGroupRestoreFromInformerObj(obj)
	if !ok {
		return
	}
	enqueue := func(name string, uid ktypes.UID) {
		pod, err := w.restorePodLister.Pods(restore.Namespace).Get(name)
		if err == nil && pod.UID == uid && pod.Spec.NodeName == w.config.NodeName && isGroupRestorePod(pod) {
			w.restoreQueue.Add(client.ObjectKeyFromObject(pod))
		}
	}
	for _, member := range restore.Status.Members {
		enqueue(member.Pod.Name, member.Pod.UID)
	}
	for _, pod := range restore.Status.Pods {
		enqueue(pod.Name, pod.UID)
	}
}

func podGroupRestoreFromInformerObj(obj any) (*snapshotv1alpha1.PodGroupRestore, bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	restore := &snapshotv1alpha1.PodGroupRestore{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, restore); err != nil {
		return nil, false
	}
	return restore, true
}

// restoreMember is a formed attempt's fixed binding to one Pod.
type restoreMember struct {
	restore  *snapshotv1alpha1.PodGroupRestore
	id       string
	mapping  podcontract.ContainerMapping
	pin      *snapshotv1alpha1.PodGroupRestoreMemberStatus
	deadline time.Time
}

func (m *restoreMember) attempt() ktypes.UID { return m.restore.UID }

// findGroupRestore serves cache hits, and confirms a cache miss against the
// API before treating a claim as orphaned.
func findGroupRestore(ctx context.Context, attempts cache.Indexer, reader client.Reader, namespace string, uid ktypes.UID) (*snapshotv1alpha1.PodGroupRestore, bool, error) {
	cached, found, err := cachedGroupRestore(attempts, namespace, uid)
	if err != nil || found {
		return cached, found, err
	}
	list := &snapshotv1alpha1.PodGroupRestoreList{}
	if err := reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, false, fmt.Errorf("confirm whether PodGroupRestore %s exists: %w", uid, err)
	}
	for i := range list.Items {
		if list.Items[i].UID == uid {
			return &list.Items[i], true, nil
		}
	}
	return nil, false, nil
}

func cachedGroupRestore(index cache.Indexer, namespace string, uid ktypes.UID) (*snapshotv1alpha1.PodGroupRestore, bool, error) {
	objs, err := index.ByIndex(uidIndex, string(uid))
	if err != nil {
		return nil, false, fmt.Errorf("look up PodGroupRestore %s: %w", uid, err)
	}
	for _, obj := range objs {
		if restore, ok := podGroupRestoreFromInformerObj(obj); ok && restore.Namespace == namespace {
			return restore, true, nil
		}
	}
	return nil, false, nil
}

// restoreMemberOf matches only a formed attempt's immutable Pod UID binding.
func restoreMemberOf(restore *snapshotv1alpha1.PodGroupRestore, uid ktypes.UID) *restoreMember {
	if restore.Status.FormedTime == nil {
		return nil
	}
	for i := range restore.Status.Members {
		member := &restore.Status.Members[i]
		if member.Pod.UID != uid {
			continue
		}
		m := &restoreMember{
			restore: restore, id: member.ID,
			deadline: restore.Status.FormedTime.Add(time.Duration(restore.Spec.DeadlineSeconds) * time.Second),
		}
		if len(member.ContainerMappings) == 1 {
			m.mapping = podcontract.ContainerMapping(member.ContainerMappings[0])
		}
		if member.NodeName != "" && member.TargetPodIP != "" && len(member.Containers) != 0 {
			m.pin = member
		}
		return m
	}
	return nil
}

// restoreSessionNode reads rank zero from the bound group content and its
// node from the attempt's immutable runtime pins.
func (w *groupRestorer) restoreSessionNode(m *restoreMember) group.SessionNode {
	return restoreSessionNode{client: w.client, attempts: w.attempts, reader: w.reader, member: m}
}

type restoreSessionNode struct {
	client   client.Reader
	attempts cache.Indexer
	reader   groupRestoreReader
	member   *restoreMember
}

func (r restoreSessionNode) Node(ctx context.Context) (string, error) {
	// An attempt update may queue this Pod while discovery still owns
	// its work item. Stop polling so that cleanup can run next.
	restore, found, err := findGroupRestore(ctx, r.attempts, r.client, r.member.restore.Namespace, r.member.attempt())
	if err != nil {
		return "", err
	}
	if _, message, ended := groupDestinationEndReason(restore, r.member, r.member.attempt()); !found || ended {
		return "", fmt.Errorf("%s: %w", message, group.ErrNoAttempt)
	}
	content, err := r.reader.groupContentForRestore(ctx, restore)
	if apierrors.IsNotFound(err) {
		return "", fmt.Errorf("%w: %w", err, group.ErrNoAttempt)
	}
	if err != nil {
		return "", err
	}
	return restoreRankZero(restore, content), nil
}

// restoreRankZero uses the same immutable membership check as session creation.
func restoreRankZero(restore *snapshotv1alpha1.PodGroupRestore, content *snapshotv1alpha1.PodGroupSnapshotContent) string {
	ref := restore.Status.GroupContentRef
	if ref == nil || ref.UID != content.UID || len(content.Spec.Members) == 0 {
		return ""
	}
	nodes := make(map[string]string, len(restore.Status.Members))
	for _, member := range restore.Status.Members {
		nodes[member.ID] = member.NodeName
	}
	if len(nodes) != len(content.Spec.Members) {
		return ""
	}
	for _, member := range content.Spec.Members {
		if _, ok := nodes[member.ID]; !ok {
			return ""
		}
	}
	return nodes[content.Spec.Members[0].ID]
}

func (w groupRestoreReader) groupContentForRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	ref := restore.Status.GroupContentRef
	if ref == nil {
		return nil, fmt.Errorf("PodGroupRestore %s has no bound group content", restore.Name)
	}
	return w.readGroupRestoreContent(ctx, *ref)
}

// restoreOutcome is the end of a group target's restore, as its report says.
type restoreOutcome struct {
	fence  targetstatus.Fence
	status corev1.ConditionStatus
	// reason is nvidia.com/Restored's, one of the Pod contract's.
	reason, message string
	cause           error
	// groupReason, when set, goes on nvidia.com/GroupRestoreFailed: the
	// session's reason, or one of the agent's group checks.
	groupReason string
	declaration *corev1.Pod
	// Only a success for a required notification is subject to this deadline.
	notification *restoreNotification
	// Keep the exact pin until released cleanup settles, even if the attempt is deleted.
	cleanup *destination
}

type restoreNotification struct {
	target   destination
	deadline time.Time
}

func succeededOutcome(target destination, message string) *restoreOutcome {
	return &restoreOutcome{fence: target.pinnedFence(), status: corev1.ConditionTrue,
		reason: podcontract.RestoreReasonSucceeded, message: message}
}

// refusedOutcome records a Pod the agent leaves as found.
func refusedOutcome(target destination, message string) *restoreOutcome {
	outcome := &restoreOutcome{fence: target.fence(), status: corev1.ConditionFalse,
		reason: podcontract.RestoreReasonIncompatible, message: message}
	if target.claim == "" {
		outcome.declaration = target.pod.DeepCopy()
	}
	return outcome
}

func failedOutcome(target destination, groupReason string, cause error) *restoreOutcome {
	return &restoreOutcome{fence: target.fence(), status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed,
		cause: cause, message: cause.Error(), groupReason: groupReason}
}

func hasPostRestoreCleanup(pod *corev1.Pod) bool {
	condition := findRestoredCondition(pod)
	return condition != nil && condition.Status == corev1.ConditionFalse && condition.Reason == podcontract.RestoreReasonPostRestoreCleanupPending
}

// errRestoreRequeue asks for another pass while the current state is expected.
var errRestoreRequeue = errors.New("group restore waiting for reconciliation")

// Reconcile converges a group destination from recorded state. A persisted
// outcome wins over anything this agent still holds in memory.
func (w *groupRestorer) Reconcile(ctx context.Context, cached *corev1.Pod) bool {
	claim := ktypes.UID(cached.Annotations[podcontract.RestoreGroupUIDAnnotation])
	log := logr.FromContextOrDiscard(ctx).WithValues("pod", client.ObjectKeyFromObject(cached).String(), "attempt", claim)
	err := w.reconcile(logr.NewContext(ctx, log), cached, claim)
	if err != nil && !errors.Is(err, group.ErrNoAttempt) && !errors.Is(err, errRestoreRequeue) && !errors.As(err, new(*restorePendingError)) {
		log.Error(err, "Could not reconcile group restore")
	}
	return err != nil
}

func (w *groupRestorer) reconcile(ctx context.Context, cached *corev1.Pod, claim ktypes.UID) error {
	if isRestoreTerminal(cached) && !hasFinalizer(cached, restorePodFinalizer) {
		w.forgetGroupTarget(cached.UID)
		return w.targets.endRestartedDestination(ctx, cached)
	}
	synced := w.synced()
	if waiting, err := w.cachedRestoreWait(ctx, cached, claim, synced); waiting {
		return err
	}
	if !synced && claim != "" && w.pendingRestoreOutcome(cached) == nil &&
		cached.DeletionTimestamp == nil && !isRestoreTerminal(cached) && !hasPostRestoreCleanup(cached) {
		return errRestoreRequeue
	}

	// The Pod may have changed routes or been replaced since the event.
	pod, live, err := w.targets.readClaimedGroupPod(ctx, cached, claim)
	if err != nil {
		return fmt.Errorf("read the restore Pod: %w", err)
	}
	if !live || !isGroupRestorePod(pod) {
		w.forgetGroupTarget(cached.UID)
		return nil
	}

	// Deletion and a durable terminal result need only finalizer cleanup.
	if pod.DeletionTimestamp != nil || isRestoreTerminal(pod) {
		w.forgetGroupTarget(pod.UID)
		if err := w.removeGroupRestoreFinalizer(ctx, pod); err != nil {
			return err
		}
		return w.targets.endRestartedDestination(ctx, pod)
	}
	if outcome := w.pendingRestoreOutcome(pod); outcome != nil &&
		(outcome.status != corev1.ConditionTrue || !hasPostRestoreCleanup(pod)) {
		return w.settleRestoreOutcome(ctx, pod, outcome)
	}

	// Unclaimed declarations wait for a Pod event recording the claim.
	if claim == "" {
		target := w.targets.forMember(pod, nil, nil)
		if _, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels); err != nil {
			return w.reportGroupRestoreOutcome(ctx, pod, refusedOutcome(target, err.Error()))
		}
		return w.reportGroupRestoreWait(ctx, target, podcontract.RestoreReasonGroupPending, waitingForGroupClaim)
	}
	if !synced {
		return errRestoreRequeue
	}

	// The attempt supplies the pin. Only a confirmed miss allows orphan cleanup.
	attempt, found, err := findGroupRestore(ctx, w.attempts, w.client, pod.Namespace, claim)
	if err != nil {
		return err
	}
	var member *restoreMember
	if found {
		member = restoreMemberOf(attempt, pod.UID)
	}
	target := w.targets.forMember(pod, attempt, member)
	started, cleaning := restoreStarted(pod), hasPostRestoreCleanup(pod)
	// A live start record can be newer than an informer record without pins.
	// Confirm the attempt before using an unpinned destination for recovery.
	if found && target.container == nil && (started || cleaning) {
		attempt, err = w.liveRestoreAttempt(ctx, attempt)
		if err != nil {
			return err
		}
		found = attempt != nil
		member = nil
		if found {
			member = restoreMemberOf(attempt, pod.UID)
		}
		target = w.targets.forMember(pod, attempt, member)
	}
	if found && target.container == nil && (started || cleaning) {
		if cleaning || !target.mapped {
			return errRestoreRequeue
		}
		// A released extra Pod can report missing settings from its marker.
		// The observed container still cannot authorize an unpinned stop.
		owned, err := target.verify(ctx)
		switch classifyDestinationError(err) {
		case destinationChanged, destinationGone:
			return w.reportGroupRestoreOutcome(ctx, pod, failedOutcome(target, "", err))
		}
		if err != nil {
			return err
		}
		if owned.released {
			return w.reportMissingRestoreSettings(ctx, target)
		}
		return errRestoreRequeue
	}
	if cleaning {
		if target.id != "" {
			return w.recordPostRestoreCleanup(ctx, target, errors.New(findRestoredCondition(pod).Message))
		}
		outcome := w.pendingRestoreStop(pod)
		if outcome == nil {
			outcome = failedOutcome(target, postRestoreGroupReason(pod), errors.New(findRestoredCondition(pod).Message))
		}
		return w.endAndReport(ctx, pod, outcome, target.EndReleased(ctx))
	}

	// EndUnreleased verifies the destination and checks for release before
	// any cleanup. A matching marker redirects this pass to notification.
	_, _, claimErr := podcontract.RestoreGroupClaimOf(pod.Annotations)
	reason, message, ended := groupDestinationEndReason(attempt, member, claim)
	invalidClaim := claimErr != nil && member != nil && member.pin != nil
	if outcome := w.pendingRestoreStop(pod); outcome != nil || ended || started || invalidClaim {
		if !target.mapped {
			return errRestoreRequeue
		}
		if outcome == nil {
			if !ended {
				message = "the agent restarted after the member started, before its release; a member that started is never restored again"
			}
			outcome = failedOutcome(target, reason, errors.New(message))
			if claimErr != nil {
				outcome = refusedOutcome(target, claimErr.Error())
				outcome.groupReason = reason
			}
		}
		err := target.EndUnreleased(ctx, outcome.cause)
		if classifyDestinationError(err) == destinationReleased {
			w.pending.stops.Delete(pod.UID)
			return w.resumeGroupRelease(ctx, target, member)
		}
		return w.endAndReport(ctx, pod, outcome, err)
	}
	if member == nil || member.pin == nil {
		return w.reportGroupRestoreWait(ctx, target, podcontract.RestoreReasonGroupPending, waitingForGroupPin(member))
	}

	// Check the Pod contract and the artifact before joining the session.
	if !isRestorePodActive(pod) {
		err := fmt.Errorf("pod %s/%s is not eligible for restore in phase %s; expected Pending or Running", pod.Namespace, pod.Name, pod.Status.Phase)
		return w.endAndReport(ctx, pod, w.outcomeFor(target, "", err), target.EndUnreleased(ctx, err))
	}
	containerID, err := w.targets.matchPin(pod, member, pinnedContainerID(member))
	if err != nil {
		var pending *restorePendingError
		if errors.As(err, &pending) {
			// A Pod or NRI event wakes this observable wait.
			return w.reportGroupRestoreWait(ctx, target, pending.reason, pending.message)
		}
		return w.endAndReport(ctx, pod, w.outcomeFor(target, "", err), target.EndUnreleased(ctx, err))
	}
	plan, err := w.preflightGroupRestore(ctx, pod, member)
	if err != nil {
		var pending *restorePendingError
		if errors.As(err, &pending) {
			if pending.reason == podcontract.RestoreReasonGroupPending {
				logr.FromContextOrDiscard(ctx).Error(err, "Could not read restore content")
			}
			if reportErr := w.reportGroupRestoreWait(ctx, target, podcontract.RestoreReasonGroupPending, pending.message); reportErr != nil {
				return reportErr
			}
			return err
		}
		return w.endAndReport(ctx, pod, w.outcomeFor(target, "", err), target.EndUnreleased(ctx, err))
	}
	protected, err := w.setRestoreFinalizer(ctx, pod, true)
	if err != nil {
		return fmt.Errorf("protect restore Pod: %w", err)
	}
	target.pod = protected
	return w.runGroupRestore(ctx, target, member, plan, containerID)
}

// cachedRestoreWait skips a wait driven by a watch, or unavailable settings
// already reported for a running destination whose pin still matches.
func (w *groupRestorer) cachedRestoreWait(ctx context.Context, pod *corev1.Pod, claim ktypes.UID, synced bool) (bool, error) {
	if pod.DeletionTimestamp != nil || w.pendingRestoreOutcome(pod) != nil || w.pendingRestoreStop(pod) != nil {
		return false, nil
	}
	condition := findRestoredCondition(pod)
	if restoreStarted(pod) {
		// SNEP-324 reports unavailable post-restore settings as RestoreInProgress.
		// Compare the diagnostic to recognize this case without adding a reason.
		if !synced || claim == "" || condition == nil || condition.Status != corev1.ConditionFalse ||
			condition.Reason != podcontract.RestoreReasonInProgress || condition.Message != missingRestoreSettings {
			return false, nil
		}
		attempt, found, err := cachedGroupRestore(w.attempts, pod.Namespace, claim)
		if err != nil || !found {
			return false, nil
		}
		member := restoreMemberOf(attempt, pod.UID)
		pinned := pinnedContainerID(member)
		if pinned == "" {
			return false, nil
		}
		name := member.mapping.Destination
		observed := containerStatus(pod, name)
		return observed != nil && observed.State.Running != nil &&
			snapshotruntime.StripCRIScheme(observed.ContainerID) == pinned &&
			w.targets.nriContainerID(pod.UID, name) == pinned, nil
	}
	groupPending := condition != nil && condition.Status == corev1.ConditionFalse && condition.Reason == podcontract.RestoreReasonGroupPending
	if claim == "" {
		if !groupPending || condition.Message != waitingForGroupClaim {
			return false, nil
		}
		_, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
		return err == nil, nil
	}
	if !synced {
		return false, nil
	}

	// Attempt updates wake Pods waiting for formation or for a pin. A cache
	// miss must still be confirmed live, since it may require orphan cleanup.
	attempt, found, err := cachedGroupRestore(w.attempts, pod.Namespace, claim)
	if err != nil || !found {
		return false, nil
	}
	member := restoreMemberOf(attempt, pod.UID)
	if _, _, ended := groupDestinationEndReason(attempt, member, claim); ended {
		return false, nil
	}
	if member == nil || member.pin == nil {
		return groupPending && condition.Message == waitingForGroupPin(member), nil
	}
	if !isRestorePodActive(pod) || isRestoreTerminal(pod) || hasPostRestoreCleanup(pod) {
		return false, nil
	}
	if _, _, err := podcontract.RestoreGroupClaimOf(pod.Annotations); err != nil {
		return false, nil
	}

	// A Pod update supplies the IP. A Pod update or NRI start supplies the
	// running container. Write the diagnostic once using the observed Pod's RV.
	_, err = w.targets.matchPin(pod, member, pinnedContainerID(member))
	var pending *restorePendingError
	if errors.As(err, &pending) {
		return true, w.reportGroupRestoreWait(ctx, w.targets.forMember(pod, attempt, member), pending.reason, pending.message)
	}
	return false, nil
}

const waitingForGroupClaim = "Waiting for the operator to claim this Pod"

func waitingForGroupPin(member *restoreMember) string {
	if member == nil {
		return "Waiting for the restore group to form"
	}
	return fmt.Sprintf("Waiting for PodGroupRestore %s to pin this Pod", member.restore.Name)
}

// endAndReport retains a failure until cleanup has settled.
func (w *groupRestorer) endAndReport(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome, err error) error {
	switch classifyDestinationError(err) {
	case destinationReleased:
		w.pending.stops.Delete(pod.UID)
		return errRestoreRequeue // Reconcile through release recovery.
	case destinationChanged, destinationGone:
		outcome.message = errors.Join(errors.New(outcome.message), err).Error()
	case destinationUnknown, destinationIPChanged:
		if outcome.cleanup == nil {
			w.rememberRestore(pod, outcome, &w.pending.stops)
		}
		return fmt.Errorf("end the restore destination: %w", err)
	}
	outcome.cleanup = nil
	w.pending.stops.Delete(pod.UID)
	return w.reportGroupRestoreOutcome(ctx, pod, outcome)
}

// reportGroupRestoreWait writes a condition only when its explanation changes.
func (w *groupRestorer) reportGroupRestoreWait(ctx context.Context, target destination, reason, message string) error {
	_, err := w.writeGroupRestoreCondition(ctx, target.pod, target.fence(), reason, message)
	return err
}

func (w *groupRestorer) writeGroupRestoreCondition(ctx context.Context, pod *corev1.Pod, fence targetstatus.Fence, reason, message string) (*corev1.Pod, error) {
	written, applied, err := w.status.ReportWaiting(ctx, pod, fence, reason, message)
	switch {
	case errors.Is(err, targetstatus.ErrReplaced) || apierrors.IsNotFound(err):
		w.forgetGroupTarget(pod.UID)
	case err != nil && !errors.Is(err, targetstatus.ErrClaimChanged):
		return nil, fmt.Errorf("report the group restore state: %w", err)
	}
	if !applied {
		return nil, nil
	}
	return written, nil
}

// preflightGroupRestore checks the pinned target's contract, artifact, and
// compatibility before the member joins its attempt.
func (w *groupRestorer) preflightGroupRestore(ctx context.Context, pod *corev1.Pod, m *restoreMember) (*restorePlan, error) {
	if err := podcontract.ValidateGroupTarget(pod, m.mapping); err != nil {
		return nil, err
	}
	content, target, err := w.readRestoreMemberContent(ctx, m)
	if err != nil {
		return nil, err
	}
	if err := validatePodSnapshotContentForRestore(content); err != nil {
		return nil, err
	}
	mappings := []podcontract.ContainerMapping{m.mapping}
	artifact, err := w.artifacts.resolveRestoreArtifact(ctx, client.ObjectKeyFromObject(pod).String(), target, content)
	if err != nil {
		return nil, err
	}
	skipCompatCheck := w.compatibility.skipCompatCheckRequested(pod)
	if err := w.compatibility.preflightCompatibility(ctx, pod, artifact, mappings, skipCompatCheck); err != nil {
		return nil, err
	}
	postRestore, postRestorePeriod, err := planPostRestore(pod, mappings,
		postRestoreAction(content, target.SourceContainerName), w.hookExec, w.hookHTTP)
	if err != nil {
		return nil, err
	}
	return &restorePlan{
		artifact:          artifact,
		mappings:          mappings,
		skipCompatCheck:   skipCompatCheck,
		postRestore:       postRestore,
		postRestorePeriod: postRestorePeriod,
	}, nil
}

// pinnedContainerID returns the ID, without its CRI scheme, of the
// destination container that m's PodGroupRestore pinned, or "" when it pins
// none.
func pinnedContainerID(m *restoreMember) string {
	if container := pinnedContainer(m); container != nil {
		return snapshotruntime.StripCRIScheme(container.ContainerID)
	}
	return ""
}

func pinnedContainer(m *restoreMember) *snapshotv1alpha1.PodGroupRestoreContainerStatus {
	if m == nil || m.pin == nil {
		return nil
	}
	i := slices.IndexFunc(m.pin.Containers, func(c snapshotv1alpha1.PodGroupRestoreContainerStatus) bool {
		return c.Name == m.mapping.Destination
	})
	if i < 0 {
		return nil
	}
	return &m.pin.Containers[i]
}

// readRestoreMemberContent resolves the originally bound content and source.
// Both the artifact and recovery settings use the same immutable identities.
func (w *groupRestorer) readRestoreMemberContent(ctx context.Context, m *restoreMember) (*snapshotv1alpha1.PodSnapshotContent, *restoreTarget, error) {
	groupContent, err := w.reader.groupContentForRestore(ctx, m.restore)
	if err != nil {
		return nil, nil, err
	}
	if !slices.ContainsFunc(groupContent.Spec.Members, func(member snapshotv1alpha1.PodGroupSnapshotContentMember) bool {
		return member.ID == m.id
	}) {
		return nil, nil, fmt.Errorf("PodGroupSnapshotContent %s does not declare member %q", groupContent.Name, m.id)
	}
	content, err := w.reader.readGroupMemberContent(ctx, groupContent, m.id)
	if err != nil {
		return nil, nil, err
	}
	source, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return nil, nil, err
	}
	if m.mapping.Source != source {
		return nil, nil, fmt.Errorf("the target maps container %q, but member %q checkpointed %q", m.mapping.Source, m.id, source)
	}
	return content, &restoreTarget{SnapshotName: content.Spec.PodSnapshotRef.Name, ContentUID: string(content.UID), SourceContainerName: source}, nil
}

// outcomeFor gives restore failures one mapping to the Pod's reported outcome.
func (w *groupRestorer) outcomeFor(target destination, groupReason string, cause error) *restoreOutcome {
	var incompatible *compat.IncompatibleError
	if errors.As(cause, &incompatible) {
		reason := compat.Reasons(incompatible.Mismatches)
		w.compatibility.logRestoreRefusal(target.pod, incompatible, reason)
		return refusedOutcome(target, refusalMessage(reason))
	}
	if errors.Is(cause, errGroupPinChanged) || classifyDestinationError(cause) == destinationIPChanged {
		groupReason = snapshotv1alpha1.PodGroupReasonPodIPChanged
	}
	outcome := failedOutcome(target, groupReason, cause)
	var unavailable *snapshotstore.UnavailableError
	if errors.As(cause, &unavailable) {
		outcome.reason = podcontract.RestoreReasonStoreUnavailable
		outcome.message = unavailable.Message
	}
	return outcome
}

// runGroupRestore joins, reconstructs, and publishes one pinned destination.
func (w *groupRestorer) runGroupRestore(ctx context.Context, target destination, m *restoreMember, plan *restorePlan, containerID string) (retErr error) {
	artifact := plan.artifact
	log := logr.FromContextOrDiscard(ctx).WithValues("snapshot", artifact.SnapshotName, "content_uid", artifact.ContentUID,
		"source_container", artifact.SourceContainerName, "destination_container", m.mapping.Destination, "container_id", containerID)
	ctx = logr.NewContext(ctx, log)
	restoreCtx, cancel := context.WithDeadline(ctx, m.deadline)
	defer cancel()

	// Join before allowing the executor to record start or change the container.
	pod := target.pod
	session, err := w.joiner.Join(restoreCtx, string(m.attempt()), m.id, w.restoreSessionNode(m))
	if err != nil {
		if errors.Is(err, group.ErrNoAttempt) {
			return err
		}
		reason, ofGroup := joinFailureReason(err, m.deadline, w.now())
		groupReason := ""
		if ofGroup {
			groupReason = reason
		}
		cause := fmt.Errorf("join the pod group's attempt (%s): %w", reason, err)
		return w.endAndReport(ctx, pod, w.outcomeFor(target, groupReason, cause), target.EndUnreleased(ctx, cause))
	}
	log.Info("Joined the pod group's attempt", "rank", session.Rank())

	// After joining, every failure ends the attempt unless release already landed.
	left := false
	defer func() {
		if ctx.Err() != nil && !left {
			_ = session.WaitForEnd(ctx)
		}
	}()
	defer failMemberOnPanic(ctx, session, &left)

	restoreLog := w.restoreLogs.Begin(log, restorelogs.Source{
		ContentUID: artifact.ContentUID, PodNamespace: pod.Namespace, PodName: pod.Name, Container: m.mapping.Destination,
	})
	// A requeue means that the release landed although its publication failed.
	defer func() { restoreLog.End(errors.Is(retErr, errRestoreRequeue)) }()

	// Reconstruct the pinned container, then record its release distinctly.
	req := executor.RestoreRequest{
		ContentUID:                  artifact.ContentUID,
		BasePath:                    artifact.BasePath,
		ContainerID:                 containerID,
		StartedAt:                   time.Now(),
		PodName:                     pod.Name,
		PodNamespace:                pod.Namespace,
		TargetPodIP:                 m.pin.TargetPodIP,
		HostNetwork:                 pod.Spec.HostNetwork,
		ArtifactContainerName:       artifact.SourceContainerName,
		DestinationContainerName:    m.mapping.Destination,
		SkipCompatCheck:             plan.skipCompatCheck,
		WithoutProxy:                w.withoutProxy,
		Clientset:                   w.clientset,
		CustomStorageAvailable:      w.config.CustomStorageAvailable,
		PageBrokerControlSocketPath: w.config.PageBroker.ControlSocketPath,
		PageBrokerRestoreMode:       artifact.RestoreMode,
		PublishedArtifact:           artifact.PublishedArtifact,
		RestoreLog:                  restoreLog.Socket(),
		Group:                       session,
		RecordMemberStarted: func(ctx context.Context) error {
			return w.recordMemberStarted(ctx, target, m, artifact.SnapshotName)
		},
		GroupDestination: target,
	}
	restored, err := w.restore(restoreCtx, w.targets.runtime, log, req, w.injector)
	if err != nil {
		var cleanupErr *executor.RestoreCleanupError
		if !errors.As(err, &cleanupErr) {
			return w.reportRestoreError(ctx, target, m, session, err)
		}
		logWithStep(log, err).Error(cleanupErr, "Restore completed with cleanup errors")
	}

	// Keep the reconstruction in this pass through retryable publication errors.
	releaseCtx, stopPublication := context.WithDeadlineCause(w.drain.ctx, m.deadline, errGroupReleaseDeadline)
	defer stopPublication()
	if err := w.publishGroupRelease(releaseCtx, target, m, session, restored.RestoredPID); err != nil {
		return w.reportRestoreError(ctx, target, m, session, err)
	}

	restoreLog.End(true)

	// Departure and notification are independent after release.
	left = true
	w.leaveReleasedMember(ctx, session, m.deadline)
	if ctx.Err() != nil {
		return nil
	}
	err = w.groupPostRestoreAction(restoreCtx, target, m, plan)
	return w.reportNotificationResult(ctx, target, m, plan.postRestore != nil, err)
}

// reportRestoreError records an execution or publication failure after cleanup.
func (w *groupRestorer) reportRestoreError(ctx context.Context, target destination, m *restoreMember, session *group.Member, err error) error {
	log := logr.FromContextOrDiscard(ctx)
	reason := attemptEndReason(err, m.deadline, w.now())
	if errors.Is(err, errGroupReleaseDeadline) {
		reason = snapshotv1alpha1.PodGroupReasonDeadlineExceeded
	}
	outcome := w.outcomeFor(target, reason, err)
	if outcome.reason != podcontract.RestoreReasonIncompatible {
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errGroupReleaseDeadline) {
			waitForAttemptEnd(ctx, log, session)
		} else {
			session.FailAttempt(ctx, log)
		}
	}
	return w.endAndReport(ctx, target.pod, outcome, target.EndUnreleased(ctx, err))
}

func (w *groupRestorer) recordMemberStarted(ctx context.Context, d destination, m *restoreMember, snapshotName string) error {
	log := logr.FromContextOrDiscard(ctx)
	pin := d.pinnedFence()
	pin.PodIP = m.pin.TargetPodIP
	live, err := d.verifiedPod(ctx)
	if err != nil {
		return err
	}
	started, err := w.status.RecordStarted(ctx, live, pin)
	if err != nil {
		return fmt.Errorf("record that the member started: %w", err)
	}
	warnControlVolumeOnDisk(ctx, w.clientset, log, live)
	written, applied, err := w.status.ReportProgress(ctx, started, pin,
		fmt.Sprintf("Restoring member %s of PodGroupRestore %s from PodSnapshot %s", m.id, m.restore.Name, snapshotName))
	if err != nil {
		switch classifyDestinationError(err) {
		case destinationChanged, destinationGone, destinationIPChanged:
			return fmt.Errorf("the restore destination changed while reporting progress: %w", err)
		}
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("the restore destination changed while reporting progress: %w", err)
		}
		log.Error(err, "Could not record restore progress")
		return nil
	}
	if c := findRestoredCondition(written); applied && c != nil && c.Reason == podcontract.RestoreReasonInProgress {
		emitPodEvent(ctx, w.clientset, log, written, snapshotEventComponent, corev1.EventTypeNormal, restoreRequestedReason,
			fmt.Sprintf("Restore requested from PodSnapshot %s for destination %s, as member %s of PodGroupRestore %s",
				snapshotName, m.mapping.Destination, m.id, m.restore.Name))
	}
	return nil
}

// leaveReleasedMember records departure under the drain budget. Notification
// can run independently once the marker is visible.
func (w *groupRestorer) leaveReleasedMember(ctx context.Context, session *group.Member, deadline time.Time) {
	log := logr.FromContextOrDiscard(ctx)
	leave := func() {
		leaveCtx, cancel := context.WithDeadline(w.drain.ctx, deadline)
		logGroupEnd(leaveCtx, log, session, session.MarkDone(leaveCtx))
		cancel()
		logGroupEnd(ctx, log, session, session.WaitForEnd(ctx))
	}
	// The current worker still owns its drain slot if shutdown has begun.
	if !w.drain.begin() {
		leave()
		return
	}
	go func() {
		defer w.drain.end()
		leave()
	}()
}

var (
	errGroupReleaseDeadline    = errors.New("restore deadline passed before release")
	errGroupEndedBeforeRelease = errors.New("the group ended before the member released")
)

// checkReleasePermit checks the attempt at the point of publication. The
// marker is written outside the API, so no resourceVersion can guard the
// write, and a cached attempt can lag deletion or a recorded failure.
func (w *groupRestorer) checkReleasePermit(ctx context.Context, m *restoreMember, member *group.Member) error {
	if err := w.checkReleaseSession(ctx, m, member); err != nil {
		return err
	}

	// The attempt can have ended since the worker reconstructed the destination.
	attempt, err := w.liveRestoreAttempt(ctx, m.restore)
	if err != nil {
		return err
	}
	if reason, _, ended := groupDestinationEndReason(attempt, m, m.attempt()); ended {
		return fmt.Errorf("%w: %w", errGroupEndedBeforeRelease, &session.AbortError{Reason: reason})
	}

	return nil
}

// checkReleaseSession checks facts that can change during either API read.
func (w *groupRestorer) checkReleaseSession(ctx context.Context, m *restoreMember, member *group.Member) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if !w.now().Before(m.deadline) {
		return errGroupReleaseDeadline
	}
	if err := member.Err(); err != nil {
		return fmt.Errorf("%w: %w", errGroupEndedBeforeRelease, err)
	}
	return nil
}

// publishGroupRelease keeps the reconstruction result until publication is
// decided. A retryable read error must never send this worker back to a pass
// that would interpret its start record as interrupted work.
func (w *groupRestorer) publishGroupRelease(ctx context.Context, d destination, m *restoreMember, session *group.Member, pid int) error {
	delay := 100 * time.Millisecond
	var lastError string
	for {
		if !w.now().Before(m.deadline) {
			return errGroupReleaseDeadline
		}
		err := w.tryGroupRelease(ctx, d, m, session, pid)
		switch classifyDestinationError(err) {
		case destinationOK, destinationChanged, destinationGone, destinationIPChanged:
			return err
		}
		if errors.Is(err, errGroupReleaseDeadline) || errors.Is(err, errGroupEndedBeforeRelease) {
			return err
		}
		if err.Error() != lastError {
			logr.FromContextOrDiscard(ctx).Info("Retrying publication of the restored container", "attempt", m.attempt(), "member", m.id, "error", err.Error())
			lastError = err.Error()
		}
		remaining := m.deadline.Sub(w.now())
		if remaining <= 0 {
			return errGroupReleaseDeadline
		}
		if waitErr := w.wait(ctx, min(delay, remaining)); waitErr != nil {
			return errors.Join(context.Cause(ctx), waitErr, err)
		}
		delay = min(delay*2, 5*time.Second)
	}
}

// tryGroupRelease prepares the destination, checks the attempt, then confirms the Pod.
func (w *groupRestorer) tryGroupRelease(ctx context.Context, d destination, m *restoreMember, session *group.Member, pid int) error {
	ready, prepareErr := d.prepareRelease(ctx)

	// The existing release marker is proof even if the attempt has since ended.
	var permitErr error
	if prepareErr == nil && !ready.released {
		permitErr = w.checkReleasePermit(ctx, m, session)
	}

	// Another writer may have updated the Pod during preparation or the attempt read.
	ready, err := d.confirmRelease(ctx, ready, prepareErr)
	if err != nil || ready.released {
		return err
	}
	if permitErr != nil {
		return permitErr
	}
	if err := w.checkReleaseSession(ctx, m, session); err != nil {
		return err
	}
	return d.publishRelease(ctx, ready, pid)
}

// liveRestoreAttempt confirms that this attempt still exists under its UID.
func (w *groupRestorer) liveRestoreAttempt(ctx context.Context, attempt *snapshotv1alpha1.PodGroupRestore) (*snapshotv1alpha1.PodGroupRestore, error) {
	live := &snapshotv1alpha1.PodGroupRestore{}
	err := w.client.Get(ctx, client.ObjectKeyFromObject(attempt), live)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("confirm the original restore attempt: %w", err)
	}
	if live.UID != attempt.UID {
		return nil, nil
	}
	return live, nil
}

// resumeGroupRelease runs only remaining post-restore work. A released
// member without a readable attempt has no pin for any further action.
func (w *groupRestorer) resumeGroupRelease(ctx context.Context, target destination, m *restoreMember) error {
	if m != nil && m.pin != nil {
		live, err := w.liveRestoreAttempt(ctx, m.restore)
		if err != nil {
			return err
		}
		if live == nil {
			m = nil
		}
	}
	if m == nil || m.pin == nil {
		return w.reportMissingRestoreSettings(ctx, target)
	}
	// Only the original content can supply settings for a released member.
	// A failed read retries without authorizing cleanup.
	content, source, err := w.readRestoreMemberContent(ctx, m)
	if apierrors.IsNotFound(err) {
		return w.reportMissingRestoreSettings(ctx, target)
	}
	if err != nil {
		return fmt.Errorf("read the released member's post-restore settings: %w", err)
	}

	// The artifact's eligibility for a new restore does not affect a
	// member that has already been released.
	action, period, err := planPostRestore(target.pod, []podcontract.ContainerMapping{m.mapping},
		postRestoreAction(content, source.SourceContainerName), w.hookExec, w.hookHTTP)
	if err != nil {
		return w.recordPostRestoreCleanup(ctx, target, err)
	}
	plan := &restorePlan{postRestore: action, postRestorePeriod: period}
	postCtx, cancel := context.WithDeadline(ctx, m.deadline)
	defer cancel()
	err = w.groupPostRestoreAction(postCtx, target, m, plan)
	return w.reportNotificationResult(ctx, target, m, plan.postRestore != nil, err)
}

const missingRestoreSettings = "The released member is running. Its original post-restore settings are unavailable."

// reportMissingRestoreSettings records why a released member stays running.
func (w *groupRestorer) reportMissingRestoreSettings(ctx context.Context, target destination) error {
	written, err := w.writeGroupRestoreCondition(ctx, target.pod, target.fence(), podcontract.RestoreReasonInProgress, missingRestoreSettings)
	if err != nil {
		return err
	}
	if written != nil {
		emitPodEvent(ctx, w.clientset, logr.FromContextOrDiscard(ctx), written, snapshotEventComponent, corev1.EventTypeWarning, podcontract.RestoreReasonInProgress, missingRestoreSettings)
	}
	return nil
}

// reportNotificationResult records the result of the released member's own action.
func (w *groupRestorer) reportNotificationResult(ctx context.Context, d destination, m *restoreMember, required bool, err error) error {
	if err != nil {
		if errors.Is(err, errNotificationOwnershipUnknown) {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		switch classifyDestinationError(err) {
		case destinationChanged, destinationGone:
			return w.reportGroupRestoreOutcome(ctx, d.pod, w.outcomeFor(d, "", err))
		}
		return w.recordPostRestoreCleanup(ctx, d, err)
	}
	outcome := succeededOutcome(d,
		fmt.Sprintf("Restored member %s of PodGroupRestore %s into destination container %s", m.id, m.restore.Name, m.mapping.Destination))
	if required {
		outcome.notification = &restoreNotification{target: d, deadline: m.deadline}
	}
	return w.settleRestoreOutcome(ctx, d.pod, outcome)
}

// postRestoreGroupReason recovers the reason recorded with the cleanup intent.
func postRestoreGroupReason(pod *corev1.Pod) string {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == podcontract.GroupRestoreFailedCondition && condition.Status == corev1.ConditionTrue {
			return condition.Reason
		}
	}
	return ""
}

func (w *groupRestorer) recordPostRestoreCleanup(ctx context.Context, d destination, cause error) error {
	outcome := w.outcomeFor(d, postRestoreGroupReason(d.pod), cause)
	outcome.cleanup = &d
	w.rememberRestore(d.pod, outcome, &w.pending.reports)
	return w.settlePostRestoreCleanup(ctx, outcome)
}

func (w *groupRestorer) settlePostRestoreCleanup(ctx context.Context, outcome *restoreOutcome) error {
	d := *outcome.cleanup
	live, err := d.verifiedPod(ctx)
	switch classifyDestinationError(err) {
	case destinationChanged, destinationGone:
		return w.endAndReport(ctx, d.pod, outcome, err)
	}
	if err != nil {
		return fmt.Errorf("confirm the destination for post-restore cleanup: %w", err)
	}

	if !hasPostRestoreCleanup(live) {
		written, applied, err := w.status.RecordPostRestoreCleanup(ctx, live, d.pinnedFence(), outcome.message, outcome.groupReason)
		if err != nil {
			return fmt.Errorf("record pending post-restore cleanup: %w", err)
		}
		if !applied && !hasPostRestoreCleanup(written) {
			w.forgetGroupTarget(written.UID)
			return w.removeGroupRestoreFinalizer(ctx, written)
		}
		live = written
	}

	d.pod = live
	return w.endAndReport(ctx, live, outcome, d.EndReleased(ctx))
}

// rememberRestore keeps a report or a pending stop only while its Pod is in the
// informer. If deletion arrived before this worker finished, its event already
// cleared the old entry. Confirm the cache again after storing to close that race.
func (w *groupRestorer) rememberRestore(pod *corev1.Pod, outcome *restoreOutcome, pending *sync.Map) {
	pending.Store(pod.UID, outcome)
	cached, err := w.restorePodLister.Pods(pod.Namespace).Get(pod.Name)
	if apierrors.IsNotFound(err) || err == nil && cached.UID != pod.UID {
		w.forgetGroupTarget(pod.UID)
	}
}

func (w *groupRestorer) pendingRestoreOutcome(pod *corev1.Pod) *restoreOutcome {
	return w.pendingRestore(pod, &w.pending.reports)
}

func (w *groupRestorer) pendingRestoreStop(pod *corev1.Pod) *restoreOutcome {
	return w.pendingRestore(pod, &w.pending.stops)
}

// pendingRestore returns work only for the Pod and declaration it was saved for.
func (w *groupRestorer) pendingRestore(pod *corev1.Pod, pending *sync.Map) *restoreOutcome {
	held, ok := pending.Load(pod.UID)
	if !ok {
		return nil
	}
	outcome := held.(*restoreOutcome)
	if outcome.fence.Attempt != ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation]) ||
		(outcome.declaration != nil && !targetstatus.SameDeclaration(outcome.declaration, pod)) {
		return nil
	}
	return outcome
}

func (w *groupRestorer) applyGroupRestoreOutcome(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome) (*corev1.Pod, bool, error) {
	return w.status.Report(ctx, pod,
		outcome.fence,
		corev1.PodCondition{Status: outcome.status, Reason: outcome.reason, Message: outcome.message}, outcome.groupReason)
}

var errNotificationExpired = errors.New("notification success was not recorded before the restore deadline")

// settleRestoreOutcome sends an expired notification report to cleanup.
// A confirmed success always wins the fenced cleanup write.
func (w *groupRestorer) settleRestoreOutcome(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome) error {
	if outcome.cleanup != nil {
		return w.settlePostRestoreCleanup(ctx, outcome)
	}
	err := w.reportGroupRestoreOutcome(ctx, pod, outcome)
	if errors.Is(err, errNotificationExpired) && outcome.notification != nil {
		return w.recordPostRestoreCleanup(ctx, outcome.notification.target,
			postRestoreStepError(executor.StepPostRestore, errNotificationExpired))
	}
	return err
}

// writeRestoreOutcome limits each attempt to write a notification success,
// including the writer's conflict retries, to the original deadline.
func (w *groupRestorer) writeRestoreOutcome(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome) (*corev1.Pod, bool, error) {
	if outcome.notification == nil {
		return w.applyGroupRestoreOutcome(ctx, pod, outcome)
	}
	deadline := outcome.notification.deadline
	if ctx.Err() == nil && !w.now().Before(deadline) {
		return nil, false, errNotificationExpired
	}
	writeCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	written, applied, err := w.applyGroupRestoreOutcome(writeCtx, pod, outcome)
	if err != nil && ctx.Err() == nil &&
		(!w.now().Before(deadline) || errors.Is(writeCtx.Err(), context.DeadlineExceeded)) {
		return nil, false, errNotificationExpired
	}
	return written, applied, err
}

// reportGroupRestoreOutcome verifies the report's target and retains any write
// that needs to be retried. A confirmed write takes precedence over a later
// container change.
func (w *groupRestorer) reportGroupRestoreOutcome(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome) error {
	log := logr.FromContextOrDiscard(ctx)
	w.rememberRestore(pod, outcome, &w.pending.reports)
	live, found, err := w.targets.readClaimedGroupPod(ctx, pod, outcome.fence.Attempt)
	if err != nil {
		return err
	}
	if !found || (outcome.declaration != nil && !targetstatus.SameDeclaration(outcome.declaration, live)) {
		w.forgetGroupTarget(pod.UID)
		return nil
	}
	if live.DeletionTimestamp != nil || isRestoreTerminal(live) {
		w.forgetGroupTarget(pod.UID)
		return w.removeGroupRestoreFinalizer(ctx, live)
	}
	written, applied, err := w.writeRestoreOutcome(ctx, live, outcome)
	if errors.Is(err, errNotificationExpired) {
		return err
	}
	if !applied && err == nil && outcome.status == corev1.ConditionTrue && hasPostRestoreCleanup(written) {
		return errRestoreRequeue // The next live read resumes recorded cleanup.
	}
	if errors.Is(err, targetstatus.ErrContainerChanged) {
		live, found, readErr := w.targets.readClaimedGroupPod(ctx, pod, outcome.fence.Attempt)
		if readErr != nil {
			return readErr
		}
		if !found {
			w.forgetGroupTarget(pod.UID)
			return nil
		}
		if condition := findRestoredCondition(live); condition != nil && condition.Status == corev1.ConditionTrue {
			// The previous success landed before the container changed.
			written, applied, err = live, false, nil
		} else {
			outcome = w.outcomeFor(w.targets.forMember(live, nil, nil), "", err)
			w.rememberRestore(pod, outcome, &w.pending.reports)
			written, applied, err = w.applyGroupRestoreOutcome(ctx, live, outcome)
		}
	}
	switch {
	case errors.Is(err, targetstatus.ErrClaimChanged):
		w.forgetGroupTarget(pod.UID)
		log.Info("The restore Pod's claim changed; abandoning the report")
		return nil
	case errors.Is(err, targetstatus.ErrReplaced) || apierrors.IsNotFound(err):
		w.forgetGroupTarget(pod.UID)
		log.Info("The restore Pod is gone or was replaced; nothing to report on", "reason", outcome.reason)
		return nil
	case err != nil:
		log.Error(err, "Failed to record group restore status", "reason", outcome.reason)
		return err
	}
	w.forgetGroupTarget(pod.UID)
	return w.emitRestoreOutcomeAndRemoveFinalizer(ctx, log, written, outcome, applied)
}

// emitRestoreOutcomeAndRemoveFinalizer tells the owner of a confirmed report and removes the
// restore finalizer.
func (w *groupRestorer) emitRestoreOutcomeAndRemoveFinalizer(ctx context.Context, log logr.Logger, written *corev1.Pod, outcome *restoreOutcome, applied bool) error {
	eventType, reason := corev1.EventTypeWarning, outcome.reason
	if outcome.status == corev1.ConditionTrue {
		eventType = corev1.EventTypeNormal
	}
	if outcome.groupReason != "" {
		reason = outcome.groupReason
	}
	if condition := findRestoredCondition(written); applied && condition != nil && condition.Status == outcome.status && condition.Reason == outcome.reason {
		emitPodEvent(ctx, w.clientset, log, written, snapshotEventComponent, eventType, reason, outcome.message)
	}
	if err := w.removeGroupRestoreFinalizer(ctx, written); err != nil {
		log.Error(err, "Failed to remove restore protection finalizer")
		return err
	}
	return nil
}

// restoreStarted reports whether a group target records that its member
// started.
func restoreStarted(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == podcontract.RestoreStartedCondition && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// forgetGroupTarget drops what the agent holds for a restore Pod that is gone.
func (w *groupRestorer) forgetGroupTarget(uid ktypes.UID) {
	w.pending.reports.Delete(uid)
	w.pending.stops.Delete(uid)
}

func (w *groupRestorer) removeGroupRestoreFinalizer(ctx context.Context, pod *corev1.Pod) error {
	_, err := w.setRestoreFinalizer(ctx, pod, false)
	if err != nil && !apierrors.IsNotFound(err) && !errors.Is(err, targetstatus.ErrReplaced) {
		return fmt.Errorf("remove restore protection finalizer: %w", err)
	}
	return nil
}

func (w *groupRestorer) setRestoreFinalizer(ctx context.Context, pod *corev1.Pod, present bool) (*corev1.Pod, error) {
	target := w.targets.forMember(pod, nil, nil)
	return w.status.SetFinalizer(ctx, pod, target.fence(), restorePodFinalizer, present)
}

// restorePending keeps work that could not be written or settled. A group
// worker retains it across passes until the original Pod or claim is gone.
type restorePending struct {
	reports sync.Map
	stops   sync.Map
}

func (w *groupRestorer) groupPostRestoreAction(ctx context.Context, target destination, m *restoreMember, plan *restorePlan) error {
	if plan.postRestore == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return postRestoreStepError(executor.StepPostRestore,
			fmt.Errorf("the post-restore action for PodGroupRestore %s could not start: %w", m.restore.Name, err))
	}
	notification := groupNotification{
		destination: target,
		action:      plan.postRestore,
		target:      lifecyclehooks.PostRestoreTarget{Pod: target.pod, Container: m.mapping.Destination, ContainerID: target.id},
		warnFn:      postRestoreWarning(w.clientset, target.pod, m.mapping.Destination),
	}
	return retryGroupNotify(ctx, logr.FromContextOrDiscard(ctx), plan.postRestorePeriod, w.wait, notification)
}
