// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// podGroupRestoreGVR is the resource the restore side of pod groups watches.
var podGroupRestoreGVR = snapshotv1alpha1.GroupVersion.WithResource("podgrouprestores")

// uidIndex indexes the PodGroupRestores by UID, which a target's binding names.
const uidIndex = "byUID"

// podGroupRestoreResync re-delivers every PodGroupRestore, the backstop for a
// target whose pin arrived while its Pod was not in the cache yet.
const podGroupRestoreResync = 30 * time.Second

// checkPodGroupRestoresReadable lists one PodGroupRestore and reports whether
// startup must wait for its informer. A missing CRD leaves standalone work
// available while the informer retries. Credentials and permissions stay fatal;
// any other failure is left to the informer's retry and cache sync.
func (w *NodeController) checkPodGroupRestoresReadable(ctx context.Context) (bool, error) {
	resource := podGroupRestoreGVR.GroupResource().String()
	_, err := w.dynClient.Resource(podGroupRestoreGVR).List(ctx, metav1.ListOptions{Limit: 1})
	switch {
	case err == nil:
		return true, nil
	case apierrors.IsNotFound(err):
		w.log.Info("Waiting for the PodGroupRestore CRD; standalone work remains available", "resource", resource)
		return false, nil
	case apierrors.IsUnauthorized(err):
		return false, fmt.Errorf("the API server refused the agent's credentials when it listed %s: %w", resource, err)
	case apierrors.IsForbidden(err):
		return false, fmt.Errorf("pod groups need permission to list and watch %s in every namespace: %w", resource, err)
	}
	w.log.Error(err, "Cannot check that PodGroupRestores are readable; the informer tries again", "resource", resource)
	return true, nil
}

// startPodGroupRestoreInformer watches the PodGroupRestores, cluster-wide, and
// queues a target on this node whenever its PodGroupRestore changes, which is
// how a target learns that it was pinned.
func (w *NodeController) startPodGroupRestoreInformer() (cache.InformerSynced, error) {
	factory := dynamicinformer.NewDynamicSharedInformerFactory(w.dynClient, podGroupRestoreResync)
	informer := factory.ForResource(podGroupRestoreGVR).Informer()
	if err := informer.AddIndexers(cache.Indexers{uidIndex: func(obj any) ([]string, error) {
		accessor, err := meta.Accessor(obj)
		if err != nil {
			return nil, nil
		}
		return []string{string(accessor.GetUID())}, nil
	}}); err != nil {
		return nil, fmt.Errorf("index PodGroupRestores by UID: %w", err)
	}
	w.podGroups.restores = informer.GetIndexer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.enqueueGroupTargets,
		UpdateFunc: func(_, obj any) { w.enqueueGroupTargets(obj) },
		DeleteFunc: w.enqueueGroupTargets,
	}); err != nil {
		return nil, fmt.Errorf("add PodGroupRestore informer handler: %w", err)
	}
	go factory.Start(w.stopCh)
	return informer.HasSynced, nil
}

// enqueueGroupTargets queues each target of a PodGroupRestore that runs on
// this node and is bound to it.
func (w *NodeController) enqueueGroupTargets(obj any) {
	restore, ok := podGroupRestoreFromInformerObj(obj)
	if !ok || w.restorePodLister == nil {
		return
	}
	enqueue := func(name string, uid ktypes.UID) {
		pod, err := w.restorePodLister.Pods(restore.Namespace).Get(name)
		if err == nil && pod.UID == uid && pod.Spec.NodeName == w.config.NodeName {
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

// groupTargetRelevant reports whether this node serves the Pod's declared
// group restore or a claim that remains after the declaration was edited.
func (w *NodeController) groupTargetRelevant(pod *corev1.Pod) bool {
	_, declared := pod.Annotations[podcontract.RestoreFromGroupAnnotation]
	_, claimed := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
	return w.podGroups != nil && pod.Spec.NodeName == w.config.NodeName && (declared || claimed)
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

// fence returns the pinned Pod's UID, or the UID observed before pinning.
func fence(m *restoreMember, pod *corev1.Pod) ktypes.UID {
	if m != nil && m.pin != nil {
		return m.pin.Pod.UID
	}
	return pod.UID
}

// findGroupRestore serves cache hits, and confirms a cache miss against the
// API before treating a claim as orphaned.
func (w *NodeController) findGroupRestore(ctx context.Context, namespace string, uid ktypes.UID) (*snapshotv1alpha1.PodGroupRestore, error) {
	objs, err := w.podGroups.restores.ByIndex(uidIndex, string(uid))
	if err != nil {
		return nil, fmt.Errorf("look up PodGroupRestore %s: %w", uid, err)
	}
	for _, obj := range objs {
		if restore, ok := podGroupRestoreFromInformerObj(obj); ok && restore.Namespace == namespace {
			return restore, nil
		}
	}
	list := &snapshotv1alpha1.PodGroupRestoreList{}
	if err := w.client.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("confirm whether PodGroupRestore %s exists: %w", uid, err)
	}
	for i := range list.Items {
		if list.Items[i].UID == uid {
			return &list.Items[i], nil
		}
	}
	return nil, nil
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
func (w *NodeController) restoreSessionNode(m *restoreMember) group.SessionNode {
	return func(ctx context.Context) (string, error) {
		// An attempt update may queue this Pod while discovery still owns
		// its work item. Stop polling so that cleanup can run next.
		restore, err := w.findGroupRestore(ctx, m.restore.Namespace, m.attempt())
		if err != nil {
			return "", err
		}
		if reason, message := groupDestinationEndReason(restore, m, m.attempt()); reason != "" {
			return "", fmt.Errorf("%s: %w", message, group.ErrNoAttempt)
		}
		content, err := w.groupContentForRestore(ctx, m.restore)
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("%w: %w", err, group.ErrNoAttempt)
		}
		if err != nil {
			return "", err
		}
		if len(content.Spec.Members) > 0 {
			rankZero := content.Spec.Members[0].ID
			for _, member := range restore.Status.Members {
				if member.ID == rankZero {
					return member.NodeName, nil
				}
			}
		}
		return "", nil
	}
}

func (w *NodeController) groupContentForRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	ref := restore.Status.GroupContentRef
	if ref == nil {
		return nil, fmt.Errorf("PodGroupRestore %s has no bound group content", restore.Name)
	}
	return w.readGroupRestoreContent(ctx, *ref)
}

// restoreOutcome is the end of a group target's restore, as its report says.
type restoreOutcome struct {
	// fence is the UID the report is fenced on.
	fence, attempt ktypes.UID
	status         corev1.ConditionStatus
	// reason is nvidia.com/Restored's, one of the Pod contract's.
	reason, message string
	// groupReason, when set, goes on nvidia.com/GroupRestoreFailed: the
	// session's reason, or one of the agent's group checks.
	groupReason string
	// skipDestinationCleanup keeps a retry from touching a destination already
	// cleaned up or a container that replaced the pinned destination.
	skipDestinationCleanup bool
	// container is checked again when reporting success.
	container *snapshotv1alpha1.PodGroupRestoreContainerStatus
	// panicPod is the Pod as it was observed at a recovered queue panic.
	// Its declaration also fences a retry of a report on an unclaimed Pod.
	panicPod *corev1.Pod
}

func succeededOutcome(m *restoreMember, pod *corev1.Pod, message string) *restoreOutcome {
	return &restoreOutcome{fence: fence(m, pod), attempt: m.attempt(), status: corev1.ConditionTrue,
		reason: podcontract.RestoreReasonSucceeded, message: message, container: pinnedContainer(m)}
}

// refusedOutcome records a Pod the agent leaves as found.
func refusedOutcome(m *restoreMember, pod *corev1.Pod, message string) *restoreOutcome {
	return &restoreOutcome{fence: fence(m, pod), attempt: ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation]),
		status: corev1.ConditionFalse, reason: podcontract.RestoreReasonIncompatible, message: message}
}

func failedOutcome(m *restoreMember, pod *corev1.Pod, groupReason string, cause error) *restoreOutcome {
	return &restoreOutcome{fence: fence(m, pod), attempt: ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation]), status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed,
		message: cause.Error(), groupReason: groupReason}
}

func failedOutcomeWithoutCleanup(m *restoreMember, pod *corev1.Pod, cause error) *restoreOutcome {
	outcome := failedOutcome(m, pod, "", cause)
	outcome.skipDestinationCleanup = true
	return outcome
}

// groupCheckError is a failure of one of the agent's group checks, which
// goes on nvidia.com/GroupRestoreFailed with its reason.
type groupCheckError struct {
	reason string
	err    error
}

func (e *groupCheckError) Error() string { return e.err.Error() }
func (e *groupCheckError) Unwrap() error { return e.err }

func groupCheckFailed(reason, format string, args ...any) error {
	return &groupCheckError{reason: reason, err: fmt.Errorf(format, args...)}
}

// processGroupRestorePod serves a declared or claimed group restore on the
// Pod's queue key. Its return value requests a safety requeue.
func (w *NodeController) processGroupRestorePod(ctx, publicationCtx context.Context, pod *corev1.Pod) bool {
	claim, _, claimErr := podcontract.RestoreGroupClaimOf(pod.Annotations)
	// A conflicting declaration can prevent work from starting, but does
	// not revoke a claim that authorizes cleanup.
	if claimErr != nil {
		raw := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
		if strings.TrimSpace(raw) != "" {
			claim = ktypes.UID(raw)
		}
	}
	log := w.log.WithValues("pod", client.ObjectKeyFromObject(pod).String(), "attempt", claim)
	refuse := func(cause error) bool {
		return w.finishGroupRestore(ctx, log, pod, refusedOutcome(nil, pod, cause.Error())) != nil
	}
	if pod.DeletionTimestamp != nil {
		return w.removeRestoreFinalizerWithEvent(ctx, pod)
	}
	if claim == "" {
		if isRestoreTerminal(pod) {
			return w.removeRestoreFinalizerWithEvent(ctx, pod)
		}
		if outcome := w.pendingRestoreOutcome(pod); outcome != nil && outcome.panicPod != nil {
			if maps.Equal(pod.Annotations, outcome.panicPod.Annotations) &&
				maps.Equal(pod.Labels, outcome.panicPod.Labels) {
				return w.reportGroupRestoreWait(ctx, log, pod, outcome.reason, outcome.message)
			}
			w.podGroups.restoreOutcomes.Delete(pod.UID)
		}
		if claimErr == nil {
			_, claimErr = podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
		}
		if claimErr != nil {
			return refuse(claimErr)
		}
		return w.reportGroupRestoreWait(ctx, log, pod, podcontract.RestoreReasonGroupPending, "Waiting for the operator to claim this Pod")
	}

	restore, err := w.findGroupRestore(ctx, pod.Namespace, claim)
	if err != nil {
		log.Error(err, "Cannot look up the restore attempt; checking again")
		return true
	}
	var member *restoreMember
	if restore != nil {
		member = restoreMemberOf(restore, pod.UID)
	}
	reason, message := groupDestinationEndReason(restore, member, claim)
	if reason != "" {
		if outcome := w.pendingRestoreOutcome(pod); outcome != nil && outcome.skipDestinationCleanup {
			if w.restoreHandled(pod) {
				return w.removeRestoreFinalizerWithEvent(ctx, pod)
			}
			return w.finishGroupRestore(ctx, log, pod, outcome) != nil
		}
		released, retry := w.endGroupDestination(ctx, log, pod, restore, member, claim, reason, message)
		if released == nil {
			return retry
		}
		pod = released
	}
	if w.restoreHandled(pod) {
		return w.removeRestoreFinalizerWithEvent(ctx, pod)
	}
	if isRestoreSucceeded(pod) {
		return w.handleTerminalRestorePod(ctx, pod)
	}
	if outcome := w.pendingRestoreOutcome(pod); outcome != nil {
		if outcome.panicPod != nil {
			if reason == "" {
				// The operator needs the failure before it can end the attempt.
				return w.reportGroupRestoreWait(ctx, log, pod, outcome.reason, outcome.message)
			}
			// Cleanup confirmed release. Keep that decision across report
			// and finalizer retries, even if the container changes.
			saved := *outcome
			saved.skipDestinationCleanup = true
			outcome = &saved
		}
		return w.finishGroupRestore(ctx, log, pod, outcome) != nil
	}
	if isRestoreTerminal(pod) {
		return w.handleTerminalRestorePod(ctx, pod)
	}
	if claimErr != nil && reason == "" {
		return refuse(claimErr)
	}
	if member == nil {
		if reason != "" {
			if restore == nil && restoreStarted(pod) {
				cause := fmt.Errorf("cannot determine the outcome of the released member because PodGroupRestore %s was deleted; the post-restore action may already have run", claim)
				return w.finishGroupRestore(ctx, log, pod, failedOutcome(nil, pod, "", cause)) != nil
			}
			// The destination was already released and there is no remaining
			// member work to recover.
			return w.removeRestoreFinalizerWithEvent(ctx, pod)
		}
		return w.reportGroupRestoreWait(ctx, log, pod, podcontract.RestoreReasonGroupPending, "Waiting for the restore group to form")
	}
	log = log.WithValues("member", member.id)
	if member.pin != nil && restoreStarted(pod) {
		return w.recoverStartedGroupRestore(ctx, log, pod, member)
	}
	if reason != "" {
		return w.removeRestoreFinalizerWithEvent(ctx, pod)
	}
	if !isRestorePodActive(pod) {
		return w.handleGroupPreflightError(ctx, log, pod, member,
			fmt.Errorf("pod %s/%s is not eligible for restore in phase %s; expected Pending or Running", pod.Namespace, pod.Name, pod.Status.Phase))
	}
	if member.pin == nil {
		return w.reportGroupRestoreWait(ctx, log, pod, podcontract.RestoreReasonGroupPending, fmt.Sprintf("Waiting for PodGroupRestore %s to pin this Pod", member.restore.Name))
	}
	plan, containerID, err := w.preflightGroupRestore(ctx, pod, member)
	if err != nil {
		return w.handleGroupPreflightError(ctx, log, pod, member, err)
	}
	if err := w.addRestoreFinalizer(ctx, pod); err != nil {
		log.Error(err, "Failed to protect restore Pod")
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreFinalizerUpdateFailedReason, err.Error())
		return true
	}
	return w.runGroupRestore(ctx, publicationCtx, log, pod, member, plan, containerID)
}

// reportGroupRestoreWait writes a condition only when its explanation changes.
func (w *NodeController) reportGroupRestoreWait(ctx context.Context, log logr.Logger, pod *corev1.Pod, reason, message string) bool {
	if c := findRestoredCondition(pod); c != nil && c.Status == corev1.ConditionFalse && c.Reason == reason && c.Message == message {
		return false
	}
	return w.writeGroupRestoreCondition(ctx, log, pod, reason, message)
}

func (w *NodeController) writeGroupRestoreCondition(ctx context.Context, log logr.Logger, pod *corev1.Pod, reason, message string) bool {
	claim := ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation])
	_, err := targetstatus.Apply(ctx, w.clientset, pod, pod.UID, claim, targetstatus.RestoreFieldManager, nil, corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: reason, Message: message,
	})
	switch {
	case errors.Is(err, targetstatus.ErrReplaced) || apierrors.IsNotFound(err):
		w.forgetGroupTarget(pod.UID)
	case err != nil && !errors.Is(err, targetstatus.ErrClaimChanged):
		log.Error(err, "Failed to report the group restore state")
		return true
	}
	return false
}

// preflightGroupRestore checks a pinned target before it joins its attempt:
// the Pod and the container the NRI plugin prepared are the ones the operator
// pinned, and the member's artifact resolves and passes the compatibility
// gates. It returns the plan and the destination container's ID.
func (w *NodeController) preflightGroupRestore(ctx context.Context, pod *corev1.Pod, m *restoreMember) (*restorePlan, string, error) {
	containerID, err := w.checkGroupPin(ctx, pod, m)
	if err != nil {
		return nil, "", err
	}
	if err := podcontract.ValidateGroupTarget(pod, m.mapping); err != nil {
		return nil, "", err
	}
	content, target, err := w.groupRestoreContent(ctx, m)
	if err != nil {
		return nil, "", err
	}
	mappings := []podcontract.ContainerMapping{m.mapping}
	artifact, err := w.resolveRestoreArtifact(client.ObjectKeyFromObject(pod).String(), target, content)
	if err != nil {
		return nil, "", err
	}
	skipCompatCheck := w.skipCompatCheckRequested(pod)
	if err := w.preflightCompatibility(ctx, pod, artifact, mappings, skipCompatCheck); err != nil {
		return nil, "", err
	}
	postRestore, postRestorePeriod, err := planPostRestore(pod, mappings,
		postRestoreAction(content, target.SourceContainerName), w.hookExec, w.hookHTTP)
	if err != nil {
		return nil, "", err
	}
	return &restorePlan{
		artifact:          artifact,
		mappings:          mappings,
		skipCompatCheck:   skipCompatCheck,
		postRestore:       postRestore,
		postRestorePeriod: postRestorePeriod,
	}, containerID, nil
}

// checkGroupPin checks that the Pod, its IP and its destination container are
// the ones the operator pinned at admission. The agent restores only into the
// container it was pinned to, so a Pod or a container that changed since
// fails the member with PodIPChanged rather than restore with a stale map.
//
// pod comes from the agent's cache, which can lag behind the update the
// operator pinned from: an IP or a container ID the cache does not have yet is
// waited for, and a Pod, an IP or a container that differs from the pin fails
// the member only once the API server confirms it.
func (w *NodeController) checkGroupPin(ctx context.Context, pod *corev1.Pod, m *restoreMember) (string, error) {
	pinned := pinnedContainerID(m)
	if pinned == "" {
		return "", groupCheckFailed(snapshotv1alpha1.PodGroupReasonPodIPChanged,
			"PodGroupRestore %s pins no container %q", m.restore.Name, m.mapping.Destination)
	}
	containerID, err := w.matchPin(pod, m, pinned)
	if !errors.As(err, new(*groupCheckError)) {
		return containerID, err
	}
	return "", w.confirmPinMismatch(ctx, pod, m, pinned)
}

// matchPin compares pod with m's pin, whose destination container is pinned.
// It returns the destination container's ID when they match, a
// restorePendingError for an IP or a container ID that pod does not have yet,
// and PodIPChanged for a Pod, an IP or a container that differs.
func (w *NodeController) matchPin(pod *corev1.Pod, m *restoreMember, pinned string) (string, error) {
	pin, destination := m.pin, m.mapping.Destination
	current, err := w.checkRestoreIdentity(pod, pin.Pod.UID, pin.NodeName, destination, pinned,
		restoreContainerIDFromStatus(pod, destination))
	if err != nil {
		return "", &groupCheckError{reason: snapshotv1alpha1.PodGroupReasonPodIPChanged, err: err}
	}
	if pod.Status.PodIP == "" {
		return "", newRestorePendingError(podcontract.RestoreReasonGroupPending, "Waiting for the Pod's IP")
	}
	if err := targetstatus.CheckPodIP(pod, pin.TargetPodIP); err != nil {
		return "", &groupCheckError{reason: snapshotv1alpha1.PodGroupReasonPodIPChanged, err: err}
	}
	if current == "" {
		return "", newRestorePendingError(podcontract.RestoreReasonGroupPending, fmt.Sprintf("Waiting for container %s to run", destination))
	}
	return current, nil
}

// checkRestoreIdentity compares the Pod with its expected identity and the
// caller's kubelet observation. NRI can detect a replacement before kubelet
// reports it, or supply an ID when kubelet hasn't reported one yet.
func (w *NodeController) checkRestoreIdentity(pod *corev1.Pod, uid ktypes.UID, node, destination, expected, observed string) (string, error) {
	if pod.UID != uid {
		return "", fmt.Errorf("%w: the restore Pod is %s, expected %s", targetstatus.ErrReplaced, pod.UID, uid)
	}
	if pod.Spec.NodeName != node {
		return "", fmt.Errorf("%w: the restore Pod is on node %q, expected %q", targetstatus.ErrReplaced, pod.Spec.NodeName, node)
	}
	return w.checkRestoreContainerObservation(uid, destination, expected, observed)
}

// checkRestoreContainerObservation compares independent kubelet and NRI
// observations. An empty kubelet observation still allows NRI to prove a
// replacement when the API cannot be reached.
func (w *NodeController) checkRestoreContainerObservation(uid ktypes.UID, destination, expected, observed string) (string, error) {
	if started, ok := w.startedRestoreContainers.Load(restoreContainerKey(uid, destination)); ok {
		id := started.(string)
		if expected != "" && id != expected {
			return "", fmt.Errorf("%w: NRI saw container %q with ID %s, expected %s",
				targetstatus.ErrContainerChanged, destination, id, expected)
		}
		if observed == "" {
			return id, nil
		}
	}
	if observed != "" && snapshotruntime.StripCRIScheme(observed) != expected {
		return "", fmt.Errorf("%w: container %q is %s, expected %s", targetstatus.ErrContainerChanged, destination, observed, expected)
	}
	return snapshotruntime.StripCRIScheme(observed), nil
}

// confirmPinMismatch reads the Pod from the API server, once, for a target
// whose cached Pod differs from its pin. It fails the member with
// PodIPChanged only when the API server's Pod differs too; a Pod there that
// matches the pin waits for the cache, and a read that fails is tried again.
func (w *NodeController) confirmPinMismatch(ctx context.Context, pod *corev1.Pod, m *restoreMember, pinned string) error {
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return groupCheckFailed(snapshotv1alpha1.PodGroupReasonPodIPChanged, "the pinned restore Pod %s is gone", m.pin.Pod.UID)
	case err != nil:
		key := client.ObjectKeyFromObject(pod).String()
		w.log.Error(err, "Failed to read a restore Pod whose cached state is not the pinned one", "pod", key)
		return newRestorePendingError(podcontract.RestoreReasonGroupPending, fmt.Sprintf("Unable to read Pod %s; retrying", key))
	}
	if _, err := w.matchPin(live, m, pinned); err != nil {
		return err
	}
	return newRestorePendingError(podcontract.RestoreReasonGroupPending, "Waiting for the node agent to see the pinned Pod")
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

// groupRestoreContent resolves the member's artifact: the PodGroupSnapshot
// that the PodGroupRestore names, the member's PodSnapshot in its status, and
// that snapshot's content. The source container must be the one the target's
// mapping names.
func (w *NodeController) groupRestoreContent(ctx context.Context, m *restoreMember) (*snapshotv1alpha1.PodSnapshotContent, *restoreTarget, error) {
	groupContent, err := w.groupContentForRestore(ctx, m.restore)
	if err != nil {
		return nil, nil, err
	}
	if !slices.ContainsFunc(groupContent.Spec.Members, func(member snapshotv1alpha1.PodGroupSnapshotContentMember) bool {
		return member.ID == m.id
	}) {
		return nil, nil, fmt.Errorf("PodGroupSnapshotContent %s does not declare member %q", groupContent.Name, m.id)
	}
	content, err := w.readGroupMemberContent(ctx, groupContent, m.id)
	if err != nil {
		return nil, nil, err
	}
	if err := validatePodSnapshotContentForRestore(content); err != nil {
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

// handleGroupPreflightError reports a target that cannot restore yet, or at
// all. A dependency that is not ready leaves it waiting. Anything else fails
// the member on its Pod, as Snapshot found it. The member never joins its
// attempt: the coordinator ends the attempt with Refused once the group's
// status shows the member Failed, so its peers stop waiting for it.
func (w *NodeController) handleGroupPreflightError(ctx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember, cause error) bool {
	var pending *restorePendingError
	if errors.As(cause, &pending) {
		w.reportGroupRestoreWait(ctx, log, pod, podcontract.RestoreReasonGroupPending, pending.message)
		return true
	}
	var incompatible *compat.IncompatibleError
	if errors.As(cause, &incompatible) {
		reason := compat.Reasons(incompatible.Mismatches)
		w.logRestoreRefusal(pod, incompatible, reason)
		return w.finishGroupRestore(ctx, log, pod, refusedOutcome(m, pod, refusalMessage(reason))) != nil
	}
	groupReason := ""
	var check *groupCheckError
	if errors.As(cause, &check) {
		groupReason = check.reason
	}
	return w.finishGroupRestore(ctx, log, pod, failedOutcome(m, pod, groupReason, cause)) != nil
}

// groupRestoreRun is a group target's part in its attempt, for the executor.
type groupRestoreRun struct {
	member      *group.Member
	attempt     ktypes.UID
	targetPodIP string
	// recordMemberStarted records that the member started, once the attempt commits;
	// recorded is set once the record is written.
	recordMemberStarted func(context.Context) error
	recorded            atomic.Bool
}

// runGroupRestore restores a pinned target as its member's part in the
// group's restore. It joins the attempt and runs the restore; the attempt
// commits at the admitted barrier, and the member records that it started,
// with the fenced nvidia.com/RestoreStarted condition, before its first
// irreversible step. After the release barrier it writes restore-complete with
// the attempt's UID, leaves the attempt off the queue worker, and runs the
// member's post-restore action.
//
// A member that never started is left as Snapshot found it; one that started
// is failed, which ends its restored processes. The report carries the
// member's own failure, or the attempt's reason when the attempt ended, which
// also goes on nvidia.com/GroupRestoreFailed. The attempt's deadline alone
// bounds the member and its post-restore action, not restore.timeoutSeconds,
// so a member that runs out of time fails as the group does.
func (w *NodeController) runGroupRestore(ctx, publicationCtx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember, plan *restorePlan, containerID string) bool {
	restoreCtx, cancel := context.WithDeadline(ctx, m.deadline)
	defer cancel()
	destination := m.mapping.Destination

	g, err := w.joinAttempt(restoreCtx, m.attempt(), m.id, w.restoreSessionNode(m))
	if err != nil {
		if errors.Is(err, group.ErrNoAttempt) {
			return true
		}
		reason, ofGroup := joinFailureReason(err, m.deadline, w.nowFn())
		groupReason := ""
		if ofGroup {
			groupReason = reason
		}
		return w.finishGroupRestore(ctx, log, pod, failedOutcome(m, pod, groupReason,
			fmt.Errorf("join the pod group's attempt (%s): %w", reason, err))) != nil
	}
	log.Info("Joined the pod group's attempt", "rank", g.Rank())

	current := pod
	op := w.newRestoreOperation(pod, plan, destination, containerID, time.Now())
	run := &groupRestoreRun{member: g, attempt: m.attempt(), targetPodIP: m.pin.TargetPodIP}
	container := pinnedContainer(m)
	checkPin := func(current *corev1.Pod) error {
		_, err := w.matchPin(current, m, containerID)
		return err
	}
	run.recordMemberStarted = func(ctx context.Context) error {
		started, err := targetstatus.ApplyWithPodIP(ctx, w.clientset, current, fence(m, pod), m.attempt(), targetstatus.StartedFieldManager, container, m.pin.TargetPodIP, checkPin, corev1.PodCondition{
			Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, Reason: "RestoreStarted",
			Message: "Every member of the pod group passed admission; restoring this member",
		})
		if err != nil {
			return fmt.Errorf("record that the member started: %w", err)
		}
		run.recorded.Store(true)
		current = started
		inProgress, err := targetstatus.ApplyWithPodIP(ctx, w.clientset, current, fence(m, pod), m.attempt(), targetstatus.RestoreFieldManager, container, m.pin.TargetPodIP, checkPin, corev1.PodCondition{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
			Message: fmt.Sprintf("Restoring member %s of PodGroupRestore %s from PodSnapshot %s", m.id, m.restore.Name, plan.artifact.SnapshotName),
		})
		if err != nil {
			return fmt.Errorf("report the restore in progress: %w", err)
		}
		current = inProgress
		return nil
	}
	op.group = run
	emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeNormal, restoreRequestedReason,
		fmt.Sprintf("Restore requested from PodSnapshot %s for destination %s, as member %s of PodGroupRestore %s",
			plan.artifact.SnapshotName, destination, m.id, m.restore.Name))

	outcome := w.restoreGroupMember(ctx, restoreCtx, publicationCtx, log, current, m, op, run)
	if outcome == nil {
		return false
	}
	return w.finishGroupRestore(ctx, log, current, outcome) != nil
}

// restoreGroupMember restores and releases a member, then runs its post-restore
// action. It returns nil when the next agent must resume the action.
func (w *NodeController) restoreGroupMember(
	ctx, restoreCtx, publicationCtx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember, op *restoreOperation, run *groupRestoreRun,
) *restoreOutcome {
	if outcome := w.restoreAndReleaseGroupMember(ctx, restoreCtx, publicationCtx, log, pod, m, op, run); outcome != nil {
		return outcome
	}
	if ctx.Err() != nil {
		// The next agent resolves the outcome from the recorded start and
		// any release marker published during the drain.
		return nil
	}
	w.leaveAttempt(ctx, log, run.member)
	if err := op.runGroupPostRestore(ctx, restoreCtx, m); err != nil {
		if errors.Is(err, errRestoreInterrupted) {
			return nil
		}
		return failedOutcomeWithoutCleanup(m, pod, err)
	}
	return succeededOutcome(m, pod, fmt.Sprintf("Restored member %s of PodGroupRestore %s into destination container %s",
		m.id, m.restore.Name, m.mapping.Destination))
}

// restoreAndReleaseGroupMember handles failures and panics before release.
// A nil outcome means the member was released or the agent is shutting down.
func (w *NodeController) restoreAndReleaseGroupMember(
	ctx, restoreCtx, publicationCtx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember, op *restoreOperation, run *groupRestoreRun,
) (outcome *restoreOutcome) {
	checkIdentity := func(ctx context.Context) error {
		live, err := w.readClaimedGroupPod(ctx, pod, m.attempt())
		if err != nil {
			_, observedErr := w.checkRestoreContainerObservation(pod.UID, op.destination, op.containerID, "")
			return errors.Join(fmt.Errorf("read the claimed restore Pod: %w", err), observedErr)
		}
		if live == nil {
			return fmt.Errorf("%w: the original claimed restore Pod is gone or its claim changed", targetstatus.ErrReplaced)
		}
		return w.checkGroupDestination(live, pinnedContainer(m), op.containerID)
	}
	failStarted := func(cause error, groupReason string) *restoreOutcome {
		err := op.failRestoreWithCheck(ctx, cause, func() error { return checkIdentity(ctx) })
		if errors.Is(err, errRestoreInterrupted) {
			return nil
		}
		failed := failedOutcome(m, pod, groupReason, err)
		failed.skipDestinationCleanup = restoreDestinationChanged(err)
		return failed
	}
	defer recoverPanic(op.log, "group restore", func(err error) {
		if ctx.Err() != nil {
			return
		}
		run.member.FailAttempt(ctx, log)
		if run.recorded.Load() {
			outcome = failStarted(err, "")
		} else {
			outcome = failedOutcome(m, pod, "", err)
		}
	}, "destination", op.destination)
	restored, err := op.executeRestore(restoreCtx)
	if err != nil {
		var incompatible *compat.IncompatibleError
		if errors.As(err, &incompatible) {
			// Refused before the commit: the placeholder is left running.
			reason := compat.Reasons(incompatible.Mismatches)
			w.logRestoreRefusal(pod, incompatible, reason)
			return refusedOutcome(m, pod, refusalMessage(reason))
		}
		var cleanupErr *executor.RestoreCleanupError
		if !errors.As(err, &cleanupErr) {
			if ctx.Err() != nil {
				return nil
			}
			run.member.FailAttempt(ctx, log)
			if errors.Is(err, targetstatus.ErrClaimChanged) {
				return failedOutcome(m, pod, "", err)
			}
			if errors.Is(err, targetstatus.ErrContainerChanged) || errors.Is(err, executor.ErrRestoreContainerChanged) {
				return failedOutcomeWithoutCleanup(m, pod, err)
			}
			if errors.Is(err, targetstatus.ErrPodIPChanged) {
				return failedOutcome(m, pod, snapshotv1alpha1.PodGroupReasonPodIPChanged, err)
			}
			if run.recorded.Load() {
				return failStarted(err, attemptEndReason(err, m.deadline, w.nowFn()))
			}
			logWithStep(op.log, err).Error(err, "Restore failed before the member started; leaving the Pod as found")
			return failedOutcome(m, pod, attemptEndReason(err, m.deadline, w.nowFn()), err)
		}
		logWithStep(op.log, err).Error(cleanupErr, "Restore completed with cleanup errors")
		emitPodEvent(ctx, w.clientset, op.log, pod, snapshotEventComponent, corev1.EventTypeWarning, "RestoreCleanupFailed", cleanupErr.Error())
	}
	// The executor may finish cleanup after its release barrier crossed the
	// deadline. The destination is still unreleased until this agent writes
	// restore-complete.
	releaseCtx, cancel := context.WithDeadlineCause(publicationCtx, m.deadline, errGroupReleaseDeadline)
	defer cancel()

	if err := op.completeRestore(ctx, releaseCtx, restored, checkIdentity, func() error { return m.releaseDeadline(w.nowFn()) }); err != nil {
		if errors.Is(err, errRestoreInterrupted) {
			return nil
		}
		if restoreDestinationChanged(err) {
			run.member.FailAttempt(ctx, log)
			return failedOutcomeWithoutCleanup(m, pod, err)
		}
		if errors.Is(err, errGroupReleaseDeadline) {
			// Only the coordinator records the group deadline outcome. Keep
			// the connection open until the coordinator ends the attempt.
			w.finishAttemptInBackground(ctx, log, run.member.Attempt(), run.member.WaitForEnd)
			return failStarted(err, snapshotv1alpha1.PodGroupReasonDeadlineExceeded)
		}
		run.member.FailAttempt(ctx, log)
		return failedOutcome(m, pod, "", err)
	}
	return nil
}

var errGroupReleaseDeadline = errors.New("restore deadline passed before release")

// releaseDeadline checks whether the member may still publish its release.
func (m *restoreMember) releaseDeadline(now time.Time) error {
	if now.Before(m.deadline) {
		return nil
	}
	return fmt.Errorf("PodGroupRestore %s: %w", m.restore.Name, errGroupReleaseDeadline)
}

// recoverStartedGroupRestore serves a target that had started when this agent
// restarted. CRIU may already have run into it, so it never runs again. What
// is on the node decides first, and the API is read only for what a released
// member has left:
//
//   - restore-complete proves a release only in the container the
//     PodGroupRestore pinned. The control volume outlives the container, so a
//     replaced container still has the file, although nothing restored runs
//     in it; the member fails.
//   - A member without restore-complete fails, without reading its snapshot.
//   - A released member keeps running, and at most its post-restore action is
//     left. Its snapshot is read for that action alone, within the attempt's
//     deadline: a read that fails is tried again until the deadline. A read
//     still failing then, a snapshot that is gone, or an action that cannot
//     be planned fails the member as a failed post-restore action does. A
//     member with no action succeeds.
func (w *NodeController) recoverStartedGroupRestore(ctx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember) bool {
	live, err := w.readClaimedGroupPod(ctx, pod, m.attempt())
	if err != nil {
		log.Error(err, "Cannot confirm the pinned restore Pod; checking again")
		return true
	}
	if live == nil {
		return false
	}
	if isRestoreTerminal(live) {
		return w.handleTerminalRestorePod(ctx, live)
	}
	pod = live
	destination := m.mapping.Destination
	pinned := pinnedContainerID(m)
	replaced := func(err error) bool {
		cause := fmt.Errorf("the agent restarted after the member started, and its container was replaced: %w; "+
			"a restore-complete left in its control volume proves nothing, and a member that started is never restored again", err)
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning, reasonRestoreInterrupted, cause.Error())
		return w.finishGroupRestore(ctx, log, pod, failedOutcomeWithoutCleanup(m, pod, cause)) != nil
	}
	if err := w.checkGroupDestination(pod, pinnedContainer(m), pinned); err != nil {
		return replaced(err)
	}
	plan := &restorePlan{artifact: &restoreArtifact{}, mappings: []podcontract.ContainerMapping{m.mapping}}
	op := w.newRestoreOperation(pod, plan, destination, pinned, time.Now())
	podUID, err := op.controlVolumePodUID(ctx)
	if err != nil {
		log.Error(err, "Cannot identify the interrupted member's control volume; checking again")
		return true
	}
	released, markerErr := w.groupDestinationReleasedOnHost(podUID, destination, m.attempt())
	// The control file is shared by every container of this Pod. Recheck
	// the live claim and pin before treating the file as release proof.
	live, err = w.readClaimedGroupPod(ctx, pod, m.attempt())
	if err != nil {
		log.Error(err, "Cannot confirm the pinned restore Pod; checking again")
		return true
	}
	if live == nil {
		return false
	}
	if isRestoreTerminal(live) {
		return w.handleTerminalRestorePod(ctx, live)
	}
	pod = live
	if pinErr := w.checkGroupDestination(pod, pinnedContainer(m), pinned); pinErr != nil {
		return replaced(pinErr)
	}
	exited := groupDestinationExited(pod, destination, pinned)
	if errors.Is(markerErr, fs.ErrNotExist) && !exited {
		exited = w.pinnedContainerExited(ctx, pinned)
	}
	if exited && errors.Is(markerErr, fs.ErrNotExist) {
		outcome := failedOutcome(m, pod, "", errors.New(groupControlVolumeMissing))
		outcome.skipDestinationCleanup = true
		return w.finishGroupRestore(ctx, log, pod, outcome) != nil
	}
	if markerErr != nil {
		log.Error(markerErr, "Cannot tell whether the interrupted member was released; checking again")
		return true
	}
	if !released {
		cause := errors.New("the agent restarted after the member started, before its release; a member that started is never restored again")
		if !exited {
			cause = errors.Join(cause, op.endRestoreDestination(ctx, podUID))
		}
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning, reasonRestoreInterrupted, cause.Error())
		return w.finishGroupRestore(ctx, log, pod, failedOutcome(m, pod, "", cause)) != nil
	}

	planErr := w.planRecoveredPostRestore(ctx, log, pod, m, op)
	if err := w.checkGroupDestination(pod, pinnedContainer(m), pinned); err != nil {
		return replaced(err)
	}
	if planErr != nil {
		if errors.As(planErr, new(*restorePendingError)) {
			return true
		}
		err := op.failGroupPostRestore(ctx, planErr)
		if errors.Is(err, errRestoreInterrupted) {
			return false
		}
		return w.finishGroupRestore(ctx, log, pod, failedOutcomeWithoutCleanup(m, pod, err)) != nil
	}
	postCtx, cancel := context.WithDeadline(ctx, m.deadline)
	defer cancel()
	if err := op.runGroupPostRestore(ctx, postCtx, m); err != nil {
		if errors.Is(err, errRestoreInterrupted) {
			return false
		}
		return w.finishGroupRestore(ctx, log, pod, failedOutcomeWithoutCleanup(m, pod, err)) != nil
	}
	if err := w.checkGroupDestination(pod, pinnedContainer(m), pinned); err != nil {
		return replaced(err)
	}
	return w.finishGroupRestore(ctx, log, pod, succeededOutcome(m, pod,
		fmt.Sprintf("Restored member %s of PodGroupRestore %s into destination container %s", m.id, m.restore.Name, destination))) != nil
}

// planRecoveredPostRestore reads a released member's post-restore action into
// op, from its snapshot. It returns a restorePendingError while a read fails
// before the attempt's deadline, so the target tries again. Past the deadline,
// for a snapshot that is gone or is another object, or for an action that
// cannot be planned, it returns the post-restore step's failure: without the
// action's settings the agent can neither run it nor tell that there is none.
func (w *NodeController) planRecoveredPostRestore(ctx context.Context, log logr.Logger, pod *corev1.Pod, m *restoreMember, op *restoreOperation) error {
	content, target, err := w.groupRestoreContent(ctx, m)
	var pending *restorePendingError
	if errors.As(err, &pending) {
		if w.nowFn().Before(m.deadline) {
			log.Info("Cannot read the released member's snapshot yet; checking again", "reason", pending.message)
			return err
		}
		return postRestoreStepError(executor.StepCheckPostRestore,
			fmt.Errorf("the deadline of PodGroupRestore %s passed before the released member's post-restore action could be read: %s",
				m.restore.Name, pending.message))
	}
	if err == nil {
		op.artifact = &restoreArtifact{SnapshotName: target.SnapshotName, ContentUID: target.ContentUID, SourceContainerName: target.SourceContainerName}
		op.postRestore, op.postRestorePeriod, err = planPostRestore(pod, []podcontract.ContainerMapping{m.mapping},
			postRestoreAction(content, target.SourceContainerName), w.hookExec, w.hookHTTP)
	}
	if err != nil {
		return postRestoreStepError(executor.StepCheckPostRestore,
			fmt.Errorf("cannot read the released member's post-restore action: %w", err))
	}
	return nil
}

// pendingRestoreOutcome returns the outcome this agent holds for pod, or nil.
func (w *NodeController) pendingRestoreOutcome(pod *corev1.Pod) *restoreOutcome {
	held, ok := w.podGroups.restoreOutcomes.Load(pod.UID)
	if !ok {
		return nil
	}
	outcome := held.(*restoreOutcome)
	if outcome.attempt != ktypes.UID(pod.Annotations[podcontract.RestoreGroupUIDAnnotation]) {
		if outcome.attempt == "" && outcome.panicPod != nil {
			w.podGroups.restoreOutcomes.Delete(pod.UID)
		}
		return nil
	}
	return outcome
}

// recordGroupRestoreOutcome keeps the report so a retry resends it.
func (w *NodeController) recordGroupRestoreOutcome(ctx context.Context, pod *corev1.Pod, outcome *restoreOutcome) (*corev1.Pod, error) {
	w.podGroups.restoreOutcomes.Store(pod.UID, outcome)
	message := strings.ReplaceAll(outcome.message, "\n", " ")
	conditions := []corev1.PodCondition{{
		Type: podcontract.RestoredCondition, Status: outcome.status, Reason: outcome.reason, Message: message,
	}}
	if outcome.groupReason != "" {
		conditions = append(conditions, corev1.PodCondition{
			Type: podcontract.GroupRestoreFailedCondition, Status: corev1.ConditionTrue, Reason: outcome.groupReason, Message: message,
		})
	}
	return targetstatus.Apply(ctx, w.clientset, pod, outcome.fence, outcome.attempt,
		targetstatus.RestoreFieldManager, outcome.container, conditions...)
}

// finishGroupRestore writes a group target's final report, fenced, and then
// marks the Pod handled, tells its owner, and lifts the restore finalizer.
// A Pod that is gone or was replaced has nothing to report on.
func (w *NodeController) finishGroupRestore(ctx context.Context, log logr.Logger, pod *corev1.Pod, outcome *restoreOutcome) error {
	alreadyReported := w.restoreHandled(pod)
	if outcome.groupReason != "" && outcome.status == corev1.ConditionFalse {
		if held := w.pendingRestoreOutcome(pod); held != nil && held.status == corev1.ConditionFalse {
			memberReport := *held
			memberReport.groupReason = outcome.groupReason
			memberReport.skipDestinationCleanup = memberReport.skipDestinationCleanup || outcome.skipDestinationCleanup
			outcome = &memberReport
		} else if isRestoreTerminal(pod) && !isRestoreSucceeded(pod) {
			// After restart, the live condition holds the member's report.
			previous := findRestoredCondition(pod)
			memberReport := *outcome
			memberReport.status, memberReport.reason, memberReport.message = previous.Status, previous.Reason, previous.Message
			outcome = &memberReport
			alreadyReported = true
		}
	}
	written, err := w.recordGroupRestoreOutcome(ctx, pod, outcome)
	if errors.Is(err, targetstatus.ErrContainerChanged) {
		live, readErr := w.readClaimedGroupPod(ctx, pod, outcome.attempt)
		if readErr != nil {
			return readErr
		}
		if live == nil {
			w.podGroups.restoreOutcomes.Delete(pod.UID)
			return nil
		}
		if condition := findRestoredCondition(live); condition != nil && condition.Status == corev1.ConditionTrue {
			// The previous success landed before the container changed.
			written, err = live, nil
		} else {
			outcome = failedOutcomeWithoutCleanup(nil, live, err)
			written, err = w.recordGroupRestoreOutcome(ctx, live, outcome)
		}
	}
	switch {
	case errors.Is(err, targetstatus.ErrClaimChanged):
		w.podGroups.restoreOutcomes.Delete(pod.UID)
		log.Info("The restore Pod's claim changed; abandoning the report")
		return nil
	case errors.Is(err, targetstatus.ErrReplaced) || apierrors.IsNotFound(err):
		w.forgetGroupTarget(pod.UID)
		log.Info("The restore Pod is gone or was replaced; nothing to report on", "reason", outcome.reason)
		return nil
	case err != nil:
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason,
			fmt.Sprintf("Failed to record %s restore status: %v", outcome.reason, err))
		return err
	}
	w.markRestoreHandled(pod)
	eventType, reason := corev1.EventTypeWarning, outcome.reason
	if outcome.status == corev1.ConditionTrue {
		eventType = corev1.EventTypeNormal
	}
	if outcome.groupReason != "" {
		reason = outcome.groupReason
	}
	if outcome.status == corev1.ConditionTrue || (!alreadyReported && !isRestoreSucceeded(written)) {
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, eventType, reason, outcome.message)
	}
	if err := w.removeRestoreFinalizer(ctx, pod); err != nil {
		log.Error(err, "Failed to remove restore protection finalizer")
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreFinalizerUpdateFailedReason, err.Error())
		return err
	}
	return nil
}

// failGroupRestoreAfterPanic reports a panic on a group target, fenced. If
// the report still fails, the queue retries the saved outcome.
func (w *NodeController) failGroupRestoreAfterPanic(ctx context.Context, pod *corev1.Pod, cause error) bool {
	outcome := failedOutcome(nil, pod, "", cause)
	outcome.panicPod = pod.DeepCopy()
	if outcome.attempt == "" {
		outcome.reason = podcontract.RestoreReasonGroupPending
	}
	w.podGroups.restoreOutcomes.Store(pod.UID, outcome)
	// Apply even if the cached condition matches. A Pod deleted while its
	// worker was running has no later event to discard the saved outcome.
	for range panicStatusRetries {
		if !w.writeGroupRestoreCondition(ctx, w.log, pod, outcome.reason, outcome.message) {
			return false
		}
	}
	return true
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
func (w *NodeController) forgetGroupTarget(uid ktypes.UID) {
	if w.podGroups != nil {
		w.podGroups.restoreOutcomes.Delete(uid)
	}
}

// groupAttempt is the attempt a restore releases its member in, written to
// restore-complete, or "" for a Pod restored on its own.
func (op *restoreOperation) groupAttempt() ktypes.UID {
	if op.group == nil {
		return ""
	}
	return op.group.attempt
}
