// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// The parts of reconciling that both kinds of pod group share: the in-use
// finalizer, the status patch and its events, the requeue rule, and the node
// agent gate of admission. Each reconciler keeps its own short Reconcile
// sequence: observe, derive, record, act.

const (
	// podGroupProtocolVersion is the group protocol version this operator
	// speaks. Admission requires the agent on every member's node to list it.
	podGroupProtocolVersion = "v1"
)

// addPodGroupFinalizer adds the in-use finalizer to a group when absent,
// reporting added=true when it updated the group; the resulting watch event
// reconciles it again.
func addPodGroupFinalizer(ctx context.Context, writer client.Writer, group client.Object) (bool, error) {
	if controllerutil.ContainsFinalizer(group, snapshotv1alpha1.PodGroupInUseFinalizer) {
		return false, nil
	}
	original := group.DeepCopyObject().(client.Object)
	controllerutil.AddFinalizer(group, snapshotv1alpha1.PodGroupInUseFinalizer)
	if err := writer.Patch(ctx, group, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, fmt.Errorf("add finalizer %s: %w", snapshotv1alpha1.PodGroupInUseFinalizer, err)
	}
	return true, nil
}

// removePodGroupFinalizer removes the in-use finalizer from a group being
// deleted, once its kind's rules release it.
func removePodGroupFinalizer(ctx context.Context, writer client.Writer, group client.Object) error {
	original := group.DeepCopyObject().(client.Object)
	controllerutil.RemoveFinalizer(group, snapshotv1alpha1.PodGroupInUseFinalizer)
	if err := writer.Patch(ctx, group, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("remove finalizer %s: %w", snapshotv1alpha1.PodGroupInUseFinalizer, err)
	}
	return nil
}

// patchPodGroupStatus patches the status of group, which holds its new status,
// from original, then records an event for each transition from the
// conditions previous to next. The patch carries the resourceVersion it was
// derived from, so a status derived from a stale cache is refused instead of
// rewriting a Failed reason recorded since; the conflict requeues. On success
// group holds the patched object.
func patchPodGroupStatus(
	ctx context.Context,
	writer client.SubResourceWriter,
	recorder record.EventRecorder,
	original, group client.Object,
	previous, next []metav1.Condition,
) error {
	if err := writer.Patch(ctx, group, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("patch the status of %q: %w", group.GetName(), err)
	}
	for _, e := range podGroupTransitions(previous, next) {
		recorder.Event(group, e.eventType, e.reason, e.message)
	}
	return nil
}

// confirmPodGroupWork fences new work on the reconciled version. Status
// writers wait for their watch event before reaching this step.
func confirmPodGroupWork[T client.Object](
	ctx context.Context, reader client.Reader, group, live T, acceptsWork func(T) bool,
) (bool, error) {
	key := client.ObjectKeyFromObject(group)
	err := reader.Get(ctx, key, live)
	var reason string
	switch {
	case apierrors.IsNotFound(err):
		reason = "group not found"
	case err != nil:
		return false, fmt.Errorf("confirm %T %s before creating group work: %w", group, key, err)
	case live.GetUID() != group.GetUID():
		reason = "group UID changed"
	case !acceptsWork(live):
		reason = "group no longer accepts work"
	case live.GetResourceVersion() != group.GetResourceVersion():
		reason = "group resourceVersion changed"
	default:
		return true, nil
	}
	log.FromContext(ctx).V(1).Info("Skip pod group work", "group", key, "reason", reason)
	return false, nil
}

// podGroupRequeue schedules the deadline for unfinished work. Dependency
// watches requeue waits before the deadline.
func podGroupRequeue(deadline, now time.Time, members []podGroupMemberView) time.Duration {
	for _, member := range members {
		if !member.done && !member.failed {
			return max(0, deadline.Sub(now))
		}
	}
	return 0
}

// podGroupDeadlineRequeue uses the remaining wall time to schedule the
// deadline. If it passed during the reads, requeue immediately to observe it.
func podGroupDeadlineRequeue(deadline, observedAt time.Time, members []podGroupMemberView) time.Duration {
	if podGroupRequeue(deadline, observedAt, members) == 0 {
		return 0
	}
	return requeueAtPodGroupDeadline(deadline)
}

// requeueAtPodGroupDeadline keeps the delay positive because a nonpositive
// RequeueAfter would leave a crossed deadline waiting for an unrelated event.
func requeueAtPodGroupDeadline(deadline time.Time) time.Duration {
	return max(time.Nanosecond, time.Until(deadline))
}

// podGroupAgentEvents wakes waiting groups when an agent can change admission.
func podGroupAgentEvents(namespace string, selector labels.Selector) predicate.Predicate {
	matches := func(obj client.Object) bool {
		return obj.GetNamespace() == namespace && selector.Matches(labels.Set(obj.GetLabels()))
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, pod := e.ObjectOld.(*corev1.Pod), e.ObjectNew.(*corev1.Pod)
			wasAgent, isAgent := matches(oldPod), matches(pod)
			return wasAgent != isAgent || (isAgent &&
				(oldPod.Spec.NodeName != pod.Spec.NodeName ||
					isPodReady(oldPod) != isPodReady(pod) ||
					!maps.Equal(oldPod.Annotations, pod.Annotations) ||
					oldPod.DeletionTimestamp.IsZero() != pod.DeletionTimestamp.IsZero()))
		},
	}
}

// podGroupsWaitingForAgents finds groups blocked by their node agents.
func podGroupsWaitingForAgents(ctx context.Context, reader client.Reader, list client.ObjectList) []reconcile.Request {
	return listRequests(ctx, reader, list, client.MatchingFields{podGroupAgentWaitField: "true"})
}

// listRequests maps an indexed cache list to reconcile keys.
func listRequests(ctx context.Context, reader client.Reader, list client.ObjectList, opts ...client.ListOption) []reconcile.Request {
	if err := reader.List(ctx, list, opts...); err != nil {
		log.FromContext(ctx).Error(err, "List watch dependents", "kind", fmt.Sprintf("%T", list))
		return nil
	}
	var requests []reconcile.Request
	if err := meta.EachListItem(list, func(obj runtime.Object) error {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(obj.(client.Object))})
		return nil
	}); err != nil {
		log.FromContext(ctx).Error(err, "Read watch dependents", "kind", fmt.Sprintf("%T", list))
		return nil
	}
	return requests
}

func appendDistinctRequests(requests []reconcile.Request, extra ...reconcile.Request) []reconcile.Request {
	for _, req := range extra {
		if !slices.Contains(requests, req) {
			requests = append(requests, req)
		}
	}
	return requests
}

// setPodGroupObservedGeneration associates derived conditions with the spec
// generation used to compute them. All three pod-group specs are immutable.
func setPodGroupObservedGeneration(conditions []metav1.Condition, generation int64) {
	for i := range conditions {
		conditions[i].ObservedGeneration = generation
	}
}

// waitForPodGroupAgents returns admission's AgentNotReady wait, naming in node
// order each node whose node agent is not ready for groups and why, or nil
// once every agent is. The agent Pods are those in namespace that selector
// matches. An agent's Pod must be Ready, must not be terminating, and must
// advertise podGroupProtocolVersion. Every agent Pod on a node must pass, so an
// agent being replaced by an older one never passes.
func waitForPodGroupAgents(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	selector labels.Selector,
	nodes map[string]struct{},
) (*podGroupAdmission, error) {
	agents := &corev1.PodList{}
	if err := reader.List(ctx, agents,
		client.InNamespace(namespace),
		client.MatchingLabelsSelector{Selector: selector},
	); err != nil {
		return nil, fmt.Errorf("list node agent Pods: %w", err)
	}
	slices.SortFunc(agents.Items, func(a, b corev1.Pod) int {
		return strings.Compare(a.Name, b.Name)
	})
	agentsByNode := make(map[string][]*corev1.Pod, len(agents.Items))
	for i := range agents.Items {
		agent := &agents.Items[i]
		agentsByNode[agent.Spec.NodeName] = append(agentsByNode[agent.Spec.NodeName], agent)
	}

	var blocked []string
	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		if why := agentNotReadyForGroups(agentsByNode[node]); why != "" {
			blocked = append(blocked, fmt.Sprintf("node %q: %s", node, why))
		}
	}
	if len(blocked) == 0 {
		return nil, nil
	}
	return &podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonAgentNotReady,
		fmt.Sprintf("waiting for the node agent on %d node(s): %s", len(blocked), strings.Join(blocked, "; "))}, nil
}

// agentNotReadyForGroups says why the first unready agent Pod in name order
// cannot serve a group member. It returns "" when every agent is ready.
func agentNotReadyForGroups(agents []*corev1.Pod) string {
	if len(agents) == 0 {
		return "no node agent Pod runs on it"
	}
	for _, agent := range agents {
		protocols, advertised := agent.Annotations[snapshotv1alpha1.PodGroupProtocolsAnnotation]
		switch {
		case !agent.DeletionTimestamp.IsZero():
			return fmt.Sprintf("agent Pod %q is terminating", agent.Name)
		case !isPodReady(agent):
			return fmt.Sprintf("agent Pod %q is not Ready", agent.Name)
		case !advertised:
			return fmt.Sprintf("agent Pod %q does not support pod groups", agent.Name)
		case !slices.Contains(splitProtocols(protocols), podGroupProtocolVersion):
			return fmt.Sprintf("agent Pod %q supports group protocols %q, not %s", agent.Name, protocols, podGroupProtocolVersion)
		}
	}
	return ""
}

// splitProtocols splits a PodGroupProtocolsAnnotation value, such as "v1,v2".
func splitProtocols(value string) []string {
	protocols := strings.Split(value, ",")
	for i := range protocols {
		protocols[i] = strings.TrimSpace(protocols[i])
	}
	return protocols
}
