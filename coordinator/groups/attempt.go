// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// attempt is what the coordinator reads of one group resource: a
// PodGroupSnapshot's capture or a PodGroupRestore. Its two builders,
// captureAttempt and restoreAttempt, are what read the kinds' members and
// statuses.
type attempt struct {
	// spec is the session's UID, ranked membership, and deadline. The
	// deadline counts from creation for a capture and from status.formedTime
	// for a restore. The membership is empty until the ranks are known.
	spec server.Spec

	// ensurable reports whether the attempt knows the ranked membership
	// needed to create its session.
	ensurable bool

	// groupContentRef is a formed restore's record, used to resolve its ranks
	// when creating a session. An existing session needs only the restore.
	groupContentRef *v1alpha1.ObjectIdentity

	// nodes maps the ID of each member to the node its Pod runs on, as the
	// resource's status records it, or to "" while it records none.
	nodes map[string]string

	// sessionNode is the node of the rank-0 member, whose coordinator serves
	// the session, or "" while the status records none or the ranks are not
	// known.
	sessionNode string

	// memberWork reports whether the operator has created work for the
	// members: a member PodSnapshot pinned, for a capture, or the members
	// pinned to their restore Pods, for a restore. Agents join the session
	// only then.
	memberWork bool

	// final reports whether the attempt is over: its Failed condition is
	// True, or every member is in a final phase.
	final bool

	// failureReason is a Failed member's session reason, or empty when none
	// has failed. An attempt-wide reason takes precedence over Refused.
	failureReason string

	// deleting reports whether the resource's deletion has started.
	deleting bool
}

// captureAttempt returns the attempt of a PodGroupSnapshot. A member's rank is
// its position in spec.members.
func captureAttempt(group *v1alpha1.PodGroupSnapshot) attempt {
	statuses := make(map[string]v1alpha1.PodGroupSnapshotMemberStatus, len(group.Status.Members))
	for _, m := range group.Status.Members {
		statuses[m.ID] = m
	}
	deadline := group.CreationTimestamp.Add(time.Duration(group.Spec.DeadlineSeconds) * time.Second)
	a := newAttempt(&group.ObjectMeta, deadline, group.Status.Conditions, len(group.Spec.Members))
	a.ensurable = true
	a.spec.Members = make([]session.Member, 0, len(group.Spec.Members))
	everyFinal := true
	for rank, m := range group.Spec.Members {
		status := statuses[m.ID]
		node := ""
		if status.SourcePod != nil {
			node = status.SourcePod.NodeName
		}
		a.add(m.ID, rank, node)
		a.memberWork = a.memberWork || status.PodSnapshot != nil
		everyFinal = everyFinal &&
			(status.Phase == v1alpha1.CheckpointPhaseCheckpointed || status.Phase == v1alpha1.CheckpointPhaseFailed)
		if status.Phase == v1alpha1.CheckpointPhaseFailed {
			a.recordFailure(status.Reason)
		}
	}
	a.final = a.final || everyFinal
	return a
}

// restoreAttempt reads the membership, placement and outcome from the restore.
// The ranks are only needed when creating its session.
func restoreAttempt(restore *v1alpha1.PodGroupRestore) attempt {
	var deadline time.Time
	if formed := restore.Status.FormedTime; formed != nil {
		deadline = formed.Add(time.Duration(restore.Spec.DeadlineSeconds) * time.Second)
	}
	a := newAttempt(&restore.ObjectMeta, deadline, restore.Status.Conditions, len(restore.Status.Members))
	if restore.Status.FormedTime == nil {
		return a
	}
	a.groupContentRef = restore.Status.GroupContentRef
	everyFinal := len(restore.Status.Members) > 0
	for _, status := range restore.Status.Members {
		a.nodes[status.ID] = status.NodeName
		a.memberWork = a.memberWork || status.NodeName != ""
		everyFinal = everyFinal &&
			(status.Phase == v1alpha1.RestorePhaseReleased || status.Phase == v1alpha1.RestorePhaseFailed)
		if status.Phase == v1alpha1.RestorePhaseFailed {
			a.recordFailure(status.Reason)
		}
	}
	a.final = a.final || everyFinal
	return a
}

// rankRestore enables session creation once the recorded content and the
// formed membership agree. A member's position in the content gives its rank.
func (a *attempt) rankRestore(content *v1alpha1.PodGroupSnapshotContent) {
	if a.groupContentRef == nil || content.UID != a.groupContentRef.UID ||
		len(content.Spec.Members) == 0 || len(content.Spec.Members) != len(a.nodes) {
		return
	}
	members := make([]session.Member, len(content.Spec.Members))
	for rank, member := range content.Spec.Members {
		if _, ok := a.nodes[member.ID]; !ok {
			return
		}
		members[rank] = session.Member{ID: member.ID, Rank: rank}
	}
	a.spec.Members = members
	a.sessionNode = a.nodes[members[0].ID]
	a.ensurable = true
}

// recordFailure keeps the first attempt-wide reason, falling back to Refused
// for a member's own reason.
func (a *attempt) recordFailure(reason string) {
	if a.failureReason != "" && a.failureReason != session.ReasonRefused {
		return
	}
	switch reason {
	case session.ReasonDeadlineExceeded, session.ReasonCoordinatorLost, session.ReasonCancelled:
		a.failureReason = reason
	default:
		a.failureReason = session.ReasonRefused
	}
}

// newAttempt returns the attempt of a group resource with no members yet: its
// UID, deadline, and deletion, and whether its Failed condition makes it final.
func newAttempt(obj *metav1.ObjectMeta, deadline time.Time, conditions []metav1.Condition, members int) attempt {
	return attempt{
		spec: server.Spec{
			UID:      obj.UID,
			Deadline: deadline,
		},
		nodes:    make(map[string]string, members),
		final:    meta.IsStatusConditionTrue(conditions, v1alpha1.PodGroupConditionFailed),
		deleting: obj.DeletionTimestamp != nil,
	}
}

// add adds a capture member at its rank and records its node.
func (a *attempt) add(id string, rank int, node string) {
	a.nodes[id] = node
	a.spec.Members = append(a.spec.Members, session.Member{ID: id, Rank: rank})
	if rank == 0 {
		a.sessionNode = node
	}
}
