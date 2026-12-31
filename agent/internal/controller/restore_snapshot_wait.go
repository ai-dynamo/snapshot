// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// snapshotWaitTarget is an unrestored running destination container that is
// waiting for the snapshot to exist and become Ready.
type snapshotWaitTarget struct {
	name        string
	containerID string
	hostPID     int
	startedAt   time.Time
	alreadyGone bool
}

// snapshotWaitClassification partitions a restore Pod's destination containers
// before enforcing config.restore.snapshotWaitSeconds.
type snapshotWaitClassification struct {
	waiting                   []snapshotWaitTarget
	restoredCount             int
	hasNeverStarted           bool
	terminatedUnrestoredCount int
	earliestTerminatedStart   time.Time
	record                    map[string]string
}

// checkSnapshotWaitTimeout enforces config.restore.snapshotWaitSeconds while a
// standalone restore waits for its PodSnapshot or bound PodSnapshotContent to
// exist and become Ready.
//
// It returns handled=true when it took over the reconcile (either because a
// runtime inspection failed and must be retried, expired containers were ended
// while unstarted siblings remain, or finishRestore concluded the Pod). While
// time remains, it schedules a wakeup at the deadline and returns handled=false
// so the normal pending path runs.
func (w *NodeController) checkSnapshotWaitTimeout(ctx context.Context, pod *corev1.Pod, pending *restorePendingError) (requeue, handled bool) {
	limit := w.config.Restore.SnapshotWait()
	if limit <= 0 {
		return false, false
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	destinations, err := w.resolveSnapshotWaitDestinations(ctx, pod, nil, true)
	if err != nil {
		// Without a container map, a resolvable PodSnapshot/content, or a prior
		// restore record on an in-progress restore, we cannot know which
		// container is the destination. Keep waiting as before.
		w.log.V(1).Info("Skipping snapshot wait limit because restore destinations cannot be resolved yet",
			"pod", podKey, "error", err.Error())
		return false, false
	}

	classified, err := w.classifySnapshotWaitTargets(ctx, pod, podKey, destinations)
	if err != nil {
		// Cannot safely verify which containers are already restored or alive.
		// Never kill or finish on a transient runtime error; requeue instead.
		return true, true
	}

	now := w.nowFn()
	startedAt := earliestSnapshotWaitStart(classified.waiting)
	if startedAt.IsZero() {
		// Under restartPolicy: Never, kubelet does not restart a destination
		// container after timeout stops it. If finishRestore failed to persist
		// the terminal condition and the agent restarted (losing in-memory
		// restoreCompletions), finalize once the earliest terminated
		// destination's wait window has elapsed.
		if len(classified.waiting) == 0 && !classified.hasNeverStarted && classified.terminatedUnrestoredCount > 0 &&
			!classified.earliestTerminatedStart.IsZero() && !now.Before(classified.earliestTerminatedStart.Add(limit)) {
			startedAt = classified.earliestTerminatedStart
		} else {
			return false, false
		}
	}
	if remaining := startedAt.Add(limit).Sub(now); remaining > 0 {
		w.restoreQueue.AddAfter(client.ObjectKeyFromObject(pod), remaining)
		return false, false
	}

	toEnd := classified.waiting
	if classified.hasNeverStarted {
		// Only end destinations whose own wait has expired; keep waiting for
		// unstarted siblings to start and run their wait before finishing.
		toEnd = make([]snapshotWaitTarget, 0, len(classified.waiting))
		for _, target := range classified.waiting {
			if !target.startedAt.IsZero() && !now.Before(target.startedAt.Add(limit)) {
				toEnd = append(toEnd, target)
			}
		}
	}

	if incomplete := w.endSnapshotWaitTargets(podKey, toEnd, classified.record); incomplete {
		// At least one container could not be marked failed or killed. Do not
		// write a terminal condition that would stop retrying.
		return true, true
	}
	if classified.hasNeverStarted {
		w.log.Info("Ended expired destination container(s) while waiting for unstarted destination(s) before finishing restore",
			"pod", podKey, "ended", len(toEnd))
		return true, true
	}

	waited := now.Sub(startedAt).Truncate(time.Second)
	if waited < limit {
		waited = limit
	}
	message := fmt.Sprintf("Stopped waiting for the snapshot after %ds (limit %ds, config.restore.snapshotWaitSeconds): %s",
		int64(waited/time.Second), w.config.Restore.SnapshotWaitSeconds, pending.message)
	w.log.Info("Snapshot wait limit expired; ending restore",
		"pod", podKey,
		"waited_seconds", int64(waited/time.Second),
		"limit_seconds", w.config.Restore.SnapshotWaitSeconds,
		"wait_started_at", startedAt.UTC().Format(time.RFC3339),
		"reason", pending.reason,
		"pending_message", pending.message,
		"restored_siblings", classified.restoredCount,
	)

	reason := podcontract.RestoreReasonFailed
	if classified.restoredCount > 0 {
		reason = podcontract.RestoreReasonPartiallySucceeded
	}
	err = w.finishRestore(ctx, pod, classified.record, corev1.ConditionFalse, reason, message)
	return err != nil, true
}

// classifySnapshotWaitTargets inspects every destination container so that:
//   - Already-restored containers (carrying restore-complete) are never timed
//     or killed, and keep their current container ID in record.
//   - Previously recorded container IDs for non-running (e.g. CrashLoopBackOff)
//     containers are preserved in record.
//   - Destinations that have never started yet defer terminal completion.
//   - Under restartPolicy: Never, terminated unrestored destinations are
//     counted with their earliest StartedAt so a terminal condition can still
//     be finalized after an agent restart.
//   - Transient runtime/sentinel errors abort the pass without killing or
//     finishing.
func (w *NodeController) classifySnapshotWaitTargets(
	ctx context.Context,
	pod *corev1.Pod,
	podKey string,
	destinations []string,
) (snapshotWaitClassification, error) {
	existingRecord, _ := podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations)
	record := make(map[string]string, len(destinations)+len(existingRecord))
	for dest, id := range existingRecord {
		record[dest] = id
	}

	result := snapshotWaitClassification{record: record}
	for _, destination := range destinations {
		status := containerStatus(pod, destination)
		if status != nil && status.State.Running != nil && status.ContainerID != "" {
			containerID := snapshotruntime.StripCRIScheme(status.ContainerID)
			hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
			if errors.Is(err, snapshotruntime.ErrContainerNotFound) {
				result.waiting = append(result.waiting, snapshotWaitTarget{
					name:        destination,
					containerID: containerID,
					startedAt:   status.State.Running.StartedAt.Time,
					alreadyGone: true,
				})
				continue
			}
			if err != nil {
				w.log.Error(err, "Failed to resolve destination container while checking snapshot wait limit",
					"pod", podKey, "destination_container", destination, "container_id", containerID)
				return snapshotWaitClassification{}, err
			}
			restored, err := w.restoreSentinelExistsFn(hostPID, podcontract.RestoreCompleteFile)
			if err != nil {
				w.log.Error(err, "Failed to check restore-complete sentinel while checking snapshot wait limit",
					"pod", podKey, "destination_container", destination, "container_id", containerID, "pid", hostPID)
				return snapshotWaitClassification{}, err
			}
			if restored {
				result.restoredCount++
				result.record[destination] = containerID
				continue
			}
			result.waiting = append(result.waiting, snapshotWaitTarget{
				name:        destination,
				containerID: containerID,
				hostPID:     hostPID,
				startedAt:   status.State.Running.StartedAt.Time,
			})
			continue
		}

		if destinationNeverStarted(status, existingRecord[destination]) {
			result.hasNeverStarted = true
			continue
		}
		// Keep the terminated container's ID if one was observed (e.g., an
		// earlier destination ended while waiting on an unstarted sibling).
		if status != nil {
			cid := snapshotruntime.StripCRIScheme(status.ContainerID)
			if cid == "" && status.State.Terminated != nil {
				cid = snapshotruntime.StripCRIScheme(status.State.Terminated.ContainerID)
			}
			if cid != "" {
				result.record[destination] = cid
			}
			if pod.Spec.RestartPolicy == corev1.RestartPolicyNever && status.State.Terminated != nil {
				result.terminatedUnrestoredCount++
				if startedAt := status.State.Terminated.StartedAt.Time; !startedAt.IsZero() &&
					(result.earliestTerminatedStart.IsZero() || startedAt.Before(result.earliestTerminatedStart)) {
					result.earliestTerminatedStart = startedAt
				}
			}
		}
	}
	return result, nil
}

// destinationNeverStarted reports whether a non-running destination has never
// started a container yet (no prior restore record, no terminated state, and no
// container ID).
func destinationNeverStarted(status *corev1.ContainerStatus, recordedID string) bool {
	if recordedID != "" {
		return false
	}
	if status == nil {
		return true
	}
	return status.State.Running == nil &&
		status.State.Terminated == nil &&
		status.LastTerminationState.Terminated == nil &&
		status.RestartCount == 0 &&
		status.ContainerID == ""
}

// earliestSnapshotWaitStart returns the earliest non-zero Running.StartedAt
// among unrestored running destination containers. LastTerminationState is
// ignored so a restarted container gets a fresh wait window.
func earliestSnapshotWaitStart(targets []snapshotWaitTarget) time.Time {
	var earliest time.Time
	for _, target := range targets {
		if target.startedAt.IsZero() {
			continue
		}
		if earliest.IsZero() || target.startedAt.Before(earliest) {
			earliest = target.startedAt
		}
	}
	return earliest
}

// endSnapshotWaitTargets writes restore-failed and sends SIGKILL to each
// expired destination container and records its container ID. It returns
// incomplete=true if any container failed BOTH markRestoreFailed and
// killPlaceholder (excluding ESRCH, which killPlaceholder treats as exited).
func (w *NodeController) endSnapshotWaitTargets(podKey string, targets []snapshotWaitTarget, record map[string]string) bool {
	incomplete := false
	for _, target := range targets {
		record[target.name] = target.containerID
		if target.alreadyGone {
			continue
		}
		log := w.log.WithValues("pod", podKey, "destination_container", target.name, "container_id", target.containerID)
		markErr := w.markRestoreFailed(log, target.hostPID)
		killErr := w.killPlaceholder(log, target.hostPID, "snapshot wait timed out")
		if killErr != nil {
			log.Error(killErr, "Placeholder could not be killed after snapshot wait timeout", "pid", target.hostPID)
		}
		if markErr != nil && killErr != nil {
			incomplete = true
		}
	}
	return incomplete
}

// canWaitForMissingSnapshot reports whether a NotFound PodSnapshot or bound
// PodSnapshotContent while RestoreInProgress is set should stay on the bounded
// snapshot-wait path instead of hard-failing immediately.
//
// When config.restore.snapshotWaitSeconds is 0, when destinations cannot be
// resolved (so checkSnapshotWaitTimeout could not stop them on expiry), or when
// any running destination container already carries restore-complete, existing
// hard-failure behavior is preserved unchanged.
func (w *NodeController) canWaitForMissingSnapshot(
	ctx context.Context,
	pod *corev1.Pod,
	snapshot *snapshotv1alpha1.PodSnapshot,
) (bool, error) {
	if w.config.Restore.SnapshotWait() <= 0 {
		return false, nil
	}
	destinations, err := w.resolveSnapshotWaitDestinations(ctx, pod, snapshot, false)
	if err != nil {
		return false, nil
	}
	for _, destination := range destinations {
		containerID := restoreContainerIDFromStatus(pod, destination)
		if containerID == "" {
			continue
		}
		hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
		if errors.Is(err, snapshotruntime.ErrContainerNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		restored, err := w.restoreSentinelExistsFn(hostPID, podcontract.RestoreCompleteFile)
		if err != nil {
			return false, err
		}
		if restored {
			return false, nil
		}
	}
	return true, nil
}

// resolveSnapshotWaitDestinations resolves destination container names for both
// canWaitForMissingSnapshot and checkSnapshotWaitTimeout, keeping the two paths
// in lockstep so a Pod is never placed on the bounded wait path unless
// checkSnapshotWaitTimeout can also identify and stop its destinations on
// expiry.
//
// Resolution order:
//  1. Explicit nvidia.com/restore-container-map annotation (no API read).
//  2. Snapshot source container from snapshot (or fetched via client when
//     lookupSnapshot is true).
//  3. When restoreInProgress(pod) is true, the sorted destination names already
//     recorded in nvidia.com/restore-container-ids.
func (w *NodeController) resolveSnapshotWaitDestinations(
	ctx context.Context,
	pod *corev1.Pod,
	snapshot *snapshotv1alpha1.PodSnapshot,
	lookupSnapshot bool,
) ([]string, error) {
	if _, mapped := pod.Annotations[podcontract.RestoreContainerMapAnnotation]; mapped {
		mappings, err := podcontract.ContainerMappingsFromAnnotations(pod.Annotations, "")
		if err != nil {
			return nil, err
		}
		if len(mappings) == 0 {
			return nil, errors.New("restore container mapping has no destinations")
		}
		destinations := make([]string, 0, len(mappings))
		for _, mapping := range mappings {
			destinations = append(destinations, mapping.Destination)
		}
		return destinations, nil
	}

	var resolveErr error
	if snapshot == nil && lookupSnapshot {
		snapshotName, err := podcontract.GetRestoreFromSnapshotName(pod.Annotations)
		if err != nil {
			resolveErr = err
		} else {
			found := &snapshotv1alpha1.PodSnapshot{}
			if err := w.client.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: snapshotName}, found); err != nil {
				resolveErr = err
			} else {
				snapshot = found
			}
		}
	}
	if snapshot != nil {
		source, err := w.snapshotCapturedContainer(ctx, snapshot)
		if err == nil {
			return []string{source}, nil
		}
		resolveErr = err
	} else if resolveErr == nil {
		resolveErr = errors.New("restore Pod has no container map and PodSnapshot is unavailable")
	}

	if restoreInProgress(pod) {
		if record, ok := podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations); ok && len(record) > 0 {
			destinations := make([]string, 0, len(record))
			for destination := range record {
				destinations = append(destinations, destination)
			}
			sort.Strings(destinations)
			return destinations, nil
		}
	}
	return nil, resolveErr
}
