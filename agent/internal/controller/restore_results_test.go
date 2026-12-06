// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreResultsFake answers restoreSentinelExistsFn from the results in each
// container, by host PID, and records the sentinels the agent writes and the
// containers it kills. results were in RestoreSentinelDirPath before the test,
// and written are what the agent wrote there since. legacyResults are on the
// control volume, where an older agent wrote them.
type restoreResultsFake struct {
	mu            sync.Mutex
	results       map[int][]string
	legacyResults map[int][]string
	checkErrs     map[int]error
	written       map[int][]string
	killed        []int
}

func installRestoreResultsFake(w *NodeController, results map[int][]string) *restoreResultsFake {
	f := &restoreResultsFake{results: results, legacyResults: map[int][]string{}, checkErrs: map[int]error{}, written: map[int][]string{}}
	w.restoreSentinelExistsFn = func(pid int, dir, name string) (bool, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if err := f.checkErrs[pid]; err != nil {
			return false, err
		}
		switch dir {
		case podcontract.RestoreSentinelDirPath:
			return slices.Contains(f.results[pid], name) || slices.Contains(f.written[pid], name), nil
		case podcontract.SnapshotControlMountPath:
			return slices.Contains(f.legacyResults[pid], name), nil
		}
		return false, fmt.Errorf("unexpected sentinel directory %q", dir)
	}
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.written[pid] = append(f.written[pid], name)
		return nil
	}
	w.sendSignalFn = func(_ logr.Logger, pid int, _ syscall.Signal, _ string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.killed = append(f.killed, pid)
		return nil
	}
	return f
}

func TestMarkDestinationsFailed(t *testing.T) {
	const engine0, engine1 = 100, 200
	failed := []string{podcontract.RestoreFailedFile}
	for name, tc := range map[string]struct {
		results    map[int][]string
		checkErrs  map[int]error
		pids       map[string]int
		notRunning string
		want       map[int][]string
	}{
		"each destination without a result": {
			want: map[int][]string{engine0: failed, engine1: failed},
		},
		"a restored destination keeps its result": {
			results: map[int][]string{engine1: {podcontract.RestoreCompleteFile}},
			want:    map[int][]string{engine0: failed},
		},
		"a failed destination is not written again": {
			results: map[int][]string{engine1: {podcontract.RestoreFailedFile}},
			want:    map[int][]string{engine0: failed},
		},
		"a cold-started destination keeps its cold start": {
			results: map[int][]string{engine1: {podcontract.ColdStartFile}},
			want:    map[int][]string{engine0: failed},
		},
		"a destination that does not run": {
			notRunning: "engine-1",
			want:       map[int][]string{engine0: failed},
		},
		"a destination whose process is gone": {
			pids: map[string]int{"engine-0-id": engine0},
			want: map[int][]string{engine0: failed},
		},
		"a destination that cannot be checked": {
			checkErrs: map[int]error{engine1: errors.New("not a regular file")},
			want:      map[int][]string{engine0: failed},
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := multiRestorePod()
			for i := range pod.Status.ContainerStatuses {
				if pod.Status.ContainerStatuses[i].Name == tc.notRunning {
					pod.Status.ContainerStatuses[i].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
				}
			}
			w := makeTestController(t, pod)
			pids := tc.pids
			if pids == nil {
				pids = map[string]int{"engine-0-id": engine0, "engine-1-id": engine1}
			}
			w.runtime = &fakeRuntime{containerPIDs: pids}
			f := installRestoreResultsFake(w, tc.results)
			for pid, err := range tc.checkErrs {
				f.checkErrs[pid] = err
			}

			w.markDestinationsFailed(context.Background(), pod)

			assert.Equal(t, tc.want, f.written)
			assert.Empty(t, f.killed, "the restore proxy ends the container; the agent does not kill it")
		})
	}
}

// A restore that preflight ends never reaches the containers, so the agent
// leaves restore-failed in them. A pending preflight is not an end.
func TestPreflightThatEndsTheRestoreMarksDestinationsFailed(t *testing.T) {
	failed := []string{podcontract.RestoreFailedFile}
	for name, tc := range map[string]struct {
		content    func(*snapshotv1alpha1.PodSnapshotContent)
		wantReason string
		want       map[int][]string
	}{
		"failed": {
			content:    func(c *snapshotv1alpha1.PodSnapshotContent) { c.Spec.PodSnapshotRef.UID = "stale" },
			wantReason: podcontract.RestoreReasonFailed,
			want:       map[int][]string{100: failed, 200: failed},
		},
		"pending": {
			content:    func(c *snapshotv1alpha1.PodSnapshotContent) { c.Status = snapshotv1alpha1.PodSnapshotContentStatus{} },
			wantReason: "ContentPending",
			want:       map[int][]string{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := multiRestorePod()
			snapshot, content := readySnapshotObjects()
			tc.content(content)
			w := makeTestController(t, pod, snapshot, content)
			w.runtime = &fakeRuntime{containerPIDs: map[string]int{"engine-0-id": 100, "engine-1-id": 200}}
			f := installRestoreResultsFake(w, nil)

			processQueuedRestorePod(t, w, pod)

			assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"`+tc.wantReason+`"`)
			assert.Equal(t, tc.want, f.written)
			assert.Empty(t, f.killed)
		})
	}
}

func TestRefusalAtPreflightMarksDestinationsFailed(t *testing.T) {
	r := newGatedRestore(t, compat.Mismatch{Check: "memory-limit", Source: "32Gi", Target: "1Gi"})
	r.controller.runtime = &fakeRuntime{resolveContainerPID: 4242}
	f := installRestoreResultsFake(r.controller, nil)
	r.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		t.Error("a refused restore was entered")
		return executor.RestoreResult{}, nil
	}

	r.reconcile(t)

	assert.Equal(t, podcontract.RestoreReasonIncompatible, r.condition(t).Reason)
	assert.Equal(t, map[int][]string{4242: {podcontract.RestoreFailedFile}}, f.written)
	assert.Empty(t, f.killed)
}

func TestFailRestoreAfterPanicMarksDestinationsFailed(t *testing.T) {
	pod := multiRestorePod()
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{containerPIDs: map[string]int{"engine-0-id": 100, "engine-1-id": 200}}
	f := installRestoreResultsFake(w, map[int][]string{200: {podcontract.RestoreCompleteFile}})

	w.failRestoreAfterPanic(context.Background(), client.ObjectKeyFromObject(pod), pod, errors.New("panic: boom"))

	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreFailed"`)
	assert.Equal(t, map[int][]string{100: {podcontract.RestoreFailedFile}}, f.written)
}
